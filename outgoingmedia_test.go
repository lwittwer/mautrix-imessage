package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"math/rand/v2"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/imessage"
)

type roundTripFunc func(*http.Request) (*http.Response, error)

func (fn roundTripFunc) RoundTrip(req *http.Request) (*http.Response, error) { return fn(req) }

// serveDownloads answers every media download of portal with a body from
// open, and sends other requests to the homeserver as usual.
func serveDownloads(portal *Portal, open func(*http.Request) io.Reader) {
	client := *portal.MainIntent().Client.Client
	next := client.Transport
	if next == nil {
		next = http.DefaultTransport
	}
	client.Transport = roundTripFunc(func(req *http.Request) (*http.Response, error) {
		if !strings.Contains(req.URL.Path, "/media/download/") {
			return next.RoundTrip(req)
		}
		return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(open(req)), Request: req}, nil
	})
	portal.MainIntent().Client.Client = &client
}

// encryptMedia encrypts data and returns its file info as parsed from an event.
func encryptMedia(t *testing.T, data []byte) ([]byte, *event.EncryptedFileInfo) {
	t.Helper()
	file := attachment.NewEncryptedFile()
	ciphertext := bytes.Clone(data)
	file.EncryptInPlace(ciphertext)
	raw, err := json.Marshal(file)
	if err != nil {
		t.Fatal(err)
	}
	var parsed event.EncryptedFileInfo
	if err = json.Unmarshal(raw, &parsed); err != nil {
		t.Fatal(err)
	}
	return ciphertext, &parsed
}

func sendMedia(portal *Portal, file *event.EncryptedFileInfo, name string) error {
	evt := &event.Event{ID: "$media", Content: event.Content{Raw: map[string]any{}}}
	_, err := portal.handleMatrixMediaDirect(id.ContentURI{Homeserver: hsDomain, FileID: "file"}, file, name, "", evt, "", 0)
	return err
}

// useTempDir points os.TempDir at an empty dir and returns a check that it's
// empty again.
func useTempDir(t *testing.T) (checkEmpty func()) {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("TMPDIR", dir)
	return func() {
		t.Helper()
		if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
			t.Errorf("expected no temp files left, got %v, %v", left, err)
		}
	}
}

func TestOutgoingMediaIsSentIntact(t *testing.T) {
	checkEmpty := useTempDir(t)
	br, im, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	for _, size := range []int{0, 1, 15, 16, 17, 32 << 10, 3<<20 + 5} {
		data := make([]byte, size)
		for i := range data {
			data[i] = byte(i * 31 >> 3)
		}
		ciphertext, file := encryptMedia(t, data)
		for _, tc := range []struct {
			body []byte
			file *event.EncryptedFileInfo
		}{{data, nil}, {ciphertext, file}} {
			serveDownloads(portal, func(*http.Request) io.Reader { return bytes.NewReader(tc.body) })
			if err := sendMedia(portal, tc.file, "a.bin"); err != nil {
				t.Fatalf("%d bytes, encrypted %v: %v", size, tc.file != nil, err)
			}
			sent := sentOf[SentFile](im)
			if got := sent[len(sent)-1]; !bytes.Equal(got.Data, data) || got.FileName != "a.bin" {
				t.Errorf("%d bytes, encrypted %v: sent %d different bytes as %q", size, tc.file != nil, len(got.Data), got.FileName)
			}
			checkEmpty()
		}
	}
}

// Nothing may reach iMessage unless the whole file arrived and matches the
// hash in the event.
func TestBadOutgoingMediaIsRefused(t *testing.T) {
	checkEmpty := useTempDir(t)
	br, im, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	ciphertext, good := encryptMedia(t, bytes.Repeat([]byte("payload "), 32<<10))
	tampered := bytes.Clone(ciphertext)
	tampered[len(tampered)-1] ^= 1
	edited := func(edit func(*event.EncryptedFileInfo)) *event.EncryptedFileInfo {
		_, file := encryptMedia(t, nil)
		file.Key, file.InitVector, file.Hashes = good.Key, good.InitVector, good.Hashes
		edit(file)
		return file
	}
	dropped := func() io.Reader {
		return io.MultiReader(bytes.NewReader(ciphertext[:len(ciphertext)/2]), errReader{io.ErrUnexpectedEOF})
	}
	whole := func(data []byte) func() io.Reader {
		return func() io.Reader { return bytes.NewReader(data) }
	}
	cases := []struct {
		name string
		body func() io.Reader
		file *event.EncryptedFileInfo
		want error
	}{
		{"tampered", whole(tampered), good, attachment.HashMismatch},
		{"truncated", whole(ciphertext[:len(ciphertext)-1]), good, attachment.HashMismatch},
		{"dropped", dropped, good, io.ErrUnexpectedEOF},
		{"dropped, unencrypted", dropped, nil, io.ErrUnexpectedEOF},
		{"version", whole(ciphertext), edited(func(f *event.EncryptedFileInfo) { f.Version = "v1" }), attachment.UnsupportedVersion},
		{"key", whole(ciphertext), edited(func(f *event.EncryptedFileInfo) { f.Key.Key = "short" }), attachment.InvalidKey},
		// The decoder skips newlines, so this passes mautrix's length check
		// and must not panic. The IV isn't hashed, hence the tampered body.
		{"short IV", whole(tampered), edited(func(f *event.EncryptedFileInfo) { f.InitVector = strings.Repeat("\n", 18) + "AAAA" }), attachment.HashMismatch},
	}
	for _, tc := range cases {
		serveDownloads(portal, func(*http.Request) io.Reader { return tc.body() })
		if err := sendMedia(portal, tc.file, "a.bin"); !errors.Is(err, tc.want) {
			t.Errorf("%s: got %v, want %v", tc.name, err, tc.want)
		}
		checkEmpty()
	}
	if sent := sentOf[SentFile](im); len(sent) != 0 {
		t.Fatalf("expected nothing sent, got %d files", len(sent))
	}
}

type errReader struct{ err error }

func (r errReader) Read([]byte) (int, error) { return 0, r.err }

// randomChunks returns at most a random number of bytes per read.
type randomChunks struct {
	src io.Reader
	rng *rand.Rand
}

func (r randomChunks) Read(p []byte) (int, error) {
	return r.src.Read(p[:min(len(p), 1+r.rng.IntN(5000))])
}

// Streaming must accept, refuse and decrypt exactly what mautrix's
// DecryptInPlace does, however the download is split up.
func TestStreamedDecryptionMatchesDecryptInPlace(t *testing.T) {
	t.Parallel()
	dir := t.TempDir()
	rng := rand.New(rand.NewPCG(1, 2))
	accepted, refused := 0, 0
	for i := range 600 {
		data := make([]byte, rng.IntN(100<<10))
		if i%3 == 0 {
			// Around the AES block and io.Copy buffer sizes.
			data = make([]byte, []int{0, 16, 32 << 10, 64 << 10}[rng.IntN(4)]+rng.IntN(3))
		}
		for j := range data {
			data[j] = byte(rng.Uint32())
		}
		ciphertext, file := encryptMedia(t, data)
		at := rng.IntN(len(ciphertext) + 1)
		switch rng.IntN(8) {
		case 0:
			ciphertext = ciphertext[:at]
		case 1:
			ciphertext = append(ciphertext, byte(at))
		case 2:
			if at < len(ciphertext) {
				ciphertext[at] ^= 1 << rng.IntN(8)
			}
		case 3:
			fields := []*string{&file.Key.Key, &file.InitVector, &file.Hashes.SHA256, &file.Version, &file.Key.Algorithm}
			field := fields[rng.IntN(len(fields))]
			raw := []byte(*field)
			raw[rng.IntN(len(raw))] = "A\n=!"[rng.IntN(4)]
			*field = string(raw)
		}
		reference, want := *file, bytes.Clone(ciphertext)
		wantErr := reference.DecryptInPlace(want)

		path := filepath.Join(dir, strconv.Itoa(i))
		_, err := saveMatrixMedia(path, randomChunks{bytes.NewReader(ciphertext), rng}, file)
		if !errors.Is(err, wantErr) {
			t.Fatalf("case %d (%d bytes): got error %v, want %v", i, len(data), err, wantErr)
		}
		if err != nil {
			refused++
			continue
		}
		accepted++
		if got, err := os.ReadFile(path); err != nil || !bytes.Equal(got, want) {
			t.Fatalf("case %d (%d bytes): decrypted differently, %v", i, len(data), err)
		}
	}
	if accepted < 100 || refused < 100 {
		t.Fatalf("expected a mix of files, got %d accepted and %d refused", accepted, refused)
	}
}

// The name comes from Matrix, so it must not place the file outside its temp dir.
func TestOutgoingMediaNameStaysInTempDir(t *testing.T) {
	checkEmpty := useTempDir(t)
	br, im, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	serveDownloads(portal, func(*http.Request) io.Reader { return bytes.NewReader(minimalPNG) })
	if err := sendMedia(portal, nil, "../escaped.png"); err != nil {
		t.Fatal(err)
	}
	if sent := sentOf[SentFile](im); len(sent) != 1 || sent[0].FileName != "escaped.png" {
		t.Fatalf("got %+v", sent)
	}
	checkEmpty()
}

// Stop cancels a stalled download, and has removed its temp file when it returns.
func TestStopDuringOutgoingMedia(t *testing.T) {
	checkEmpty := useTempDir(t)
	br, im, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	stalled := make(chan struct{})
	serveDownloads(portal, func(req *http.Request) io.Reader {
		return io.MultiReader(bytes.NewReader(make([]byte, 1<<20)), stalledReader{req, stalled})
	})
	result := make(chan error, 1)
	go func() { result <- sendMedia(portal, nil, "a.bin") }()
	waitClosed(t, stalled, "the download to stall")
	if files, err := filepath.Glob(filepath.Join(os.TempDir(), "mautrix-imessage-upload*", "*")); err != nil || len(files) != 1 {
		t.Fatalf("expected one temp file, got %v, %v", files, err)
	}
	stopped := make(chan struct{})
	go func() {
		br.Stop()
		close(stopped)
	}()
	waitClosed(t, stopped, "Stop to return")
	checkEmpty()
	if err := <-result; err == nil || len(sentOf[SentFile](im)) != 0 {
		t.Fatalf("expected the send to fail, got %v", err)
	}
}

// stalledReader blocks until its request is cancelled.
type stalledReader struct {
	req     *http.Request
	stalled chan struct{}
}

func (r stalledReader) Read([]byte) (int, error) {
	close(r.stalled)
	<-r.req.Context().Done()
	return 0, r.req.Context().Err()
}

// hashingIM hashes sent files without reading them into memory.
type hashingIM struct {
	*fakeIM
	sum []byte
}

func (h *hashingIM) SendFile(_, _, _, path, _ string, _ int, _ string, _ bool) (*imessage.SendResponse, error) {
	file, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	hash := sha256.New()
	_, err = io.Copy(hash, file)
	h.sum = hash.Sum(nil)
	return &imessage.SendResponse{}, errors.Join(err, file.Close())
}

// A large file must not be held in memory. Not parallel: it counts every
// allocation in the process.
func TestOutgoingMediaIsNotBuffered(t *testing.T) {
	br, im, _ := newTestBridge(t)
	hashing := &hashingIM{fakeIM: im}
	br.IM = hashing
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	data := make([]byte, 32<<20)
	ciphertext, file := encryptMedia(t, data)
	serveDownloads(portal, func(*http.Request) io.Reader { return bytes.NewReader(ciphertext) })

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	err := sendMedia(portal, file, "a.bin")
	runtime.ReadMemStats(&after)
	if want := sha256.Sum256(data); err != nil || !bytes.Equal(hashing.sum, want[:]) {
		t.Fatalf("file wasn't sent intact: %v", err)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
		t.Errorf("sending a %d MB file allocated %d MB", len(data)>>20, got>>20)
	}
}
