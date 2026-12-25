package bluebubbles

import (
	"bytes"
	"errors"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"go.mau.fi/mautrix-imessage/imessage"
)

const sentReply = `{"status":200,"message":"ok","data":{"guid":"sent","dateCreated":1}}`

// uploadServer serves handler as the BlueBubbles server and counts requests.
func uploadServer(t *testing.T, handler http.HandlerFunc) (*blueBubbles, *atomic.Int32) {
	t.Helper()
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		handler(w, r)
	}))
	t.Cleanup(srv.Close)
	bb, ok := New(newFakeBridge(srv.URL, "secret-pw")).(*blueBubbles)
	if !ok {
		t.Fatal("unexpected connector type")
	}
	t.Cleanup(bb.Stop)
	return bb, &requests
}

// readUpload returns the uploaded file, checking the request had a length.
func readUpload(t *testing.T, r *http.Request) []byte {
	t.Helper()
	if r.ContentLength <= 0 {
		t.Errorf("upload has Content-Length %d", r.ContentLength)
	}
	file, _, err := r.FormFile("attachment")
	if err != nil {
		t.Errorf("bad upload: %v", err)
		return nil
	}
	data, err := io.ReadAll(file)
	if err = errors.Join(err, file.Close()); err != nil {
		t.Errorf("bad upload: %v", err)
	}
	return data
}

func patterned(size int) []byte {
	data := make([]byte, size)
	for i := range data {
		data[i] = byte(i * 31 >> 3)
	}
	return data
}

// The upload is byte-for-byte the file, including when a redirect makes
// net/http send the body again.
func TestSendFileUploadsExactBytes(t *testing.T) {
	t.Parallel()
	var got []byte
	bb, _ := uploadServer(t, func(w http.ResponseWriter, r *http.Request) {
		got = readUpload(t, r)
		if r.URL.Path != "/again" {
			http.Redirect(w, r, "/again", http.StatusTemporaryRedirect)
			return
		}
		if _, err := io.WriteString(w, sentReply); err != nil {
			t.Errorf("writing response: %v", err)
		}
	})
	for _, size := range []int{0, 1, 32 << 10, 3<<20 + 5} {
		data := patterned(size)
		got = nil
		if _, err := bb.SendFile(dm, "", "a.bin", writeTestFile(t, "a.bin", data), "", 0, "", false); err != nil {
			t.Fatalf("%d bytes: %v", size, err)
		}
		if !bytes.Equal(got, data) {
			t.Errorf("%d bytes: uploaded %d different bytes", size, len(got))
		}
	}
}

// The streamed body is what multipart.Writer would have written in memory.
func TestFormMatchesMultipartWriter(t *testing.T) {
	t.Parallel()
	for _, data := range [][]byte{nil, []byte("x"), patterned(100 << 10)} {
		// One field, since the order of several is random.
		body, err := form{
			fields: map[string]string{"chatGuid": dm}, fileKey: "attachment", fileName: `a "b".jpg`,
			file: bytes.NewReader(data), fileSize: int64(len(data)),
		}.encode()
		if err != nil {
			t.Fatal(err)
		}
		_, params, err := mime.ParseMediaType(body.contentType)
		if err != nil {
			t.Fatal(err)
		}
		var want bytes.Buffer
		w := multipart.NewWriter(&want)
		part, err := io.Writer(nil), errors.Join(w.SetBoundary(params["boundary"]), w.WriteField("chatGuid", dm))
		if err == nil {
			part, err = w.CreateFormFile("attachment", `a "b".jpg`)
		}
		if err == nil {
			_, err = part.Write(data)
		}
		if err = errors.Join(err, w.Close()); err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(body.reader())
		if err != nil || !bytes.Equal(got, want.Bytes()) || body.size() != int64(want.Len()) || body.contentType != w.FormDataContentType() {
			t.Errorf("%d byte file: body of %d bytes (size %d) differs from the expected %d, %v", len(data), len(got), body.size(), want.Len(), err)
		}
	}
}

// A failed upload may still have been delivered, so it's never sent again.
func TestFailedUploadIsNotRepeated(t *testing.T) {
	t.Parallel()
	path := writeTestFile(t, "a.bin", patterned(8<<20))
	cases := []struct {
		name                    string
		drop, stop, wantTimeout bool
	}{
		{name: "dropped", drop: true},
		{name: "stalled", wantTimeout: true},
		{name: "stopped", stop: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			partial := make(chan struct{}, 2)
			release := make(chan struct{})
			bb, requests := uploadServer(t, func(_ http.ResponseWriter, r *http.Request) {
				if _, err := io.CopyN(io.Discard, r.Body, 1<<20); err != nil {
					t.Errorf("reading upload: %v", err)
				}
				partial <- struct{}{}
				if !tc.drop {
					<-release
				}
				panic(http.ErrAbortHandler)
			})
			t.Cleanup(func() { close(release) })
			if tc.wantTimeout {
				bb.mediaHTTPClient.Timeout = 200 * time.Millisecond
			}
			if tc.stop {
				go func() {
					<-partial
					bb.Stop()
				}()
			}
			_, err := bb.SendFile(dm, "", "a.bin", path, "", 0, "", false)
			if err == nil || errors.Is(err, imessage.ErrSendTimeout) != tc.wantTimeout {
				t.Errorf("got %v, want a timeout: %v", err, tc.wantTimeout)
			}
			if n := requests.Load(); n != 1 {
				t.Errorf("expected 1 request, got %d", n)
			}
		})
	}
}

type discardTransport struct{}

func (discardTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	n, err := io.Copy(io.Discard, req.Body)
	if err == nil && n != req.ContentLength {
		err = errors.New("body doesn't match Content-Length")
	}
	if err != nil {
		return nil, err
	}
	return &http.Response{StatusCode: http.StatusOK, Header: http.Header{}, Body: io.NopCloser(bytes.NewReader([]byte(sentReply))), Request: req}, nil
}

// A large file must not be held in memory. Not parallel: it counts every
// allocation in the process.
func TestSendFileIsNotBuffered(t *testing.T) {
	bb, _ := newTestConnector(t)
	bb.mediaHTTPClient.Transport = discardTransport{}
	const size = 32 << 20
	path := writeTestFile(t, "a.bin", make([]byte, size))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := bb.SendFile(dm, "", "a.bin", path, "", 0, "", false)
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
		t.Errorf("sending a %d MB file allocated %d MB", size>>20, got>>20)
	}
}
