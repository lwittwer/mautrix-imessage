package main

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"net/http"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

var (
	quickTimeHeader = []byte{0, 0, 0, 0x14, 'f', 't', 'y', 'p', 'q', 't', ' ', ' ', 0, 0, 2, 0, 'q', 't', ' ', ' '}
	mp4Header       = []byte{0, 0, 0, 0x18, 'f', 't', 'y', 'p', 'i', 's', 'o', 'm', 0, 0, 2, 0, 'i', 's', 'o', 'm', 'm', 'p', '4', '1'}
	oggOpusHeader   = []byte("OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x13OpusHead\x01\x01\x00\x00\x80\xbb\x00\x00\x00\x00\x00")
	pdfHeader       = []byte("%PDF-1.4\n1 0 obj\n<<>>\nendobj\n")
)

func TestAnalyzeAudioPCM(t *testing.T) {
	t.Parallel()
	// 1.5 seconds of 8kHz mono s16le: a quiet first half, then a loud one.
	const sampleRate, samples = 8000, 12000
	pcm := make([]byte, samples*2)
	for i := range samples {
		amp := 2000.0
		if i >= samples/2 {
			amp = 24000.0
		}
		binary.LittleEndian.PutUint16(pcm[i*2:], uint16(int16(amp*math.Sin(2*math.Pi*440*float64(i)/sampleRate))))
	}
	dur, wf := analyzeAudioPCM(pcm, sampleRate)
	if dur != 1500 || len(wf) != voiceWaveformBuckets {
		t.Fatalf("got %dms and %d buckets", dur, len(wf))
	}
	for i, v := range wf {
		if v < 0 || v > voiceWaveformMaxValue {
			t.Fatalf("waveform[%d] = %d out of range", i, v)
		}
	}
	if wf[10] >= wf[50] {
		t.Fatalf("expected the quiet half (%d) below the loud half (%d)", wf[10], wf[50])
	}
	dur, wf = analyzeAudioPCM(make([]byte, 16000), sampleRate)
	if dur != 1000 || len(wf) != voiceWaveformBuckets || slices.Max(wf) != 0 {
		t.Fatalf("silence: %dms, %v", dur, wf)
	}
	// Fewer samples than buckets must not panic.
	if _, wf = analyzeAudioPCM(make([]byte, 10), sampleRate); len(wf) != 5 {
		t.Fatalf("expected 5 buckets for 5 samples, got %d", len(wf))
	}
}

// Files sent from Matrix without an extension get one from their content,
// since Messages.app relies on it. Any directory in the name is dropped,
// and the temp file is removed after sending.
func TestOutgoingMediaExtensionInference(t *testing.T) {
	t.Parallel()
	cases := []struct {
		data         []byte
		in, out      string
		wantMimeType string
	}{
		{minimalPNG, "image", "image.png", "image/png"},
		{quickTimeHeader, "clip", "clip.mov", "video/quicktime"},
		{mp4Header, "movie", "movie.mp4", "video/mp4"},
		{oggOpusHeader, "recording", "recording.ogg", "audio/ogg"},
		{minimalPNG, "", "file.png", "image/png"},
		{pdfHeader, "", "file", "application/pdf"},
		{minimalPNG, "photo.jpeg", "photo.jpeg", "image/png"},
		{pdfHeader, "document", "document", "application/pdf"},
		{minimalPNG, "../escaped.png", "escaped.png", "image/png"},
		{minimalPNG, "..", "file.png", "image/png"},
		{pdfHeader, "..", "file", "application/pdf"},
		{minimalPNG, ".", "file.png", "image/png"},
		{pdfHeader, ".", "file", "application/pdf"},
		{minimalPNG, "/", "file.png", "image/png"},
		{pdfHeader, "/", "file", "application/pdf"},
		{minimalPNG, "a/..", "file.png", "image/png"},
		{pdfHeader, "a/..", "file", "application/pdf"},
	}
	br, im, hs := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	for i, tc := range cases {
		evt := &event.Event{ID: id.EventID(fmt.Sprintf("$media-%d", i)), Content: event.Content{Raw: map[string]any{}}}
		if _, err := portal.handleMatrixMediaDirect(hs.putMedia(tc.data), nil, tc.in, "", evt, "", 0); err != nil {
			t.Fatalf("%q: %v", tc.in, err)
		}
		sent := sentOf[SentFile](im)
		if len(sent) != i+1 {
			t.Fatalf("%q: expected a file send", tc.in)
		}
		got := sent[i]
		if got.FileName != tc.out || filepath.Base(got.Path) != tc.out || got.MimeType != tc.wantMimeType || len(got.Data) == 0 {
			t.Errorf("%q: sent %q at %q as %s (%d bytes), want %q as %s", tc.in, got.FileName, filepath.Base(got.Path), got.MimeType, len(got.Data), tc.out, tc.wantMimeType)
		}
		dir := filepath.Dir(got.Path)
		if !strings.HasPrefix(filepath.Base(dir), "mautrix-imessage-upload") {
			t.Errorf("%q: %s is not directly inside an upload temp dir", tc.in, got.Path)
		}
		if !fileGone(got.Path) || !fileGone(dir) {
			t.Errorf("%q: %s was not removed", tc.in, dir)
		}
	}
}

// An any;-; chat remembers it's SMS across restarts, so a voice message sent
// before anything new arrives isn't converted to an iMessage voice memo.
func TestAnyChatServiceSurvivesRestartForVoice(t *testing.T) {
	t.Parallel()
	br, im, hs := newTestBridge(t)
	row := br.DB.Portal.New()
	row.GUID, row.LastSeenHandle = "any;-;+15557654321", "any;-;+15557654321"
	row.Insert(nil)
	br.GetPortalByGUID(row.GUID).noteMessageService("SMS")

	br = restartBridge(t, br, hs)
	portal := br.GetPortalByGUID(row.GUID)
	if got := portal.effectiveService(); got != "SMS" {
		t.Fatalf("expected the stored service SMS, got %q", got)
	}
	evt := &event.Event{ID: "$voice", Content: event.Content{Raw: map[string]any{"org.matrix.msc3245.voice": map[string]any{}}}}
	if _, err := portal.handleMatrixMediaDirect(hs.putMedia(oggOpusHeader), nil, "voice.ogg", "", evt, "", 0); err != nil {
		t.Fatal(err)
	}
	if sent := sentOf[SentFile](im); len(sent) != 1 || sent[0].Voice || sent[0].MimeType == "audio/x-caf" {
		t.Fatalf("expected a plain audio file, got %+v", sent)
	}
}

// A failed download keeps its caption as a separate text part even when
// captions are normally merged into the media event.
func TestFailedAttachmentKeepsCaption(t *testing.T) {
	t.Parallel()
	failed := func(name, err string) []imessage.Attachment {
		return []imessage.Attachment{&imessage.FailedDownload{FileName: name, Err: err}}
	}
	cases := []struct {
		name    string
		content imessage.MessageContent
		want    []event.MessageType
		check   func(t *testing.T, parts []*ConvertedMessage)
	}{{
		name:    "caption",
		content: imessage.MessageContent{Body: "Important caption", Attachments: failed("photo.jpg", "BlueBubbles 404 not found")},
		want:    []event.MessageType{event.MsgNotice, event.MsgText},
		check: func(t *testing.T, parts []*ConvertedMessage) {
			if !strings.Contains(parts[0].Content.Body, "BlueBubbles 404 not found") || parts[0].Content.FileName != "" || parts[1].Content.Body != "Important caption" {
				t.Errorf("parts = %+v / %+v", parts[0].Content, parts[1].Content)
			}
		},
	}, {
		name:    "subject and text",
		content: imessage.MessageContent{Subject: "Update", Body: "See details", Attachments: failed("doc.pdf", "timeout")},
		want:    []event.MessageType{event.MsgNotice, event.MsgText},
		check: func(t *testing.T, parts []*ConvertedMessage) {
			if parts[1].Content.Format != event.FormatHTML || !strings.Contains(parts[1].Content.FormattedBody, "<strong>Update</strong>") {
				t.Errorf("expected the formatted subject kept, got %q", parts[1].Content.FormattedBody)
			}
		},
	}, {
		name:    "no text",
		content: imessage.MessageContent{Attachments: failed("photo.jpg", "missing")},
		want:    []event.MessageType{event.MsgNotice},
	}, {
		name: "successful attachment merges the caption",
		content: imessage.MessageContent{Body: "Combined caption", Attachments: []imessage.Attachment{
			&imessage.LocalFile{FileName: "photo.png", MimeType: "image/png"}}},
		want: []event.MessageType{event.MsgImage},
		check: func(t *testing.T, parts []*ConvertedMessage) {
			if parts[0].Content.FileName != "photo.png" || parts[0].Content.Body != "Combined caption" {
				t.Errorf("got %q / %q", parts[0].Content.FileName, parts[0].Content.Body)
			}
		},
	}}
	br, _, _ := newTestBridge(t, func(cfg *config.Config) { cfg.Bridge.CaptionInMessage = true })
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			for _, att := range tc.content.Attachments {
				if file, ok := att.(*imessage.LocalFile); ok {
					file.Path = writeTemp(t, file.FileName, minimalPNG)
				}
			}
			parts := portal.convertiMessage(&imessage.Text{MessageHeader: imessage.MessageHeader{GUID: tc.name, ChatGUID: portal.GUID}, MessageContent: tc.content}, portal.MainIntent())
			var got []event.MessageType
			for _, part := range parts {
				got = append(got, part.Content.MsgType)
			}
			if !slices.Equal(got, tc.want) {
				t.Fatalf("got parts %v, want %v", got, tc.want)
			}
			if tc.check != nil {
				tc.check(t, parts)
			}
		})
	}
}

// Downloaded attachments are temp files; every path that skips bridging a
// message must still remove them.
func TestSkippedMessagesRemoveTempAttachments(t *testing.T) {
	t.Parallel()
	br, im, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	seedMessage(br, portal, "dup-msg-1", 0, "$existing")
	attachment := func(name string) (string, []imessage.Attachment) {
		path := writeTemp(t, name, []byte("payload"))
		return path, []imessage.Attachment{&imessage.LocalFile{FileName: name, Path: path}}
	}

	// A backfilled message that's already bridged.
	backfilled, atts := attachment("bf.bin")
	im.setHistory(&imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: "dup-msg-1", ChatGUID: portal.GUID, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: "already bridged", Attachments: atts},
	})
	portal.forwardBackfill()

	// The echo of a message we sent.
	echo, atts := attachment("echo.bin")
	portal.HandleiMessage(&imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: "dup-msg-1", ChatGUID: portal.GUID, IsFromMe: true, Time: time.Now()},
		MessageContent: imessage.MessageContent{Attachments: atts},
	})

	// The echo of a send that timed out, matched by file name.
	portal.messageDedup = map[string]SentMessage{"timeout.jpg": {EventID: "$timeout", Timestamp: time.Now()}}
	timedOut, atts := attachment("timeout.jpg")
	portal.HandleiMessage(&imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: "timeout-echo", ChatGUID: portal.GUID, IsFromMe: true, Time: time.Now()},
		MessageContent: imessage.MessageContent{Attachments: atts},
	})
	for _, path := range []string{backfilled, echo, timedOut} {
		if !fileGone(path) {
			t.Errorf("%s was not removed", filepath.Base(path))
		}
	}

	// An expired timeout entry doesn't match a later message.
	portal.messageDedup = map[string]SentMessage{"hello again": {EventID: "$old", Timestamp: time.Now().Add(-10 * time.Minute), ExpiresAt: time.Now().Add(-time.Minute)}}
	if portal.isDuplicate(br.DB.Message.New(), &imessage.Text{
		MessageHeader:  imessage.MessageHeader{GUID: "later", Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: "hello again"},
	}) {
		t.Fatal("expected the expired entry not to match")
	}
}

// A group avatar that doesn't need uploading still has its temp file removed.
// A downloaded attachment's temp file is removed even when the upload fails.
func TestConvertIMAttachmentDeletesTemp(t *testing.T) {
	t.Parallel()
	br, _, hs := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15550001", room)
	path := writeTemp(t, "photo.jpg", []byte("jpeg-bytes"))
	hs.failOnce(on("upload"), http.StatusInternalServerError, "M_UNKNOWN")
	_, _, err := portal.convertIMAttachment("msg-1", &imessage.LocalFile{Path: path, FileName: "photo.jpg"}, false, portal.MainIntent())
	if err == nil || !fileGone(path) {
		t.Fatalf("expected an upload error and the temp file removed, got %v, removed %v", err, fileGone(path))
	}
}

func TestUpdateAvatarRemovesTempFile(t *testing.T) {
	t.Parallel()
	br, _, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;+;chat123", room)
	path := writeTemp(t, "avatar.jpg", []byte("avatar-bytes"))
	hash := sha256.Sum256([]byte("avatar-bytes"))
	portal.AvatarHash = &hash
	portal.UpdateAvatar(&imessage.LocalFile{Path: path}, nil)
	if !fileGone(path) {
		t.Fatal("expected the temp avatar to be removed")
	}
}
