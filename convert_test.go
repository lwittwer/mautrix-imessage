package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"strings"
	"testing"
	"time"

	"maunium.net/go/mautrix/bridge"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

func previewPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 10, G: 20, B: 30, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func TestConvertRichLinkToBeeper(t *testing.T) {
	t.Parallel()
	pngBytes := previewPNG(t, 48, 24)
	image := func(mime string, data []byte, size *imessage.RichLinkAssetSize) *imessage.RichLinkAsset {
		return &imessage.RichLinkAsset{MimeType: mime, Size: size, Source: &imessage.RichLinkAssetSource{Data: data}}
	}
	cases := []struct {
		name       string
		encrypted  bool
		failUpload bool
		link       *imessage.RichLink
		check      func(t *testing.T, p *BeeperLinkPreview, uploads []hsRequest)
	}{{
		// The image's own MIME type wins over the link's item type, and given
		// dimensions are used as-is.
		name: "explicit image type and size",
		link: &imessage.RichLink{URL: "https://example.com/full", OriginalURL: "https://example.com/short",
			Title: "Example", Summary: "Summary", ItemType: "article", Image: image("image/jpeg", pngBytes, &imessage.RichLinkAssetSize{Width: 1200, Height: 630})},
		check: func(t *testing.T, p *BeeperLinkPreview, uploads []hsRequest) {
			if p.Type != "article" || p.ImageType != "image/jpeg" || p.ImageWidth != 1200 || p.ImageHeight != 630 || p.ImageSize != len(pngBytes) {
				t.Errorf("preview = %+v", p)
			}
			if len(uploads) != 1 || uploads[0].Type != "image/jpeg" || p.ImageURL != id.ContentURIString("mxc://example.com/"+uploads[0].Key) {
				t.Errorf("expected one image/jpeg upload backing ImageURL %q, got %+v", p.ImageURL, uploads)
			}
		},
	}, {
		name: "detected type and decoded size, selected text preferred",
		link: &imessage.RichLink{URL: "https://example.com/2", Title: "PNG", Summary: "Fallback", SelectedText: "Selected",
			ItemType: "website", Image: image("", pngBytes, nil)},
		check: func(t *testing.T, p *BeeperLinkPreview, uploads []hsRequest) {
			if p.Description != "Selected" || p.ImageType != "image/png" || p.ImageWidth != 48 || p.ImageHeight != 24 {
				t.Errorf("preview = %+v", p)
			}
			if len(uploads) != 1 || uploads[0].Type != "image/png" {
				t.Errorf("uploads = %+v", uploads)
			}
		},
	}, {
		// A source without data used to panic.
		name: "nil data skips upload",
		link: &imessage.RichLink{URL: "https://example.com/no-data", Image: image("image/jpeg", nil, nil)},
		check: func(t *testing.T, p *BeeperLinkPreview, uploads []hsRequest) {
			if p.ImageURL != "" || p.ImageEncryption != nil || p.ImageSize != 0 || len(uploads) != 0 {
				t.Errorf("preview = %+v, uploads = %d", p, len(uploads))
			}
		},
	}, {
		name: "empty data skips upload",
		link: &imessage.RichLink{URL: "https://example.com/empty", Image: image("", []byte{}, nil)},
		check: func(t *testing.T, p *BeeperLinkPreview, uploads []hsRequest) {
			if p.ImageURL != "" || p.ImageSize != 0 || len(uploads) != 0 {
				t.Errorf("preview = %+v, uploads = %d", p, len(uploads))
			}
		},
	}, {
		name:      "encrypted portal uploads ciphertext",
		encrypted: true,
		link:      &imessage.RichLink{URL: "https://example.com/enc", Image: image("image/png", pngBytes, nil)},
		check: func(t *testing.T, p *BeeperLinkPreview, uploads []hsRequest) {
			if len(uploads) != 1 || uploads[0].Type != "application/octet-stream" {
				t.Fatalf("expected one opaque upload, got %+v", uploads)
			}
			if p.ImageURL != "" || p.ImageEncryption == nil || p.ImageEncryption.URL != id.ContentURIString("mxc://example.com/"+uploads[0].Key) {
				t.Errorf("preview = %+v", p)
			}
		},
	}, {
		// A failed upload must not leave an encryption block with no URL.
		name:       "encrypted upload failure",
		encrypted:  true,
		failUpload: true,
		link:       &imessage.RichLink{URL: "https://example.com/enc-fail", Image: image("image/png", pngBytes, nil)},
		check: func(t *testing.T, p *BeeperLinkPreview, _ []hsRequest) {
			if p.ImageEncryption != nil || p.ImageURL != "" {
				t.Errorf("preview = %+v", p)
			}
		},
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			br, _, hs := newTestBridge(t)
			portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
			portal.Encrypted = tc.encrypted
			if tc.failUpload {
				hs.fail(on("upload"), http.StatusInternalServerError, "M_UNKNOWN")
			}
			var original []byte
			if tc.link.Image.Source.Data != nil {
				original = bytes.Clone(tc.link.Image.Source.Data)
			}
			preview := portal.convertRichLinkToBeeper("link-guid", tc.link)
			if preview == nil {
				t.Fatal("expected a preview")
			}
			if original != nil && !bytes.Equal(original, tc.link.Image.Source.Data) {
				t.Error("expected the source image not to be modified in place")
			}
			tc.check(t, preview, hs.log(on("upload"), succeeded))
		})
	}
	br, _, _ := newTestBridge(t)
	if seedPortal(t, br, "iMessage;-;+1", room).convertRichLinkToBeeper("link-guid", nil) != nil {
		t.Error("expected no preview for no link")
	}
}

func linkMessage(portal *Portal, thumbnail []byte) *imessage.Text {
	return &imessage.Text{
		MessageHeader: imessage.MessageHeader{GUID: "link-guid", ChatGUID: portal.GUID, Sender: portal.Identifier, Time: time.Now()},
		MessageContent: imessage.MessageContent{Body: "https://example.com", RichLink: &imessage.RichLink{
			OriginalURL: "https://example.com",
			Title:       "Example",
			Image:       &imessage.RichLinkAsset{Source: &imessage.RichLinkAssetSource{Data: thumbnail}},
		}},
	}
}

// sentLinkPreview returns the preview of the only message sent to room.
func sentLinkPreview(t *testing.T, hs *fakeHS) BeeperLinkPreview {
	t.Helper()
	events := hs.events(room, "m.room.message")
	if len(events) != 1 {
		t.Fatalf("expected one message to be sent, got %d", len(events))
	}
	var content struct {
		Previews []BeeperLinkPreview `json:"com.beeper.linkpreviews"`
	}
	if err := json.Unmarshal(events[0].Content, &content); err != nil || len(content.Previews) != 1 {
		t.Fatalf("expected one link preview, got %s (%v)", events[0].Content, err)
	}
	return content.Previews[0]
}

// With async media, a link message is sent while its thumbnail is still
// uploading, and the upload fills the MXC the message points at.
func TestLinkSentBeforeThumbnailUpload(t *testing.T) {
	t.Parallel()
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", encrypted), func(t *testing.T) {
			br, _, hs := newTestBridge(t, func(cfg *config.Config) { cfg.Homeserver.AsyncMedia = true })
			portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
			portal.Encrypted = encrypted // without br.Crypto, events stay readable
			thumbnail := previewPNG(t, 48, 24)
			entered, release := hs.gate(on("upload"))
			handled := make(chan struct{})
			go func() {
				defer close(handled)
				portal.HandleiMessage(linkMessage(portal, thumbnail))
			}()
			waitClosed(t, entered, "the thumbnail upload to start")
			waitClosed(t, handled, "the message to be handled while the upload is blocked")
			preview := sentLinkPreview(t, hs)
			release()
			waitUntil(t, func() bool { return hs.count(on("upload"), succeeded) == 1 }, "the upload to finish")

			upload := hs.log(on("upload"))[0]
			if upload.Actor != br.Bot.UserID {
				t.Errorf("expected the bot to upload, got %s", upload.Actor)
			}
			url, data, wantType := preview.ImageURL, bytes.Clone(upload.Body), "image/png"
			if encrypted {
				if url != "" || preview.ImageEncryption == nil {
					t.Fatalf("expected only an encrypted thumbnail, got %+v", preview)
				}
				url, wantType = preview.ImageEncryption.URL, "application/octet-stream"
				if err := preview.ImageEncryption.DecryptInPlace(data); err != nil {
					t.Fatal(err)
				}
			} else if preview.ImageEncryption != nil {
				t.Errorf("expected no encryption info in a plain room, got %+v", preview.ImageEncryption)
			}
			if upload.Type != wantType {
				t.Errorf("expected a %s upload, got %s", wantType, upload.Type)
			}
			if url != id.ContentURIString("mxc://example.com/"+upload.Key) {
				t.Errorf("expected the preview to point at the uploaded MXC %s, got %s", upload.Key, url)
			}
			if !bytes.Equal(data, thumbnail) {
				t.Error("expected the uploaded thumbnail to match the original")
			}
		})
	}
}

// If the thumbnail's MXC can't be reserved, the link is still sent with its
// text, but without a thumbnail or an upload.
func TestLinkSentWithoutThumbnailWhenReservationFails(t *testing.T) {
	t.Parallel()
	for _, encrypted := range []bool{false, true} {
		t.Run(fmt.Sprintf("encrypted=%v", encrypted), func(t *testing.T) {
			br, _, hs := newTestBridge(t, func(cfg *config.Config) { cfg.Homeserver.AsyncMedia = true })
			portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
			portal.Encrypted = encrypted // without br.Crypto, events stay readable
			hs.fail(on("create_mxc"), http.StatusInternalServerError, "M_UNKNOWN")
			portal.HandleiMessage(linkMessage(portal, previewPNG(t, 48, 24)))

			if hs.count(on("create_mxc")) == 0 {
				t.Error("expected an attempt to reserve the MXC")
			}
			preview := sentLinkPreview(t, hs)
			if preview.Title != "Example" || preview.MatchedURL != "https://example.com" {
				t.Errorf("expected the preview to keep its title and URL, got %+v", preview)
			}
			if preview.ImageURL != "" || preview.ImageEncryption != nil {
				t.Errorf("expected no thumbnail, got %+v", preview)
			}
			if n := hs.count(on("upload")); n != 0 {
				t.Errorf("expected no uploads, got %d", n)
			}
		})
	}
}

// decryptingCrypto mimics bridge.Crypto.Decrypt, which returns the event
// with its content already parsed.
type decryptingCrypto struct {
	bridge.Crypto
	plaintext *event.Event
}

func (c *decryptingCrypto) Decrypt(*event.Event) (*event.Event, error) { return c.plaintext, nil }

// Replies to Matrix messages carry a quoted fallback naming the target's
// sender, whether the target is encrypted or its content doesn't parse.
func TestReplyFallbackQuotesTarget(t *testing.T) {
	t.Parallel()
	const alice = id.UserID("@alice:example.com")
	cases := []struct {
		name     string
		typ      string
		content  map[string]any
		crypto   func(target id.EventID) bridge.Crypto
		wantBody string
	}{{
		name:    "encrypted target",
		typ:     "m.room.encrypted",
		content: map[string]any{"algorithm": "m.megolm.v1.aes-sha2", "ciphertext": "opaque", "session_id": "session"},
		crypto: func(target id.EventID) bridge.Crypto {
			return &decryptingCrypto{plaintext: &event.Event{ID: target, RoomID: room, Sender: alice, Type: event.EventMessage,
				Content: event.Content{Parsed: &event.MessageEventContent{MsgType: event.MsgText, Body: "original text"}}}}
		},
		wantBody: "> <@alice:example.com> original text",
	}, {
		// Before parse errors were checked this case still produced a fallback.
		name:     "unparseable target",
		typ:      "m.room.message",
		content:  map[string]any{"msgtype": "m.text", "body": 42},
		wantBody: "> <@alice:example.com>",
	}}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			br, _, hs := newTestBridge(t)
			target := hs.addEvent(room, alice, tc.typ, tc.content)
			if tc.crypto != nil {
				br.Crypto = tc.crypto(target)
			}
			portal := seedPortal(t, br, "iMessage;+;chat-reply", room)
			seedMessage(br, portal, "target-guid", 0, target)
			parts := portal.convertiMessage(&imessage.Text{
				MessageHeader:  imessage.MessageHeader{GUID: "reply-guid", ChatGUID: portal.GUID, Time: time.Now()},
				MessageContent: imessage.MessageContent{Body: "my reply"},
				ReplyTo:        &imessage.PartRef{GUID: "target-guid"},
			}, portal.MainIntent())
			if len(parts) != 1 {
				t.Fatalf("expected one part, got %d", len(parts))
			}
			content := parts[0].Content
			if content.RelatesTo.GetReplyTo() != target {
				t.Fatalf("expected a reply to %s, got %+v", target, content.RelatesTo)
			}
			if !strings.Contains(content.Body, tc.wantBody) || !strings.Contains(content.FormattedBody, "<mx-reply>") {
				t.Errorf("expected a quoted fallback, got %q / %q", content.Body, content.FormattedBody)
			}
		})
	}
}

// A reply resolves to the stored part it targets. A missing part falls back
// to the message's last stored part only if that's lower, as when a caption
// was merged into its attachment by caption_in_message.
func TestReplyTargetPartFallback(t *testing.T) {
	t.Parallel()
	cases := []struct {
		name   string
		hungry bool
		stored []int
		target imessage.PartRef
		want   func(*Portal) id.EventID
	}{
		{name: "caption folded into part 0", stored: []int{0}, target: imessage.PartRef{GUID: "msg", Part: 1},
			want: func(*Portal) id.EventID { return "$msg.0" }},
		{name: "exact part wins", stored: []int{0, 1}, target: imessage.PartRef{GUID: "msg", Part: 1},
			want: func(*Portal) id.EventID { return "$msg.1" }},
		{name: "missing part 0 doesn't fall forward", stored: []int{1}, target: imessage.PartRef{GUID: "msg"},
			want: func(*Portal) id.EventID { return "" }},
		{name: "missing middle part doesn't fall forward", stored: []int{0, 2}, target: imessage.PartRef{GUID: "msg", Part: 1},
			want: func(*Portal) id.EventID { return "" }},
		{name: "unknown message on hungryserv", hungry: true, target: imessage.PartRef{GUID: "msg", Part: 1},
			want: func(p *Portal) id.EventID { return p.deterministicEventID("msg", 1) }},
		{name: "folded part on hungryserv", hungry: true, stored: []int{0}, target: imessage.PartRef{GUID: "msg", Part: 1},
			want: func(*Portal) id.EventID { return "$msg.0" }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var opts []func(*config.Config)
			if tc.hungry {
				opts = append(opts, withHungryBatchSend)
			}
			br, _, _ := newTestBridge(t, opts...)
			portal := seedPortal(t, br, "iMessage;+;chat-parts", room)
			for _, part := range tc.stored {
				seedMessage(br, portal, "msg", part, id.EventID(fmt.Sprintf("$msg.%d", part)))
			}
			if got, _ := portal.GetReplyEvent(tc.target); got != tc.want(portal) {
				t.Fatalf("got reply target %q, want %q", got, tc.want(portal))
			}
		})
	}
}
