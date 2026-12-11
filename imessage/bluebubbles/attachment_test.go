package bluebubbles

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-imessage/imessage"
)

// Hidden, empty plugin payloads (link preview metadata) are skipped without
// a request; everything else is downloaded.
func TestEmptyHiddenPluginPayloads(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		name string
		att  Attachment
		skip bool
	}{
		{"hidden filename", Attachment{HideAttachment: true, TransferName: "meta.pluginPayloadAttachment"}, true},
		{"hidden mixed case filename", Attachment{HideAttachment: true, TransferName: "meta.PLUGINPAYLOADATTACHMENT"}, true},
		{"hidden padded filename", Attachment{HideAttachment: true, TransferName: "  meta.pluginPayloadAttachment \t"}, true},
		{"hidden UTI", Attachment{HideAttachment: true, TransferName: "metadata", UTI: "com.apple.PluginPayloadAttachment.data"}, true},
		{"hidden padded UTI", Attachment{HideAttachment: true, TransferName: "metadata", UTI: " com.apple.pluginpayloadattachment "}, true},
		{"nonempty filename", Attachment{HideAttachment: true, TransferName: "image.pluginPayloadAttachment", TotalBytes: 3}, false},
		{"nonempty UTI", Attachment{HideAttachment: true, TransferName: "image", UTI: "pluginpayloadattachment", TotalBytes: 3}, false},
		{"visible plugin", Attachment{TransferName: "image.pluginPayloadAttachment"}, false},
		{"visible UTI", Attachment{TransferName: "image", UTI: "pluginpayloadattachment"}, false},
		{"visible file", Attachment{TransferName: "photo.heic"}, false},
		{"hidden ordinary file", Attachment{HideAttachment: true, TransferName: "photo.heic"}, false},
		{"suffix required", Attachment{HideAttachment: true, TransferName: "meta.pluginPayloadAttachment.png"}, false},
	} {
		f := newFakeBB(t)
		att := tc.att
		att.GUID = "test"
		f.addAttachment(att, []byte("abc"))
		bb, _ := f.connector()
		raw := Message{Chats: []Chat{{GUID: dm}}, Attachments: []Attachment{att}}

		// Metadata-only conversion skips the same attachments.
		metaOnly := bb.convertContent(raw, false)
		if tc.skip != (metaOnly.Attachments == nil) || (!tc.skip && metaOnly.Attachments[0].Name() != att.TransferName) || f.count("", "/") != 0 {
			t.Errorf("%s: metadata-only attachments %+v", tc.name, metaOnly.Attachments)
			continue
		}
		msg := convert[*imessage.Text](t, bb, raw)
		t.Cleanup(func() { imessage.RemoveTempFiles(msg) })
		if tc.skip {
			if msg.Attachments != nil || f.count("", "/") != 0 {
				t.Errorf("%s: expected skipped, got %+v", tc.name, msg.Attachments)
			}
			continue
		}
		if len(msg.Attachments) != 1 || f.count("GET", "/api/v1/attachment/test") != 2 {
			t.Errorf("%s: expected downloaded, got %+v", tc.name, msg.Attachments)
			continue
		}
		if data, err := os.ReadFile(localPath(t, msg.Attachments[0])); err != nil || string(data) != "abc" {
			t.Errorf("%s: downloaded %q, %v", tc.name, data, err)
		}
	}

	// Only an explicit zero size counts as empty.
	for raw, empty := range map[string]bool{
		`{"guid":"a","hideAttachment":true,"transferName":"meta.pluginPayloadAttachment","totalBytes":0}`:    true,
		`{"guid":"a","hideAttachment":true,"transferName":"hero.pluginPayloadAttachment","totalBytes":12}`:   false,
		`{"guid":"a","hideAttachment":true,"transferName":"hero.pluginPayloadAttachment"}`:                   false,
		`{"guid":"a","hideAttachment":true,"transferName":"hero.pluginPayloadAttachment","totalBytes":null}`: false,
	} {
		var att Attachment
		if err := json.Unmarshal([]byte(raw), &att); err != nil {
			t.Fatal(err)
		}
		if got := isEmptyHiddenPluginPayload(att); got != empty {
			t.Errorf("isEmptyHiddenPluginPayload(%s) = %v", raw, got)
		}
	}
}

func TestSkippedPluginPayloadPreservesRichLinkIndicesAcrossPositions(t *testing.T) {
	hero := makeTestPNG(t, 64, 32)
	icon := makeTestPNG(t, 16, 16)

	emptyAtt := Attachment{GUID: "empty", HideAttachment: true, TransferName: "empty.pluginPayloadAttachment"}
	iconAtt := Attachment{GUID: "icon", HideAttachment: true, TransferName: "icon.pluginPayloadAttachment", TotalBytes: int64(len(icon))}
	heroAtt := Attachment{GUID: "hero", HideAttachment: true, TransferName: "hero.pluginPayloadAttachment", TotalBytes: int64(len(hero))}
	realAtt := Attachment{GUID: "real", TransferName: "notes.txt"}

	// Sweep the skipped slot across start (0), middle (2), and end (3).
	layouts := []struct {
		name        string
		attachments []Attachment
		iconIdx     int
		heroIdx     int
	}{
		{"skipped at start", []Attachment{emptyAtt, iconAtt, heroAtt, realAtt}, 1, 2},
		{"skipped in middle", []Attachment{iconAtt, heroAtt, emptyAtt, realAtt}, 0, 1},
		{"skipped at end", []Attachment{iconAtt, realAtt, heroAtt, emptyAtt}, 0, 2},
	}

	for _, layout := range layouts {
		t.Run(layout.name, func(t *testing.T) {
			f := newFakeBB(t)
			f.addAttachment(iconAtt, icon)
			f.addAttachment(heroAtt, hero)
			f.addAttachment(realAtt, []byte("real file"))
			bb, _ := f.connector()
			for _, richLink := range []bool{false, true} {
				t.Run(fmt.Sprintf("richLink=%v", richLink), func(t *testing.T) {
					raw := Message{
						Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
						Attachments: layout.attachments,
					}
					if richLink {
						raw.BalloonBundleID = urlBalloonBundleID
						raw.PayloadData = jsonPayload(t, map[string]any{
							"URL":   "https://example.com",
							"image": map[string]any{"richLinkImageAttachmentSubstituteIndex": layout.heroIdx},
							"icon":  map[string]any{"richLinkImageAttachmentSubstituteIndex": layout.iconIdx},
						})
					}
					msg := convert[*imessage.Text](t, bb, raw)
					defer imessage.RemoveTempFiles(msg)

					if richLink {
						if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil ||
							!bytes.Equal(msg.RichLink.Image.Source.Data, hero) {
							t.Fatalf("preview substitute indices lost alignment: %+v", msg.RichLink)
						}
						if len(msg.Attachments) != 1 || msg.Attachments[0].Name() != realAtt.TransferName {
							t.Fatalf("expected only real attachment after rich link folding, got %+v", msg.Attachments)
						}
					} else {
						if len(msg.Attachments) != 3 {
							t.Fatalf("expected 3 non-skipped attachments, got %+v", msg.Attachments)
						}
						for _, att := range msg.Attachments {
							if att.Name() == emptyAtt.TransferName {
								t.Fatal("skipped empty payload remained in message.Attachments")
							}
						}
					}

					var realSurviving string
					for _, att := range msg.Attachments {
						if att.Name() == realAtt.TransferName {
							realSurviving = localPath(t, att)
						}
					}
					data, err := os.ReadFile(realSurviving)
					if err != nil || string(data) != "real file" {
						t.Fatalf("real file changed: data %q, error %v", data, err)
					}
				})
			}

			if n := f.count("", "/api/v1/attachment/empty"); n != 0 {
				t.Fatalf("expected no request for the empty payload, got %d", n)
			}
		})
	}
}

type attachmentTimeoutBody struct{}

func (attachmentTimeoutBody) Read([]byte) (int, error) { return 0, context.DeadlineExceeded }
func (attachmentTimeoutBody) Close() error             { return nil }

func TestAttachmentDownloadFailureWarnings(t *testing.T) {
	for _, tc := range []struct {
		name        string
		sourceState int
		infoState   int
		phase       string
		failure     error
		warn        bool
		wantState   int
	}{
		{"stale source iCloud overridden by fresh info", 0, 5, "download", nil, false, 5},
		{"both iCloud", 0, 0, "download", nil, true, 0},
		{"info iCloud", 5, 0, "download", nil, true, 0},
		{"ordinary HTTP failure", 5, 5, "download", nil, false, 5},
		{"download deadline", 5, 5, "download", context.DeadlineExceeded, true, 5},
		{"download network timeout", 5, 5, "download", &net.DNSError{Err: "timeout secret-pw", IsTimeout: true}, true, 5},
		{"info deadline", 5, 5, "info", context.DeadlineExceeded, true, 5},
		{"info iCloud failure", 0, 5, "info", nil, true, 0},
		{"body deadline", 5, 5, "body", nil, true, 5},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			t.Setenv("TMPDIR", tmpDir)
			bb, _ := newTestConnector(t)
			var logs bytes.Buffer
			bb.log = zerolog.New(&logs)
			client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
				isDownload := strings.HasSuffix(req.URL.Path, "/download")
				failed := strings.Contains(req.URL.Path, "/failed")
				if failed && ((tc.phase == "info" && !isDownload) || (tc.phase == "download" && isDownload)) {
					if tc.failure != nil {
						return nil, tc.failure
					}
					return &http.Response{
						StatusCode: 500,
						Body:       io.NopCloser(strings.NewReader("missing secret-pw")),
						Header:     make(http.Header),
					}, nil
				}
				body := io.NopCloser(strings.NewReader("real file"))
				if !isDownload {
					data, err := json.Marshal(apiResponse[Attachment]{
						Status: 200,
						Data:   Attachment{TransferName: "photo.heic", TransferState: tc.infoState},
					})
					if err != nil {
						return nil, err
					}
					body = io.NopCloser(bytes.NewReader(data))
				} else if failed && tc.phase == "body" {
					body = attachmentTimeoutBody{}
				}
				return &http.Response{StatusCode: 200, Body: body, Header: make(http.Header)}, nil
			})}
			bb.httpClient, bb.mediaHTTPClient = client, client

			// Check both attachment-only failure retention and a surviving second part.
			for _, mixed := range []bool{false, true} {
				logs.Reset()
				raw := Message{
					Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
					Attachments: []Attachment{
						{GUID: "failed", TransferName: "photo.heic", TransferState: tc.sourceState},
					},
				}
				if mixed {
					raw.Attachments = append(raw.Attachments, Attachment{GUID: "surviving", TransferName: "real.txt", TransferState: 5})
				}
				msg := convert[*imessage.Text](t, bb, raw)
				defer imessage.RemoveTempFiles(msg)

				if len(msg.Attachments) != len(raw.Attachments) {
					t.Fatalf("failed attachment slot was lost: %+v", msg.Attachments)
				}
				if failed, ok := msg.Attachments[0].(*imessage.FailedDownload); !ok || failed.FileName != "photo.heic" || failed.Err == "" {
					t.Fatalf("failed attachment slot was lost: %+v", msg.Attachments)
				}
				if mixed {
					surviving, ok := msg.Attachments[1].(*imessage.LocalFile)
					if !ok {
						t.Fatalf("surviving part shifted or failed: %+v", msg.Attachments)
					}
					data, err := os.ReadFile(surviving.Path)
					if err != nil || string(data) != "real file" {
						t.Fatalf("surviving data = %q, error = %v", data, err)
					}
				} else if entries, err := os.ReadDir(tmpDir); err != nil || len(entries) != 0 {
					t.Fatalf("failed download left temp files: %v, error = %v", entries, err)
				}
				if strings.Contains(logs.String(), "secret-pw") || strings.Contains(msg.Attachments[0].(*imessage.FailedDownload).Err, "secret-pw") {
					t.Fatal("attachment error leaked password")
				}

				warnings := 0
				innerErrors := 0
				for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
					if line == "" {
						continue
					}
					var entry map[string]any
					if err := json.Unmarshal([]byte(line), &entry); err != nil {
						t.Fatal(err)
					}
					if entry["level"] == "warn" {
						warnings++
						if entry["attachmentGUID"] != "failed" || entry["fileName"] != "photo.heic" ||
							entry["transferState"] != float64(tc.wantState) || !strings.Contains(entry["message"].(string), "iCloud") ||
							!strings.Contains(entry["message"].(string), "not downloaded locally") {
							t.Fatalf("unclear warning: %v", entry)
						}
					} else if entry["level"] == "error" && entry["guid"] == "failed" {
						innerErrors++
					}
				}
				if (warnings == 1) != tc.warn || warnings > 1 {
					t.Fatalf("got %d warnings, want warning=%v; logs=%s", warnings, tc.warn, logs.String())
				}
				if tc.warn && innerErrors != 0 {
					t.Fatalf("expected no duplicate inner error log when iCloud/timeout warning fired, got %d; logs=%s", innerErrors, logs.String())
				}
				if !tc.warn && innerErrors != 1 {
					t.Fatalf("expected 1 inner error log when no iCloud/timeout warning fired, got %d; logs=%s", innerErrors, logs.String())
				}
			}
		})
	}
}

func TestLegacyDownloadAttachmentDoesNotFalseWarnOnInfoError(t *testing.T) {
	// Callers without source Attachment metadata pass nil to downloadAttachment.
	// When /api/v1/attachment/{guid} fails with an ordinary non-timeout HTTP
	// error, TransferState is unknown and must not be reported as an iCloud-only
	// attachment.
	bb, _ := newTestConnector(t)
	var logs bytes.Buffer
	bb.log = zerolog.New(&logs)
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode: http.StatusNotFound,
			Body:       io.NopCloser(strings.NewReader("not found secret-pw")),
			Header:     make(http.Header),
		}, nil
	})}
	bb.httpClient, bb.mediaHTTPClient = client, client

	_, err := bb.downloadAttachment("group-photo-1", nil)
	if err == nil {
		t.Fatal("expected error from 404 attachment info")
	}
	if strings.Contains(err.Error(), "secret-pw") || strings.Contains(logs.String(), "secret-pw") {
		t.Fatal("legacy downloadAttachment leaked password")
	}
	for _, line := range strings.Split(strings.TrimSpace(logs.String()), "\n") {
		if line == "" {
			continue
		}
		var entry map[string]any
		if err := json.Unmarshal([]byte(line), &entry); err != nil {
			continue
		}
		if entry["level"] == "warn" {
			t.Fatalf("legacy group-photo /info 404 should not log iCloud warning, got: %s", line)
		}
	}
}

func TestEditAttachmentFilteringConsistency(t *testing.T) {
	emptyPayload := Attachment{
		GUID:           "att-empty-plugin",
		TransferName:   "empty.pluginPayloadAttachment",
		HideAttachment: true,
		TotalBytes:     0,
	}
	realPhoto := Attachment{
		GUID:           "att-real-photo",
		TransferName:   "photo.jpg",
		MimeType:       "image/jpeg",
		HideAttachment: false,
		TotalBytes:     9,
		TransferState:  5,
	}

	for _, captionInMessage := range []bool{false, true} {
		t.Run(fmt.Sprintf("captionInMessage=%v", captionInMessage), func(t *testing.T) {
			f := newFakeBB(t)
			f.addAttachment(realPhoto, []byte("photo-bin"))
			bb, fb := f.connector()
			fb.captionInMessage = captionInMessage

			baseMs := time.Now().Add(-time.Minute).UnixMilli()
			editMsg := Message{
				GUID:        "edit-msg-1",
				DateCreated: baseMs,
				DateEdited:  baseMs + 5000,
				Text:        "edited caption",
				Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
				Handle:      Handle{Address: "+15551234567", Service: "iMessage"},
				Attachments: []Attachment{emptyPayload, realPhoto},
			}
			rawJSON, err := json.Marshal(editMsg)
			if err != nil {
				t.Fatal(err)
			}

			// Delivery conversion and edit conversion must agree on the filtered attachment list.
			delivered := convert[*imessage.Text](t, bb, editMsg)
			defer imessage.RemoveTempFiles(delivered)
			if len(delivered.Attachments) != 1 || delivered.Attachments[0].Name() != realPhoto.TransferName {
				t.Fatalf("expected 1 filtered attachment (%s) on delivery, got %+v", realPhoto.GUID, delivered.Attachments)
			}
			before := f.count("", "/api/v1/attachment/")

			if err := bb.handleEvent(MessageUpdated, rawJSON); err != nil {
				t.Fatalf("handleMessageUpdated failed: %v", err)
			}

			forwarded := mustRecvMessage[*imessage.Edit](t, bb)
			defer imessage.RemoveTempFiles(forwarded)

			if len(forwarded.Attachments) != 1 || forwarded.Attachments[0].Name() != realPhoto.TransferName {
				t.Fatalf("expected 1 filtered attachment (%s) on edit, got %+v", realPhoto.GUID, forwarded.Attachments)
			}

			if n := f.count("", "/api/v1/attachment/"+emptyPayload.GUID); n != 0 {
				t.Fatalf("expected no request for the empty payload, got %d", n)
			}
			paths := f.count("", "/api/v1/attachment/") - before
			_, downloaded := forwarded.Attachments[0].(*imessage.LocalFile)
			if captionInMessage {
				if paths != 2 || !downloaded {
					t.Fatalf("captionInMessage=true edit with 1 effective attachment must download it; paths=%v att=%+v", paths, forwarded.Attachments[0])
				}
			} else {
				if paths != 0 || downloaded {
					t.Fatalf("captionInMessage=false edit must stay metadata-only; paths=%v att=%+v", paths, forwarded.Attachments[0])
				}
			}
		})
	}
}

// A failed attachment body read doesn't leak the password into the error or
// the logs.
func TestAttachmentBodyErrorIsRedacted(t *testing.T) {
	t.Parallel()
	bb, _ := newTestConnector(t)
	var logs bytes.Buffer
	bb.log = zerolog.New(&logs)
	client := &http.Client{Transport: roundTripFunc(func(req *http.Request) (*http.Response, error) {
		body := io.NopCloser(strings.NewReader(`{"status":200,"data":{}}`))
		if strings.HasSuffix(req.URL.Path, "/download") {
			body = io.NopCloser(iotest.ErrReader(errors.New("read failed secret-pw")))
		}
		return &http.Response{StatusCode: http.StatusOK, Body: body, Header: make(http.Header)}, nil
	})}
	bb.httpClient, bb.mediaHTTPClient = client, client
	_, err := bb.downloadAttachment("att-1", nil)
	if err == nil || strings.Contains(err.Error(), "secret-pw") || strings.Contains(logs.String(), "secret-pw") {
		t.Fatalf("expected a redacted error, got %v; logs=%s", err, logs.String())
	}
}
