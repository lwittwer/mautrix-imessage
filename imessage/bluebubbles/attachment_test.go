package bluebubbles

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/rs/zerolog"
)

func TestEmptyHiddenPluginPayloadDownloads(t *testing.T) {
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
		t.Run(tc.name, func(t *testing.T) {
			var mu sync.Mutex
			var requests []string
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				requests = append(requests, r.URL.Path)
				mu.Unlock()
				if strings.HasSuffix(r.URL.Path, "/download") {
					_, _ = w.Write([]byte("abc"))
				} else {
					_ = json.NewEncoder(w).Encode(AttachmentResponse{Status: 200, Data: tc.att})
				}
			}))
			defer srv.Close()

			bb, _ := newTestConnector(t, srv.URL)
			att := tc.att
			att.GUID = "test"
			raw := Message{
				Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
				Attachments: []Attachment{att},
			}

			// When downloadAttachments is false, no HTTP requests are made and metadata stays intact.
			metaOnly, err := bb.convertBBMessageToiMessageWithOptions(raw, false)
			if err != nil {
				t.Fatal(err)
			}
			mu.Lock()
			if len(requests) != 0 {
				mu.Unlock()
				t.Fatalf("downloadAttachments=false generated requests: %v", requests)
			}
			mu.Unlock()
			if len(metaOnly.Attachments) != 1 || metaOnly.Attachments[0].GUID != "test" {
				t.Fatalf("downloadAttachments=false lost metadata: %+v", metaOnly.Attachments)
			}

			msg, err := bb.convertBBMessageToiMessage(raw)
			if err != nil {
				t.Fatal(err)
			}
			defer msg.CleanupTempAttachments()

			mu.Lock()
			defer mu.Unlock()
			if tc.skip {
				if len(requests) != 0 || msg.Attachments != nil {
					t.Fatalf("skipped payload generated requests %v or non-nil attachments %#v", requests, msg.Attachments)
				}
			} else {
				if len(requests) != 2 || requests[0] != "/api/v1/attachment/test" || requests[1] != "/api/v1/attachment/test/download" {
					t.Fatalf("expected info and download requests, got %v", requests)
				}
				if len(msg.Attachments) != 1 || msg.Attachments[0].DownloadError != "" {
					t.Fatalf("expected surviving attachment, got %+v", msg.Attachments)
				}
				data, err := os.ReadFile(msg.Attachments[0].PathOnDisk)
				if err != nil || string(data) != "abc" {
					t.Fatalf("download data = %q, err = %v", data, err)
				}
			}
		})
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
			var mu sync.Mutex
			requestedEmpty := false
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				for _, att := range layout.attachments {
					if r.URL.Path == "/api/v1/attachment/"+att.GUID {
						if att.GUID == "empty" {
							mu.Lock()
							requestedEmpty = true
							mu.Unlock()
						}
						_ = json.NewEncoder(w).Encode(AttachmentResponse{Status: 200, Data: att})
						return
					}
					if r.URL.Path == "/api/v1/attachment/"+att.GUID+"/download" {
						switch att.GUID {
						case "empty":
							mu.Lock()
							requestedEmpty = true
							mu.Unlock()
						case "icon":
							_, _ = w.Write(icon)
						case "hero":
							_, _ = w.Write(hero)
						case "real":
							_, _ = w.Write([]byte("real file"))
						}
						return
					}
				}
				http.NotFound(w, r)
			}))
			defer srv.Close()

			bb, _ := newTestConnector(t, srv.URL)
			for _, richLink := range []bool{false, true} {
				t.Run(fmt.Sprintf("richLink=%v", richLink), func(t *testing.T) {
					raw := Message{
						Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
						Attachments: layout.attachments,
					}
					if richLink {
						raw.BalloonBundleID = urlBalloonBundleID
						raw.PayloadData = map[string]any{
							"URL":   "https://example.com",
							"image": map[string]any{"richLinkImageAttachmentSubstituteIndex": layout.heroIdx},
							"icon":  map[string]any{"richLinkImageAttachmentSubstituteIndex": layout.iconIdx},
						}
					}
					msg, err := bb.convertBBMessageToiMessage(raw)
					if err != nil {
						t.Fatal(err)
					}
					defer msg.CleanupTempAttachments()

					if richLink {
						if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil ||
							!bytes.Equal(msg.RichLink.Image.Source.Data, hero) ||
							msg.RichLink.Icon == nil || msg.RichLink.Icon.Source == nil || !bytes.Equal(msg.RichLink.Icon.Source.Data, icon) {
							t.Fatalf("preview substitute indices lost alignment: %+v", msg.RichLink)
						}
						if len(msg.Attachments) != 1 || msg.Attachments[0].GUID != "real" {
							t.Fatalf("expected only real attachment after rich link folding, got %+v", msg.Attachments)
						}
					} else {
						if len(msg.Attachments) != 3 {
							t.Fatalf("expected 3 non-skipped attachments, got %+v", msg.Attachments)
						}
						for _, att := range msg.Attachments {
							if att.GUID == "empty" {
								t.Fatal("skipped empty payload remained in message.Attachments")
							}
						}
					}

					var realSurviving string
					for _, att := range msg.Attachments {
						if att.GUID == "real" {
							realSurviving = att.PathOnDisk
						}
					}
					data, err := os.ReadFile(realSurviving)
					if err != nil || string(data) != "real file" {
						t.Fatalf("real file changed: data %q, error %v", data, err)
					}
				})
			}

			mu.Lock()
			defer mu.Unlock()
			if requestedEmpty {
				t.Fatal("empty payload generated an HTTP request")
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
		{"source iCloud", 0, 5, "download", nil, true, 0},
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
			bb, _ := newTestConnector(t, "http://bluebubbles.invalid")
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
					data, _ := json.Marshal(AttachmentResponse{
						Status: 200,
						Data:   Attachment{TransferName: "photo.heic", TransferState: tc.infoState},
					})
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
				msg, err := bb.convertBBMessageToiMessage(raw)
				if err != nil {
					t.Fatal(err)
				}
				defer msg.CleanupTempAttachments()

				if len(msg.Attachments) != len(raw.Attachments) || msg.Attachments[0].GUID != "failed" || msg.Attachments[0].DownloadError == "" {
					t.Fatalf("failed attachment slot was lost: %+v", msg.Attachments)
				}
				if mixed {
					if msg.Attachments[1].GUID != "surviving" || msg.Attachments[1].DownloadError != "" {
						t.Fatalf("surviving part shifted or failed: %+v", msg.Attachments)
					}
					data, err := os.ReadFile(msg.Attachments[1].PathOnDisk)
					if err != nil || string(data) != "real file" {
						t.Fatalf("surviving data = %q, error = %v", data, err)
					}
				} else if entries, err := os.ReadDir(tmpDir); err != nil || len(entries) != 0 {
					t.Fatalf("failed download left temp files: %v, error = %v", entries, err)
				}
				if strings.Contains(logs.String(), "secret-pw") || strings.Contains(msg.Attachments[0].DownloadError, "secret-pw") {
					t.Fatal("attachment error leaked password")
				}

				warnings := 0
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
					}
				}
				if (warnings == 1) != tc.warn || warnings > 1 {
					t.Fatalf("got %d warnings, want warning=%v; logs=%s", warnings, tc.warn, logs.String())
				}
			}
		})
	}
}

func TestLegacyDownloadAttachmentDoesNotFalseWarnOnInfoError(t *testing.T) {
	// Legacy callers like GetGroupAvatar call downloadAttachment(guid) without
	// source Attachment metadata. When /api/v1/attachment/{guid} fails with an
	// ordinary non-timeout HTTP error, TransferState is unknown and must not be
	// reported as an iCloud-only attachment.
	bb, _ := newTestConnector(t, "http://bluebubbles.invalid")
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

	_, err := bb.downloadAttachment("group-photo-1")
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
