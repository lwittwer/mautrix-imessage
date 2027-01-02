package bluebubbles

import (
	"bytes"
	"encoding/json"
	"errors"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	"github.com/rs/zerolog"

	"go.mau.fi/mautrix-imessage/imessage"
)

func makeTestPNG(t *testing.T, w, h int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, w, h))
	img.Set(0, 0, color.RGBA{R: 255, G: 0, B: 0, A: 255})
	var buf bytes.Buffer
	if err := png.Encode(&buf, img); err != nil {
		t.Fatalf("failed to encode test PNG: %v", err)
	}
	return buf.Bytes()
}

func TestTextContainsURL(t *testing.T) {
	tests := []struct {
		name string
		text string
		want bool
	}{
		{name: "simple https", text: "https://example.com", want: true},
		{name: "simple http", text: "http://example.com/path?a=1&b=2#frag", want: true},
		{name: "uppercase scheme", text: "HTTPS://EXAMPLE.COM/News", want: true},
		{name: "embedded in sentence", text: "Check out https://example.com/article!", want: true},
		{name: "wrapped in parens", text: "See (https://example.com/page) for details", want: true},
		{name: "wikipedia balanced parens", text: "https://en.wikipedia.org/wiki/Go_(programming_language)", want: true},
		{name: "wrapped in angle brackets", text: "<https://example.com>", want: true},
		{name: "ipv4 host", text: "http://192.168.1.10:8080/status", want: true},
		{name: "ipv6 host", text: "http://[::1]:8080/status", want: true},
		{name: "idn domain", text: "https://münchen.de/info", want: true},
		{name: "punycode tld", text: "https://example.xn--p1ai/test", want: true},
		{name: "invalid first then valid second", text: "not http:// or https://example.org/ok", want: true},
		{name: "after colon prefix", text: "link:https://example.com/test", want: true},
		{name: "unicode before url", text: "İ look at https://example.com", want: true},

		{name: "empty", text: "", want: false},
		{name: "plain text", text: "hello world, how are you?", want: false},
		{name: "domain without scheme", text: "visit example.com today", want: false},
		{name: "bare https scheme", text: "https://", want: false},
		{name: "bare http with slash", text: "http:///path", want: false},
		{name: "bare https with query", text: "https://?foo=bar", want: false},
		{name: "ftp scheme", text: "ftp://files.example.com/pub", want: false},
		{name: "javascript scheme", text: "javascript:alert(1)", want: false},
		{name: "mailto scheme", text: "mailto:user@example.com", want: false},
		{name: "prefixed custom scheme", text: "customhttp://example.com", want: false},
		{name: "hyphenated custom scheme", text: "my-https://example.com", want: false},
		{name: "single label host", text: "https://notadomain/path", want: false},
		{name: "leading dot host", text: "https://.example.com", want: false},
		{name: "trailing dot only host", text: "https://example.", want: false},
		{name: "double dot host", text: "https://foo..bar.com", want: false},
		{name: "numeric tld non-ip", text: "https://1.2/path", want: false},
		{name: "invalid percent escape", text: "https://example.com/%ZZ", want: false},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			if got := textContainsURL(tc.text); got != tc.want {
				t.Fatalf("textContainsURL(%q) = %v, want %v", tc.text, got, tc.want)
			}
		})
	}
}

func TestSendMessageDDScan(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.on("POST /api/v1/message/text", reply(Message{GUID: "msg-guid", DateCreated: 1700000000000, Chats: []Chat{{GUID: dm}}}))
	bb, _ := f.connector()
	cases := []struct {
		text       string
		privateAPI bool
		ddScan     bool
		method     string
	}{
		{"Check https://example.com/news", true, true, "private-api"},
		{"Just a normal message", true, false, "private-api"},
		// AppleScript can't scan for links.
		{"Check https://example.com/news", false, false, "apple-script"},
	}
	for i, tc := range cases {
		bb.usingPrivateAPI.Store(tc.privateAPI)
		if _, err := bb.SendMessage(dm, tc.text, "", 0); err != nil {
			t.Fatal(err)
		}
		var body map[string]any
		f.log("POST", "/api/v1/message/text")[i].decode(t, &body)
		// ddScan is omitted, not false, when off.
		scan, present := body["ddScan"]
		if present != tc.ddScan || (present && scan != true) || body["method"] != tc.method {
			t.Errorf("%q with private API %v: ddScan %v, method %v", tc.text, tc.privateAPI, body["ddScan"], body["method"])
		}
	}
}

func TestParseRichLinkPayload_StandardNSKeyedArchiver(t *testing.T) {
	// Realistic BlueBubbles bplist-parser JSON array with nested UIDs, NSDictionary (NS.keys+NS.objects),
	// NSURL (NS.relative + chained NS.base), imageMetadata/iconMetadata, and CGSize string.
	payloadJSON := `[
		{
			"$version": 100000,
			"$archiver": "NSKeyedArchiver",
			"$top": { "root": { "UID": 1 } },
			"$objects": [
				"$null",
				{
					"$class": { "UID": 19 },
					"NS.keys": [ { "UID": 2 } ],
					"NS.objects": [ { "UID": 3 } ]
				},
				"richLinkMetadata",
				{
					"$class": { "UID": 18 },
					"originalURL": { "UID": 4 },
					"URL": { "UID": 7 },
					"title": { "UID": 9 },
					"summary": { "UID": 10 },
					"siteName": { "UID": 11 },
					"itemType": "article",
					"image": { "UID": 12 },
					"imageMetadata": { "UID": 14 },
					"icon": { "UID": 16 },
					"iconMetadata": { "UID": 17 }
				},
				{
					"$class": { "UID": 5 },
					"NS.base": { "UID": 0 },
					"NS.relative": { "UID": 6 }
				},
				{ "$classname": "NSURL", "$classes": ["NSURL", "NSObject"] },
				"https://example.com/short",
				{
					"$class": { "UID": 5 },
					"NS.base": { "UID": 8 },
					"NS.relative": "posts/hello-world?ref=imessage"
				},
				{
					"$class": { "UID": 5 },
					"NS.base": { "UID": 0 },
					"NS.relative": "https://blog.example.com/2026/"
				},
				"Hello World Article",
				"A detailed summary of the article.",
				"Example Blog",
				{
					"$class": { "UID": 13 },
					"MIMEType": "image/jpeg",
					"richLinkImageAttachmentSubstituteIndex": 1,
					"properties": { "accessibilityText": "Cover image" }
				},
				{ "$classname": "LPImageAttachmentSubstitute", "$classes": ["LPImageAttachmentSubstitute", "LPImage", "NSObject"] },
				{
					"URL": { "UID": 15 },
					"size": "{1200, 630}",
					"type": "image/jpeg"
				},
				"https://cdn.example.com/cover.jpg",
				{
					"$class": { "UID": 13 },
					"MIMEType": "image/png",
					"richLinkImageAttachmentSubstituteIndex": 0
				},
				{
					"URL": "https://blog.example.com/favicon.png",
					"accessibilityText": "Site icon"
				},
				{ "$classname": "LPLinkMetadata", "$classes": ["LPLinkMetadata", "NSObject"] },
				{ "$classname": "NSDictionary", "$classes": ["NSDictionary", "NSObject"] }
			]
		}
	]`

	var payload any
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("failed to unmarshal payload fixture: %v", err)
	}

	parsed := parseRichLinkPayload(Message{
		BalloonBundleID: urlBalloonBundleID,
		PayloadData:     jsonPayload(t, payload),
	})
	if parsed == nil || parsed.richLink == nil {
		t.Fatalf("expected non-nil parsedRichLink")
	}

	rl := parsed.richLink
	if rl.OriginalURL != "https://example.com/short" {
		t.Errorf("OriginalURL = %q, want %q", rl.OriginalURL, "https://example.com/short")
	}
	if rl.URL != "https://blog.example.com/2026/posts/hello-world?ref=imessage" {
		t.Errorf("URL = %q, want resolved relative URL", rl.URL)
	}
	if rl.Title != "Hello World Article" {
		t.Errorf("Title = %q", rl.Title)
	}
	if rl.Summary != "A detailed summary of the article." {
		t.Errorf("Summary = %q", rl.Summary)
	}
	if rl.ItemType != "article" {
		t.Errorf("ItemType = %q", rl.ItemType)
	}
	if parsed.imageSubIdx != 1 {
		t.Errorf("imageSubIdx = %d, want 1", parsed.imageSubIdx)
	}
	if parsed.iconSubIdx != 0 {
		t.Errorf("iconSubIdx = %d, want 0", parsed.iconSubIdx)
	}

	if rl.Image == nil {
		t.Fatalf("expected non-nil rl.Image")
	}
	if rl.Image.MimeType != "image/jpeg" {
		t.Errorf("Image.MimeType = %q, want image/jpeg", rl.Image.MimeType)
	}
	if rl.Image.Size == nil || rl.Image.Size.Width != 1200 || rl.Image.Size.Height != 630 {
		t.Errorf("Image.Size = %+v, want 1200x630", rl.Image.Size)
	}
	// Crucial invariant: never populate Source with URL-only struct without Data.
	if rl.Image.Source != nil {
		t.Errorf("Image.Source = %+v, want nil when no bytes are present", rl.Image.Source)
	}
}

func TestParseRichLinkPayload_StrippedKeysCFUIDAndSpecialization(t *testing.T) {
	// Archive with stripped "$" keys, CF$UID references, map-formatted CGSize, and specialization metadata.
	payloadJSON := `{
		"version": 100000,
		"archiver": "NSKeyedArchiver",
		"top": { "root": { "CF$UID": 1 } },
		"objects": [
			"null",
			{
				"class": { "CF$UID": 8 },
				"URL": { "CF$UID": 2 },
				"specialization": { "CF$UID": 4 }
			},
			{
				"class": { "CF$UID": 3 },
				"NS.base": { "CF$UID": 0 },
				"NS.relative": "https://music.apple.com/us/album/song/123"
			},
			{ "classname": "NSURL", "classes": ["NSURL", "NSObject"] },
			{
				"class": { "CF$UID": 7 },
				"name": "Bohemian Rhapsody",
				"artist": "Queen",
				"store": "Apple Music",
				"artwork": { "CF$UID": 5 },
				"artworkMetadata": { "CF$UID": 6 }
			},
			{
				"MIMEType": "image/jpeg",
				"richLinkImageAttachmentSubstituteIndex": 0
			},
			{
				"URL": "https://is1-ssl.mzstatic.com/image/thumb/cover.jpg",
				"size": { "width": 600, "height": 600 }
			},
			{ "classname": "LPiTunesMediaSongMetadata", "classes": ["LPiTunesMediaSongMetadata", "LPSpecializationMetadata", "NSObject"] },
			{ "classname": "LPLinkMetadata", "classes": ["LPLinkMetadata", "NSObject"] }
		]
	}`

	var payload any
	if err := json.Unmarshal([]byte(payloadJSON), &payload); err != nil {
		t.Fatalf("failed to unmarshal payload: %v", err)
	}

	parsed := parseRichLinkPayload(Message{
		BalloonBundleID: urlBalloonBundleID,
		PayloadData:     jsonPayload(t, payload),
	})
	if parsed == nil || parsed.richLink == nil {
		t.Fatalf("expected non-nil parsedRichLink")
	}

	rl := parsed.richLink
	if rl.URL != "https://music.apple.com/us/album/song/123" {
		t.Errorf("URL = %q", rl.URL)
	}
	if rl.OriginalURL != rl.URL {
		t.Errorf("OriginalURL = %q, want fallback to URL %q", rl.OriginalURL, rl.URL)
	}
	if rl.Title != "Bohemian Rhapsody" {
		t.Errorf("Title = %q, want Bohemian Rhapsody", rl.Title)
	}
	if rl.Summary != "Queen" {
		t.Errorf("Summary = %q, want Queen", rl.Summary)
	}
	if parsed.imageSubIdx != 0 {
		t.Errorf("imageSubIdx = %d, want 0", parsed.imageSubIdx)
	}
	if rl.Image == nil || rl.Image.Size == nil || rl.Image.Size.Width != 600 || rl.Image.Size.Height != 600 {
		t.Errorf("Image = %+v, want 600x600", rl.Image)
	}
	if rl.Image.Source != nil {
		t.Errorf("Image.Source must be nil without Data, got %+v", rl.Image.Source)
	}
}

func TestParseCGSizeFormats(t *testing.T) {
	tests := []struct {
		name  string
		input any
		wantW float64
		wantH float64
		isNil bool
	}{
		{name: "standard brace string", input: "{1200, 630}", wantW: 1200, wantH: 630},
		{name: "float brace string with spaces", input: " { 800.5 , 600.25 } ", wantW: 800.5, wantH: 600.25},
		{name: "lowercase map", input: map[string]any{"width": float64(640), "height": float64(480)}, wantW: 640, wantH: 480},
		{name: "capitalized map", input: map[string]any{"Width": 320, "Height": 240}, wantW: 320, wantH: 240},
		{name: "NSValue sizeval string", input: map[string]any{"NS.sizeval": "{500, 400}"}, wantW: 500, wantH: 400},
		{name: "NSValue sizeval map", input: map[string]any{"NS.sizeval": map[string]any{"width": 100, "height": 200}}, wantW: 100, wantH: 200},
		{name: "zero width", input: "{0, 630}", isNil: true},
		{name: "negative height", input: map[string]any{"width": 100, "height": -5}, isNil: true},
		{name: "malformed string", input: "1200x630", isNil: true},
		{name: "missing height", input: map[string]any{"width": 100}, isNil: true},
		{name: "nil input", input: nil, isNil: true},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := parseCGSize(jsonPayload(t, tc.input))
			if tc.isNil {
				if got != nil {
					t.Fatalf("expected nil, got %+v", got)
				}
				return
			}
			if got == nil || got.Width != tc.wantW || got.Height != tc.wantH {
				t.Fatalf("got %+v, want {%v, %v}", got, tc.wantW, tc.wantH)
			}
		})
	}
}

func TestParseRichLinkPayload_RejectsAppExtensionBalloons(t *testing.T) {
	urlLikePayload := map[string]any{
		"$top": map[string]any{"root": map[string]any{"UID": 1}},
		"$objects": []any{
			"$null",
			map[string]any{
				"URL":   "https://example.com/game",
				"title": "GamePigeon 8-Ball",
			},
		},
	}

	// Non-URL balloonBundleId must be rejected even if payloadData contains URL/title.
	if got := parseRichLinkPayload(Message{
		BalloonBundleID: "com.apple.messages.MSMessageExtensionBalloonPlugin:0000000000:com.gamerdelights.gamepigeon.ext",
		PayloadData:     jsonPayload(t, urlLikePayload),
	}); got != nil {
		t.Fatalf("expected app extension balloon to be skipped, got %+v", got)
	}

	if got := parseRichLinkPayload(Message{
		BalloonBundleID: "com.apple.DigitalTouchBalloonProvider",
		PayloadData:     jsonPayload(t, urlLikePayload),
	}); got != nil {
		t.Fatalf("expected Digital Touch balloon to be skipped, got %+v", got)
	}

	// Archived MSMessage class must also be rejected even if balloonBundleId is omitted.
	msMessagePayload := map[string]any{
		"$top": map[string]any{"root": map[string]any{"UID": 1}},
		"$objects": []any{
			"$null",
			map[string]any{
				"$class": map[string]any{"UID": 2},
				"URL":    "https://example.com/invite",
				"title":  "Play a game",
			},
			map[string]any{
				"$classname": "MSMessage",
				"$classes":   []any{"MSMessage", "NSObject"},
			},
		},
	}
	if got := parseRichLinkPayload(Message{
		PayloadData: jsonPayload(t, msMessagePayload),
	}); got != nil {
		t.Fatalf("expected MSMessage object to be skipped, got %+v", got)
	}
}

func TestParseRichLinkPayload_MalformedCyclicAndBoundsSafety(t *testing.T) {
	t.Run("direct self cycle", func(t *testing.T) {
		payload := map[string]any{
			"$top": map[string]any{"root": map[string]any{"UID": 1}},
			"$objects": []any{
				"$null",
				map[string]any{
					"richLinkMetadata": map[string]any{"UID": 1},
				},
			},
		}
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, payload)}); got != nil {
			t.Fatalf("expected nil for self-cyclic empty payload, got %+v", got)
		}
	})

	t.Run("mutual cycle with valid sibling field", func(t *testing.T) {
		payload := map[string]any{
			"$top": map[string]any{"root": map[string]any{"UID": 1}},
			"$objects": []any{
				"$null",
				map[string]any{
					"title": "Survives Cycle",
					"URL":   "https://example.com/cyclic",
					"image": map[string]any{"UID": 2},
				},
				map[string]any{
					"properties": map[string]any{"UID": 1},
				},
			},
		}
		got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, payload)})
		if got == nil || got.richLink == nil || got.richLink.Title != "Survives Cycle" {
			t.Fatalf("expected cycle to break safely without crashing, got %+v", got)
		}
	})

	t.Run("negative and out-of-bounds UIDs", func(t *testing.T) {
		payload := map[string]any{
			"$top": map[string]any{"root": map[string]any{"UID": 999}},
			"$objects": []any{
				"$null",
				map[string]any{"title": "Unreachable"},
			},
		}
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, payload)}); got != nil {
			t.Fatalf("expected nil for OOB root UID, got %+v", got)
		}

		payloadNeg := map[string]any{
			"$top": map[string]any{"root": map[string]any{"UID": 1}},
			"$objects": []any{
				"$null",
				map[string]any{
					"title":   map[string]any{"UID": -5},
					"summary": map[string]any{"UID": 42},
					"URL":     map[string]any{"UID": 1.5},
				},
			},
		}
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, payloadNeg)}); got != nil {
			t.Fatalf("expected nil for invalid UID fields, got %+v", got)
		}
	})

	t.Run("deep nesting exceeds maxArchiveDepth", func(t *testing.T) {
		const chainLen = maxArchiveDepth + 20
		objects := make([]any, chainLen+2)
		objects[0] = "$null"
		for i := 1; i <= chainLen; i++ {
			objects[i] = map[string]any{
				"nested": map[string]any{"UID": i + 1},
			}
		}
		objects[chainLen+1] = "too deep"
		payload := map[string]any{
			"$top":     map[string]any{"root": map[string]any{"UID": 1}},
			"$objects": objects,
		}
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, payload)}); got != nil {
			t.Fatalf("expected nil for deep chain without metadata, got %+v", got)
		}
	})

	t.Run("shared DAG UIDs resolve properly and diamond bomb is bounded", func(t *testing.T) {
		// Valid DAG where the same string UID is referenced multiple times.
		dagPayload := map[string]any{
			"$top": map[string]any{"root": map[string]any{"UID": 1}},
			"$objects": []any{
				"$null",
				map[string]any{
					"URL":         map[string]any{"UID": 2},
					"originalURL": map[string]any{"UID": 2},
					"title":       "Shared URL",
				},
				"https://example.com/shared",
			},
		}
		got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, dagPayload)})
		if got == nil || got.richLink == nil || got.richLink.URL != "https://example.com/shared" || got.richLink.OriginalURL != "https://example.com/shared" {
			t.Fatalf("expected shared DAG UID to resolve for both fields, got %+v", got)
		}

		// Exponential diamond DAG (2^30 paths if unbounded) must terminate quickly due to op budget.
		bombObjs := make([]any, 33)
		bombObjs[0] = "$null"
		for i := 1; i <= 30; i++ {
			bombObjs[i] = map[string]any{
				"a": map[string]any{"UID": i + 1},
				"b": map[string]any{"UID": i + 1},
			}
		}
		bombObjs[31] = "leaf"
		bombPayload := map[string]any{
			"$top":     map[string]any{"root": map[string]any{"UID": 1}},
			"$objects": bombObjs,
		}
		_ = parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, bombPayload)})
	})

	t.Run("malformed top-level shapes", func(t *testing.T) {
		for _, bad := range []any{
			nil,
			"",
			123,
			[]any{},
			[]any{"not-a-map"},
			map[string]any{"$objects": "not-a-slice", "$top": map[string]any{"root": map[string]any{"UID": 1}}},
			map[string]any{"$objects": []any{"$null"}, "$top": "not-a-map"},
		} {
			if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: jsonPayload(t, bad)}); got != nil {
				t.Fatalf("expected nil for malformed payload %#v, got %+v", bad, got)
			}
		}
	})
}

func TestConvertBBMessage_RichLinkPluginPayloadAttachments(t *testing.T) {
	iconBytes := makeTestPNG(t, 32, 32)
	heroBytes := makeTestPNG(t, 640, 360)
	regularBytes := []byte("regular visible file")

	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "att-icon", TransferName: "icon.pluginPayloadAttachment"}, iconBytes)
	f.addAttachment(Attachment{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment"}, heroBytes)
	f.addAttachment(Attachment{GUID: "att-hero-sized", TransferName: "hero.pluginPayloadAttachment", Width: 800, Height: 450}, heroBytes)
	f.addAttachment(Attachment{GUID: "att-plist", TransferName: "meta.pluginPayloadAttachment", MimeType: "application/octet-stream"}, []byte("bplist00not-an-image"))
	f.addAttachment(Attachment{GUID: "att-visible", TransferName: "notes.txt", MimeType: "text/plain"}, regularBytes)
	f.on("GET /api/v1/attachment/att-fail", fail(http.StatusInternalServerError, "failed"))

	// Isolate os.TempDir() so we can assert zero leaked bb-attachment-* temp files.
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)

	bb, _ := f.connector()

	t.Run("explicit substitute indices map icon and hero, delete temp files, exclude from Attachments", func(t *testing.T) {
		payload := []any{
			map[string]any{
				"$top": map[string]any{"root": map[string]any{"UID": 1}},
				"$objects": []any{
					"$null",
					map[string]any{
						"NS.keys":    []any{map[string]any{"UID": 2}},
						"NS.objects": []any{map[string]any{"UID": 3}},
					},
					"richLinkMetadata",
					map[string]any{
						"URL":         "https://example.com/post",
						"originalURL": "https://example.com/post",
						"title":       "Example Post",
						"summary":     "Post summary",
						"icon": map[string]any{
							"richLinkImageAttachmentSubstituteIndex": 0,
						},
						"image": map[string]any{
							"richLinkImageAttachmentSubstituteIndex": 1,
						},
					},
				},
			},
		}

		bbMsg := Message{
			GUID:            "rich-msg-1",
			DateCreated:     1700000000000,
			Text:            "https://example.com/post",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData:     jsonPayload(t, payload),
			Chats:           []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-icon", TransferName: "icon.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(iconBytes))},
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes)), Width: 640, Height: 360},
			},
		}

		msg := convert[*imessage.Text](t, bb, bbMsg)
		if len(msg.Attachments) != 0 {
			t.Fatalf("expected consumed preview attachments to be excluded, got %d attachments", len(msg.Attachments))
		}
		if msg.RichLink == nil {
			t.Fatalf("expected RichLink to be populated")
		}
		if msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil || !bytes.Equal(msg.RichLink.Image.Source.Data, heroBytes) {
			t.Fatalf("expected RichLink.Image.Source.Data to match heroBytes")
		}
		if msg.RichLink.Image.MimeType != "image/png" {
			t.Errorf("expected sniffed Image.MimeType=image/png, got %q", msg.RichLink.Image.MimeType)
		}
		if msg.RichLink.Image.Size == nil || msg.RichLink.Image.Size.Width != 640 || msg.RichLink.Image.Size.Height != 360 {
			t.Errorf("expected Image.Size=640x360 from attachment metadata, got %+v", msg.RichLink.Image.Size)
		}

		// Verify all temp files created during download were immediately deleted.
		entries, err := os.ReadDir(tmpDir)
		if err != nil {
			t.Fatalf("failed to read tmpDir: %v", err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "bb-attachment-") {
				t.Fatalf("leaked temp attachment file on disk: %s", e.Name())
			}
		}
	})

	t.Run("image size comes from the attachment info when the listing has none", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-sized",
			DateCreated:     1700000000000,
			Text:            "https://example.com/sized",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData:     jsonPayload(t, map[string]any{"URL": "https://example.com/sized", "title": "Sized"}),
			Chats:           []Chat{{GUID: "iMessage;-;+15551234567"}},
			// As POST /api/v1/message/query lists it: no width or height.
			Attachments: []Attachment{{GUID: "att-hero-sized", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))}},
		}
		msg := convert[*imessage.Text](t, bb, bbMsg)
		if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Size == nil ||
			msg.RichLink.Image.Size.Width != 800 || msg.RichLink.Image.Size.Height != 450 {
			t.Fatalf("expected Image.Size=800x450 from attachment info, got %+v", msg.RichLink)
		}
	})

	t.Run("hidden preview image without substitute index plus non-image plugin attachment and visible attachment", func(t *testing.T) {
		payload := map[string]any{
			"URL":   "https://example.com/mixed",
			"title": "Mixed Attachments",
		}
		bbMsg := Message{
			GUID:            "rich-msg-2",
			DateCreated:     1700000000000,
			Text:            "https://example.com/mixed",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData:     jsonPayload(t, payload),
			Chats:           []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-plist", TransferName: "meta.pluginPayloadAttachment", HideAttachment: true, TotalBytes: 1},
				{GUID: "att-hero", TransferName: "preview.bin", HideAttachment: true},
				{GUID: "att-visible", TransferName: "notes.txt", MimeType: "text/plain", HideAttachment: false},
			},
		}

		msg := convert[*imessage.Text](t, bb, bbMsg)
		if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil {
			t.Fatalf("expected hidden image attachment to populate RichLink.Image")
		}
		if !bytes.Equal(msg.RichLink.Image.Source.Data, heroBytes) {
			t.Fatalf("expected RichLink.Image bytes to match heroBytes")
		}
		if len(msg.Attachments) != 1 || msg.Attachments[0].Name() != "notes.txt" {
			t.Fatalf("expected only att-visible to remain in message.Attachments, got %+v", msg.Attachments)
		}
		if _, err := os.Stat(localPath(t, msg.Attachments[0])); err != nil {
			t.Fatalf("expected regular visible attachment temp file to remain intact: %v", err)
		}
		// Clean up the surviving visible attachment temp file and confirm no others exist.
		imessage.RemoveTempFiles(msg)

		entries, err := os.ReadDir(tmpDir)
		if err != nil {
			t.Fatalf("failed to read tmpDir: %v", err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "bb-attachment-") {
				t.Fatalf("leaked temp attachment file on disk: %s", filepath.Join(tmpDir, e.Name()))
			}
		}
	})

	t.Run("failed preview attachment download is excluded and leaves Source nil", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-3",
			DateCreated:     1700000000000,
			Text:            "https://example.com/failed",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData: jsonPayload(t, map[string]any{
				"URL":   "https://example.com/failed",
				"title": "Failed Preview",
				"image": map[string]any{
					"richLinkImageAttachmentSubstituteIndex": 0,
					"originalURL":                            "https://example.com/img.jpg",
				},
			}),
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-fail", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: 1},
			},
		}

		msg := convert[*imessage.Text](t, bb, bbMsg)
		if len(msg.Attachments) != 0 {
			t.Fatalf("expected failed pluginPayloadAttachment to be excluded, got %+v", msg.Attachments)
		}
		if msg.RichLink == nil || msg.RichLink.Title != "Failed Preview" {
			t.Fatalf("expected RichLink metadata to be preserved, got %+v", msg.RichLink)
		}
		if msg.RichLink.Image != nil && msg.RichLink.Image.Source != nil {
			t.Fatalf("expected RichLink.Image.Source to stay nil on failed download, got %+v", msg.RichLink.Image.Source)
		}
	})

	t.Run("downloadAttachments false still excludes preview attachments without leaking files", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-4",
			DateCreated:     1700000000000,
			Text:            "https://example.com/nodl",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData: jsonPayload(t, map[string]any{
				"URL":   "https://example.com/nodl",
				"title": "No Download",
			}),
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))},
			},
		}

		msg := bb.convertContent(bbMsg, false)
		if len(msg.Attachments) != 0 {
			t.Fatalf("expected preview attachment to be excluded even when downloadAttachments=false, got %+v", msg.Attachments)
		}
		if msg.RichLink == nil || msg.RichLink.Title != "No Download" {
			t.Fatalf("expected RichLink metadata, got %+v", msg.RichLink)
		}
	})

	t.Run("app extension balloon keeps its attachments untouched", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "app-msg-1",
			DateCreated:     1700000000000,
			Text:            "Game invite",
			BalloonBundleID: "com.apple.messages.MSMessageExtensionBalloonPlugin:0000000000:com.example.app",
			PayloadData: jsonPayload(t, map[string]any{
				"URL":   "https://example.com/game",
				"title": "Should Ignore",
			}),
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))},
			},
		}

		msg := convert[*imessage.Text](t, bb, bbMsg)
		defer imessage.RemoveTempFiles(msg)
		if msg.RichLink != nil {
			t.Fatalf("expected RichLink to be nil for app extension balloon, got %+v", msg.RichLink)
		}
		if len(msg.Attachments) != 1 || msg.Attachments[0].Name() != "hero.pluginPayloadAttachment" {
			t.Fatalf("expected app extension attachment to stay untouched, got %+v", msg.Attachments)
		}
	})

	t.Run("substitute indices pointing at real visible attachments do not consume or delete them", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-real-photo",
			DateCreated:     1700000000000,
			Text:            "https://example.com/photo",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData: jsonPayload(t, map[string]any{
				"URL":   "https://example.com/photo",
				"title": "Do Not Drop Real Attachments",
				"image": map[string]any{
					"richLinkImageAttachmentSubstituteIndex": 0,
				},
				"icon": map[string]any{
					"richLinkImageAttachmentSubstituteIndex": 0,
				},
				"images": []any{
					map[string]any{
						"richLinkImageAttachmentSubstituteIndex": 0,
					},
				},
			}),
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-visible", TransferName: "notes.txt", MimeType: "text/plain", HideAttachment: false},
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))},
			},
		}

		msg := convert[*imessage.Text](t, bb, bbMsg)
		defer imessage.RemoveTempFiles(msg)

		if len(msg.Attachments) != 1 || msg.Attachments[0].Name() != "notes.txt" {
			t.Fatalf("expected real visible attachment att-visible to be preserved, got %+v", msg.Attachments)
		}
		if _, err := os.Stat(localPath(t, msg.Attachments[0])); err != nil {
			t.Fatalf("expected real visible attachment temp file to remain intact: %v", err)
		}
		if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil || !bytes.Equal(msg.RichLink.Image.Source.Data, heroBytes) {
			t.Fatalf("expected Pass 2 to still populate RichLink.Image from the actual preview attachment")
		}
	})

	t.Run("oversized preview attachment is skipped without downloading it", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-oversized",
			DateCreated:     1700000000000,
			Text:            "https://example.com/huge",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData: jsonPayload(t, map[string]any{
				"URL":   "https://example.com/huge",
				"title": "Huge Preview",
				"image": map[string]any{
					"richLinkImageAttachmentSubstituteIndex": 0,
				},
			}),
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: maxInlineDataBytes + 1},
			},
		}

		before := f.count("", "/api/v1/attachment/att-hero")
		msg := convert[*imessage.Text](t, bb, bbMsg)
		if len(msg.Attachments) != 0 {
			t.Fatalf("expected oversized preview attachment to be excluded, got %+v", msg.Attachments)
		}
		if msg.RichLink == nil || msg.RichLink.Title != "Huge Preview" {
			t.Fatalf("expected RichLink metadata to be preserved, got %+v", msg.RichLink)
		}
		if n := f.count("", "/api/v1/attachment/att-hero") - before; n != 0 {
			t.Fatalf("expected no requests for an oversized preview, got %d", n)
		}
		if msg.RichLink.Image != nil && msg.RichLink.Image.Source != nil {
			t.Fatalf("expected oversized preview not to populate Image.Source, got %+v", msg.RichLink.Image.Source)
		}

		entries, err := os.ReadDir(tmpDir)
		if err != nil {
			t.Fatalf("failed to read tmpDir: %v", err)
		}
		for _, e := range entries {
			if strings.HasPrefix(e.Name(), "bb-attachment-") {
				t.Fatalf("leaked temp attachment file on disk: %s", e.Name())
			}
		}
	})
}

// Only the preview files needed for the link image are requested, and none of
// them is bridged as an attachment.
func TestRichLinkPreviewRequests(t *testing.T) {
	// Not parallel: it sets TMPDIR.
	hero, other := makeTestPNG(t, 64, 32), makeTestPNG(t, 32, 64)
	huge := append(bytes.Clone(hero), make([]byte, maxInlineDataBytes)...)
	preview := func(guid string) Attachment {
		return Attachment{GUID: guid, TransferName: guid + ".pluginPayloadAttachment", HideAttachment: true, TotalBytes: 100}
	}
	sized := func(att Attachment, totalBytes int64) Attachment {
		att.TotalBytes = totalBytes
		return att
	}
	withAlternate := func(att, alternate Attachment) Attachment {
		att.alternate = &alternate
		return att
	}
	sub := func(idx int) map[string]any {
		return map[string]any{"richLinkImageAttachmentSubstituteIndex": idx}
	}
	get := func(guid string) []string {
		return []string{"/api/v1/attachment/" + guid, "/api/v1/attachment/" + guid + "/download"}
	}
	infoOnly := func(guid string) []string { return get(guid)[:1] }
	visible := Attachment{GUID: "visible", TransferName: "notes.txt", TotalBytes: 5}
	unmarked := Attachment{GUID: "unmarked", TotalBytes: 100}
	unsized := preview("hugeinfo")
	unsized.TotalBytes, unsized.totalBytesMissing = 0, true
	inline := map[string]any{"richLinkImageAttachmentSubstituteIndex": 0, "data": map[string]any{"type": "Buffer", "data": []any{1, 2, 3}}}

	for _, tc := range []struct {
		name        string
		payload     map[string]any
		attachments []Attachment
		noDownload  bool
		requests    [][]string
		image       []byte
		remaining   []string
	}{
		{
			name:        "site icon is never requested",
			payload:     map[string]any{"icon": sub(0), "image": sub(1)},
			attachments: []Attachment{preview("icon"), preview("hero")},
			requests:    [][]string{get("hero")},
			image:       hero,
		},
		{
			name:        "site icon is not a fallback image",
			payload:     map[string]any{"icon": sub(0), "image": sub(1)},
			attachments: []Attachment{preview("icon"), preview("fail")},
			requests:    [][]string{infoOnly("fail")},
		},
		{
			name:        "icon that is also the image is used",
			payload:     map[string]any{"icon": sub(0), "image": sub(0)},
			attachments: []Attachment{preview("hero")},
			requests:    [][]string{get("hero")},
			image:       hero,
		},
		{
			name:        "extra images are not requested once the primary succeeds",
			payload:     map[string]any{"image": sub(2), "images": []any{sub(0)}},
			attachments: []Attachment{preview("other"), visible, preview("hero"), preview("extra")},
			requests:    [][]string{get("visible"), get("hero")},
			image:       hero,
			remaining:   []string{"notes.txt"},
		},
		{
			name:        "primary info fails",
			payload:     map[string]any{"image": sub(0), "images": []any{sub(2)}},
			attachments: []Attachment{preview("fail"), preview("hero"), preview("other")},
			requests:    [][]string{infoOnly("fail"), get("other")},
			image:       other,
		},
		{
			name:        "primary download fails",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{preview("faildl"), preview("hero")},
			requests:    [][]string{get("faildl"), get("hero")},
			image:       hero,
		},
		{
			name:        "primary is not an image",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{preview("plist"), preview("hero")},
			requests:    [][]string{get("plist"), get("hero")},
			image:       hero,
		},
		{
			name:        "primary is oversized",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{sized(preview("other"), maxInlineDataBytes+1), preview("hero")},
			requests:    [][]string{get("hero")},
			image:       hero,
		},
		{
			name:        "primary is larger than listed",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{preview("huge"), preview("hero")},
			requests:    [][]string{get("huge"), get("hero")},
			image:       hero,
		},
		{
			name:        "only the attachment info says the primary is oversized",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{unsized, preview("hero")},
			requests:    [][]string{infoOnly("hugeinfo"), get("hero")},
			image:       hero,
		},
		{
			name:        "other copy of the primary",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{withAlternate(preview("faildl"), preview("other")), preview("hero")},
			requests:    [][]string{get("faildl"), get("other")},
			image:       other,
		},
		{
			name:        "primary overwrites inline data",
			payload:     map[string]any{"image": inline},
			attachments: []Attachment{preview("hero"), preview("other")},
			requests:    [][]string{get("hero")},
			image:       hero,
		},
		{
			name:        "inline data is kept if the primary fails",
			payload:     map[string]any{"image": inline},
			attachments: []Attachment{preview("fail"), preview("other")},
			requests:    [][]string{infoOnly("fail")},
			image:       []byte{1, 2, 3},
		},
		{
			name:        "empty payload is not requested",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{sized(preview("other"), 0), preview("hero")},
			requests:    [][]string{get("hero")},
			image:       hero,
		},
		{
			name:        "only the attachment info names it a preview",
			payload:     map[string]any{"image": sub(0)},
			attachments: []Attachment{unmarked, visible},
			requests:    [][]string{get("unmarked"), get("visible")},
			image:       hero,
			remaining:   []string{"notes.txt"},
		},
		{
			name:        "edit without downloads",
			payload:     map[string]any{"icon": sub(0), "image": sub(1)},
			attachments: []Attachment{preview("icon"), preview("hero"), visible, sized(preview("other"), 0), preview("extra"), visible},
			noDownload:  true,
			remaining:   []string{"notes.txt", "notes.txt"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tmpDir := t.TempDir()
			t.Setenv("TMPDIR", tmpDir)
			f := newFakeBB(t)
			for guid, data := range map[string][]byte{
				"icon": other, "hero": hero, "other": other, "extra": other, "unmarked": hero,
			} {
				f.addAttachment(Attachment{GUID: guid, TransferName: guid + ".pluginPayloadAttachment"}, data)
			}
			f.addAttachment(Attachment{GUID: "plist", TransferName: "plist.pluginPayloadAttachment", MimeType: "application/octet-stream"}, []byte("bplist00"))
			f.addAttachment(Attachment{GUID: "faildl", TransferName: "faildl.pluginPayloadAttachment"}, hero)
			f.addAttachment(visible, []byte("notes"))
			// The info understates this one's size, so only the download shows it.
			f.addAttachment(Attachment{GUID: "huge", TransferName: "huge.pluginPayloadAttachment", TotalBytes: 100}, huge)
			f.addAttachment(Attachment{GUID: "hugeinfo", TransferName: "hugeinfo.pluginPayloadAttachment", TotalBytes: maxInlineDataBytes + 1}, hero)
			f.on("GET /api/v1/attachment/fail", fail(http.StatusInternalServerError, "failed"))
			f.on("GET /api/v1/attachment/faildl/download", fail(http.StatusInternalServerError, "failed"))
			bb, _ := f.connector()

			tc.payload["URL"] = "https://example.com"
			content := bb.convertContent(Message{
				BalloonBundleID: urlBalloonBundleID,
				PayloadData:     jsonPayload(t, tc.payload),
				Attachments:     tc.attachments,
			}, !tc.noDownload)

			var got []string
			for _, req := range f.log(http.MethodGet, "/api/v1/attachment/") {
				got = append(got, req.Path)
			}
			if want := slices.Concat(tc.requests...); !slices.Equal(got, want) {
				t.Errorf("requested %q, want %q", got, want)
			}
			if content.RichLink == nil {
				t.Fatal("no rich link")
			}
			var image []byte
			if hasAssetData(content.RichLink.Image) {
				image = content.RichLink.Image.Source.Data
			}
			if !bytes.Equal(image, tc.image) {
				t.Errorf("got a %d byte image, want %d bytes", len(image), len(tc.image))
			}
			var remaining []string
			for _, att := range content.Attachments {
				remaining = append(remaining, att.Name())
				if file, ok := att.(*imessage.LocalFile); ok {
					file.Remove()
				}
			}
			if !slices.Equal(remaining, tc.remaining) {
				t.Errorf("attachments %q, want %q", remaining, tc.remaining)
			}
			if left, err := os.ReadDir(tmpDir); err != nil || len(left) != 0 {
				t.Errorf("left temp files %v, %v", left, err)
			}
		})
	}
}

// previewLink is a rich link whose image is its only attachment.
func previewLink(t *testing.T, att Attachment) Message {
	att.TransferName, att.HideAttachment, att.TotalBytes = att.GUID+".pluginPayloadAttachment", true, 100
	return Message{
		BalloonBundleID: urlBalloonBundleID,
		PayloadData:     jsonPayload(t, map[string]any{"URL": "https://example.com"}),
		Attachments:     []Attachment{att},
	}
}

// A preview in an old message doesn't make BlueBubbles wait for iCloud.
func TestRichLinkPreviewOnlyIfOnMac(t *testing.T) {
	t.Parallel()
	for _, onlyIfOnMac := range []bool{false, true} {
		f := newFakeBB(t)
		f.addAttachment(Attachment{GUID: "hero"}, makeTestPNG(t, 64, 32))
		bb, _ := f.connector()
		bb.convertContent(previewLink(t, Attachment{GUID: "hero", onlyIfOnMac: onlyIfOnMac}), true)
		reqs := f.log(http.MethodGet, "/api/v1/attachment/hero/download")
		if len(reqs) != 1 || (reqs[0].Query.Get("force") == "false") != onlyIfOnMac {
			t.Errorf("onlyIfOnMac=%v: unexpected downloads %+v", onlyIfOnMac, reqs)
		}
	}
}

// The image size is that of the copy that was used.
func TestRichLinkPreviewAlternateSize(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "copy", Width: 800, Height: 450}, makeTestPNG(t, 64, 32))
	bb, _ := f.connector()
	content := bb.convertContent(previewLink(t, Attachment{GUID: "missing", alternate: &Attachment{GUID: "copy"}}), true)
	if content.RichLink == nil || content.RichLink.Image == nil || content.RichLink.Image.Size == nil ||
		*content.RichLink.Image.Size != (imessage.RichLinkAssetSize{Width: 800, Height: 450}) {
		t.Fatalf("expected the other copy's size, got %+v", content.RichLink)
	}
}

// Hitting the preview size cap is a warning; a failed download is an error.
func TestRichLinkPreviewLogLevels(t *testing.T) {
	t.Parallel()
	f := newFakeBB(t)
	f.addAttachment(Attachment{GUID: "hugeinfo", TotalBytes: maxInlineDataBytes + 1}, []byte("x"))
	f.addAttachment(Attachment{GUID: "huge", TotalBytes: 100}, make([]byte, maxInlineDataBytes+1))
	f.addAttachment(Attachment{GUID: "faildl", TransferState: transferStateFinished}, nil)
	f.on("GET /api/v1/attachment/faildl/download", fail(http.StatusInternalServerError, "failed"))
	for guid, wantError := range map[string]bool{"hugeinfo": false, "huge": false, "faildl": true} {
		bb, _ := f.connector()
		var logs bytes.Buffer
		bb.log = zerolog.New(&logs)
		bb.convertContent(previewLink(t, Attachment{GUID: guid}), true)
		if got := strings.Contains(logs.String(), `"level":"error"`); got != wantError {
			t.Errorf("%s: logged an error = %v, want %v:\n%s", guid, got, wantError, logs.String())
		}
		if !wantError && strings.Count(logs.String(), `"level":"warn"`) != 1 {
			t.Errorf("%s: expected one warning:\n%s", guid, logs.String())
		}
	}
}

func TestReadCapped(t *testing.T) {
	const content = "0123456789"
	got, err := readCapped(strings.NewReader(content), int64(len(content)))
	if err != nil || string(got) != content {
		t.Fatalf("readCapped = %q, %v, want %q", got, err, content)
	}
	if _, err := readCapped(strings.NewReader(content), int64(len(content)-1)); !errors.Is(err, errPreviewAttachmentTooLarge) {
		t.Fatalf("expected errPreviewAttachmentTooLarge, got %v", err)
	}
}

func TestParseRichLinkPayload_AlreadyUnarchivedJSONClassesSlice(t *testing.T) {
	// JSON-unmarshaled already-unarchived payloads represent $classes/classes as []any.
	var msMsgPayload any
	if err := json.Unmarshal([]byte(`{
		"$classes": ["MSMessageTemplateLayout", "MSMessageLayout", "NSObject"],
		"URL": "https://example.com/app",
		"title": "App Card"
	}`), &msMsgPayload); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	if got := parseRichLinkPayload(Message{PayloadData: jsonPayload(t, msMsgPayload)}); got != nil {
		t.Fatalf("expected already-unarchived MSMessage $classes ([]any) to be rejected, got %+v", got)
	}

	var lpPayload any
	if err := json.Unmarshal([]byte(`{
		"classes": ["LPLinkMetadata", "NSObject"],
		"title": "Title Only RichLink"
	}`), &lpPayload); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	got := parseRichLinkPayload(Message{PayloadData: jsonPayload(t, lpPayload)})
	if got == nil || got.richLink == nil || got.richLink.Title != "Title Only RichLink" {
		t.Fatalf("expected already-unarchived LPLinkMetadata classes ([]any) to be recognized, got %+v", got)
	}
}
