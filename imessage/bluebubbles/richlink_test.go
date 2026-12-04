package bluebubbles

import (
	"bytes"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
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

func TestSendMessageDDScanAndCapabilities(t *testing.T) {
	var mu sync.Mutex
	var rawBodies []map[string]any

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/v1/message/text" {
			http.NotFound(w, r)
			return
		}
		var body map[string]any
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
			t.Errorf("failed to decode request JSON: %v", err)
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		mu.Lock()
		rawBodies = append(rawBodies, body)
		mu.Unlock()

		_ = json.NewEncoder(w).Encode(SendTextResponse{
			Status: 200,
			Data: Message{
				GUID:        "msg-guid",
				DateCreated: 1700000000000,
				Chats:       []Chat{{GUID: "iMessage;-;+15551234567"}},
			},
		})
	}))
	defer srv.Close()

	bb, _ := newTestConnector(t, srv.URL)

	// Capabilities().RichLinks must stay false regardless of Private API state.
	bb.usingPrivateAPI.Store(false)
	if bb.Capabilities().RichLinks {
		t.Fatalf("expected Capabilities().RichLinks to be false when Private API is disabled")
	}
	bb.usingPrivateAPI.Store(true)
	if bb.Capabilities().RichLinks {
		t.Fatalf("expected Capabilities().RichLinks to be false when Private API is enabled")
	}

	// 1. Private API enabled + URL => ddScan: true
	if _, err := bb.SendMessage("iMessage;-;+15551234567", "Check https://example.com/news", "", 0, nil, nil); err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}
	// 2. Private API enabled + no URL => ddScan omitted
	if _, err := bb.SendMessage("iMessage;-;+15551234567", "Just a normal message", "", 0, nil, nil); err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}
	// 3. Private API disabled + URL => ddScan omitted (apple-script method)
	bb.usingPrivateAPI.Store(false)
	if _, err := bb.SendMessage("iMessage;-;+15551234567", "Check https://example.com/news", "", 0, nil, nil); err != nil {
		t.Fatalf("SendMessage failed: %v", err)
	}

	mu.Lock()
	defer mu.Unlock()
	if len(rawBodies) != 3 {
		t.Fatalf("expected 3 requests, got %d", len(rawBodies))
	}

	if got, ok := rawBodies[0]["ddScan"].(bool); !ok || !got {
		t.Fatalf("req 0: expected ddScan=true, got %#v", rawBodies[0]["ddScan"])
	}
	if rawBodies[0]["method"] != "private-api" {
		t.Fatalf("req 0: expected method=private-api, got %#v", rawBodies[0]["method"])
	}

	if _, exists := rawBodies[1]["ddScan"]; exists {
		t.Fatalf("req 1: expected ddScan to be omitted for non-URL message, got %#v", rawBodies[1]["ddScan"])
	}

	if _, exists := rawBodies[2]["ddScan"]; exists {
		t.Fatalf("req 2: expected ddScan to be omitted when Private API is disabled, got %#v", rawBodies[2]["ddScan"])
	}
	if rawBodies[2]["method"] != "apple-script" {
		t.Fatalf("req 2: expected method=apple-script, got %#v", rawBodies[2]["method"])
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
		PayloadData:     payload,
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
	if rl.SiteName != "Example Blog" {
		t.Errorf("SiteName = %q", rl.SiteName)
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
	if rl.Image.AccessibilityText != "Cover image" {
		t.Errorf("Image.AccessibilityText = %q", rl.Image.AccessibilityText)
	}
	if rl.Image.OriginalURL != "https://cdn.example.com/cover.jpg" {
		t.Errorf("Image.OriginalURL = %q", rl.Image.OriginalURL)
	}
	if rl.Image.Size == nil || rl.Image.Size.Width != 1200 || rl.Image.Size.Height != 630 {
		t.Errorf("Image.Size = %+v, want 1200x630", rl.Image.Size)
	}
	// Crucial invariant: never populate Source with URL-only struct without Data.
	if rl.Image.Source != nil {
		t.Errorf("Image.Source = %+v, want nil when no bytes are present", rl.Image.Source)
	}
	if rl.Icon == nil {
		t.Fatalf("expected non-nil rl.Icon")
	}
	if rl.Icon.Source != nil {
		t.Errorf("Icon.Source = %+v, want nil when no bytes are present", rl.Icon.Source)
	}
	if rl.Icon.OriginalURL != "https://blog.example.com/favicon.png" {
		t.Errorf("Icon.OriginalURL = %q", rl.Icon.OriginalURL)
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
		PayloadData:     payload,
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
	if rl.Creator != "Queen" {
		t.Errorf("Creator = %q, want Queen", rl.Creator)
	}
	if rl.SiteName != "Apple Music" {
		t.Errorf("SiteName = %q, want Apple Music", rl.SiteName)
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
			got := parseCGSize(tc.input)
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
		PayloadData:     urlLikePayload,
	}); got != nil {
		t.Fatalf("expected app extension balloon to be skipped, got %+v", got)
	}

	if got := parseRichLinkPayload(Message{
		BalloonBundleID: "com.apple.DigitalTouchBalloonProvider",
		PayloadData:     urlLikePayload,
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
		PayloadData: msMessagePayload,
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
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: payload}); got != nil {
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
		got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: payload})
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
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: payload}); got != nil {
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
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: payloadNeg}); got != nil {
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
		if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: payload}); got != nil {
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
		got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: dagPayload})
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
		_ = parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: bombPayload})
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
			if got := parseRichLinkPayload(Message{BalloonBundleID: urlBalloonBundleID, PayloadData: bad}); got != nil {
				t.Fatalf("expected nil for malformed payload %#v, got %+v", bad, got)
			}
		}
	})
}

func TestConvertBBMessage_RichLinkPluginPayloadAttachments(t *testing.T) {
	iconBytes := makeTestPNG(t, 32, 32)
	heroBytes := makeTestPNG(t, 640, 360)
	regularBytes := []byte("regular visible file")

	var mu sync.Mutex
	downloadedPaths := make(map[string]string)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/attachment/att-icon":
			_ = json.NewEncoder(w).Encode(AttachmentResponse{
				Status: 200,
				Data:   Attachment{GUID: "att-icon", TransferName: "icon.pluginPayloadAttachment", MimeType: ""},
			})
		case "/api/v1/attachment/att-icon/download":
			_, _ = w.Write(iconBytes)
		case "/api/v1/attachment/att-hero":
			_ = json.NewEncoder(w).Encode(AttachmentResponse{
				Status: 200,
				Data:   Attachment{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", MimeType: ""},
			})
		case "/api/v1/attachment/att-hero/download":
			_, _ = w.Write(heroBytes)
		case "/api/v1/attachment/att-plist":
			_ = json.NewEncoder(w).Encode(AttachmentResponse{
				Status: 200,
				Data:   Attachment{GUID: "att-plist", TransferName: "meta.pluginPayloadAttachment", MimeType: "application/octet-stream"},
			})
		case "/api/v1/attachment/att-plist/download":
			_, _ = w.Write([]byte("bplist00not-an-image"))
		case "/api/v1/attachment/att-visible":
			_ = json.NewEncoder(w).Encode(AttachmentResponse{
				Status: 200,
				Data:   Attachment{GUID: "att-visible", TransferName: "notes.txt", MimeType: "text/plain"},
			})
		case "/api/v1/attachment/att-visible/download":
			_, _ = w.Write(regularBytes)
		case "/api/v1/attachment/att-fail":
			w.WriteHeader(http.StatusInternalServerError)
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()

	// Isolate os.TempDir() so we can assert zero leaked bb-attachment-* temp files.
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)

	bb, _ := newTestConnector(t, srv.URL)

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
			HasPayloadData:  true,
			PayloadData:     payload,
			Chats:           []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-icon", TransferName: "icon.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(iconBytes))},
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes)), Width: 640, Height: 360},
			},
		}

		msg, err := bb.convertBBMessageToiMessage(bbMsg)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessage failed: %v", err)
		}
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
		if msg.RichLink.Icon == nil || msg.RichLink.Icon.Source == nil || !bytes.Equal(msg.RichLink.Icon.Source.Data, iconBytes) {
			t.Fatalf("expected RichLink.Icon.Source.Data to match iconBytes")
		}
		if msg.RichLink.Icon.MimeType != "image/png" {
			t.Errorf("expected sniffed Icon.MimeType=image/png, got %q", msg.RichLink.Icon.MimeType)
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
			PayloadData:     payload,
			Chats:           []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-plist", TransferName: "meta.pluginPayloadAttachment", HideAttachment: true, TotalBytes: 1},
				{GUID: "att-hero", TransferName: "preview.bin", HideAttachment: true},
				{GUID: "att-visible", TransferName: "notes.txt", MimeType: "text/plain", HideAttachment: false},
			},
		}

		msg, err := bb.convertBBMessageToiMessage(bbMsg)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessage failed: %v", err)
		}
		if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil {
			t.Fatalf("expected hidden image attachment to populate RichLink.Image")
		}
		if !bytes.Equal(msg.RichLink.Image.Source.Data, heroBytes) {
			t.Fatalf("expected RichLink.Image bytes to match heroBytes")
		}
		if len(msg.Attachments) != 1 || msg.Attachments[0].GUID != "att-visible" {
			t.Fatalf("expected only att-visible to remain in message.Attachments, got %+v", msg.Attachments)
		}
		mu.Lock()
		downloadedPaths["visible"] = msg.Attachments[0].PathOnDisk
		mu.Unlock()
		if _, err := os.Stat(msg.Attachments[0].PathOnDisk); err != nil {
			t.Fatalf("expected regular visible attachment temp file to remain intact: %v", err)
		}
		// Clean up the surviving visible attachment temp file and confirm no others exist.
		msg.CleanupTempAttachments()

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
			PayloadData: map[string]any{
				"URL":   "https://example.com/failed",
				"title": "Failed Preview",
				"image": map[string]any{
					"richLinkImageAttachmentSubstituteIndex": 0,
					"originalURL":                            "https://example.com/img.jpg",
				},
			},
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-fail", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: 1},
			},
		}

		msg, err := bb.convertBBMessageToiMessage(bbMsg)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessage failed: %v", err)
		}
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
			PayloadData: map[string]any{
				"URL":   "https://example.com/nodl",
				"title": "No Download",
			},
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))},
			},
		}

		msg, err := bb.convertBBMessageToiMessageWithOptions(bbMsg, false)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessageWithOptions failed: %v", err)
		}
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
			PayloadData: map[string]any{
				"URL":   "https://example.com/game",
				"title": "Should Ignore",
			},
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))},
			},
		}

		msg, err := bb.convertBBMessageToiMessage(bbMsg)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessage failed: %v", err)
		}
		defer msg.CleanupTempAttachments()
		if msg.RichLink != nil {
			t.Fatalf("expected RichLink to be nil for app extension balloon, got %+v", msg.RichLink)
		}
		if len(msg.Attachments) != 1 || msg.Attachments[0].GUID != "att-hero" {
			t.Fatalf("expected app extension attachment to stay untouched, got %+v", msg.Attachments)
		}
	})

	t.Run("substitute indices pointing at real visible attachments do not consume or delete them", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-real-photo",
			DateCreated:     1700000000000,
			Text:            "https://example.com/photo",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData: map[string]any{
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
			},
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-visible", TransferName: "notes.txt", MimeType: "text/plain", HideAttachment: false},
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: int64(len(heroBytes))},
			},
		}

		msg, err := bb.convertBBMessageToiMessage(bbMsg)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessage failed: %v", err)
		}
		defer msg.CleanupTempAttachments()

		if len(msg.Attachments) != 1 || msg.Attachments[0].GUID != "att-visible" {
			t.Fatalf("expected real visible attachment att-visible to be preserved, got %+v", msg.Attachments)
		}
		if _, err := os.Stat(msg.Attachments[0].PathOnDisk); err != nil {
			t.Fatalf("expected real visible attachment temp file to remain intact: %v", err)
		}
		if msg.RichLink == nil || msg.RichLink.Image == nil || msg.RichLink.Image.Source == nil || !bytes.Equal(msg.RichLink.Image.Source.Data, heroBytes) {
			t.Fatalf("expected Pass 2 to still populate RichLink.Image from the actual preview attachment")
		}
	})

	t.Run("oversized preview attachment is skipped and its temp file is still deleted", func(t *testing.T) {
		bbMsg := Message{
			GUID:            "rich-msg-oversized",
			DateCreated:     1700000000000,
			Text:            "https://example.com/huge",
			BalloonBundleID: urlBalloonBundleID,
			PayloadData: map[string]any{
				"URL":   "https://example.com/huge",
				"title": "Huge Preview",
				"image": map[string]any{
					"richLinkImageAttachmentSubstituteIndex": 0,
				},
			},
			Chats: []Chat{{GUID: "iMessage;-;+15551234567"}},
			Attachments: []Attachment{
				{GUID: "att-hero", TransferName: "hero.pluginPayloadAttachment", HideAttachment: true, TotalBytes: maxInlineDataBytes + 1},
			},
		}

		msg, err := bb.convertBBMessageToiMessage(bbMsg)
		if err != nil {
			t.Fatalf("convertBBMessageToiMessage failed: %v", err)
		}
		if len(msg.Attachments) != 0 {
			t.Fatalf("expected oversized preview attachment to be excluded, got %+v", msg.Attachments)
		}
		if msg.RichLink == nil || msg.RichLink.Title != "Huge Preview" {
			t.Fatalf("expected RichLink metadata to be preserved, got %+v", msg.RichLink)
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

func TestReadFileCapped(t *testing.T) {
	dir := t.TempDir()
	p := filepath.Join(dir, "sample.bin")
	content := []byte("0123456789")
	if err := os.WriteFile(p, content, 0600); err != nil {
		t.Fatalf("WriteFile failed: %v", err)
	}

	got, err := readFileCapped(p, int64(len(content)))
	if err != nil {
		t.Fatalf("expected exact-size file to succeed, got error: %v", err)
	}
	if !bytes.Equal(got, content) {
		t.Fatalf("readFileCapped = %q, want %q", got, content)
	}

	if _, err := readFileCapped(p, int64(len(content)-1)); err != errPreviewAttachmentTooLarge {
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
	if got := parseRichLinkPayload(Message{PayloadData: msMsgPayload}); got != nil {
		t.Fatalf("expected already-unarchived MSMessage $classes ([]any) to be rejected, got %+v", got)
	}

	var lpPayload any
	if err := json.Unmarshal([]byte(`{
		"classes": ["LPLinkMetadata", "NSObject"],
		"title": "Title Only RichLink"
	}`), &lpPayload); err != nil {
		t.Fatalf("unmarshal failed: %v", err)
	}
	got := parseRichLinkPayload(Message{PayloadData: lpPayload})
	if got == nil || got.richLink == nil || got.richLink.Title != "Title Only RichLink" {
		t.Fatalf("expected already-unarchived LPLinkMetadata classes ([]any) to be recognized, got %+v", got)
	}
}
