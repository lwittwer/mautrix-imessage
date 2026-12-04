package bluebubbles

import (
	"net/url"
	"strings"
	"testing"
)

func TestBlueBubblesCapabilitiesMatrix(t *testing.T) {
	fb := newFakeBridge("http://localhost:1234", "secret")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	// Without Private API: only basic messaging/captions/bridge state.
	bb.usingPrivateAPI.Store(false)
	bb.supportsCustomEmojiTapbacks.Store(false)
	without := bb.Capabilities()
	if !without.MessageSendResponses || !without.SendCaptions || !without.BridgeState {
		t.Fatalf("expected basic capabilities without Private API, got %+v", without)
	}
	if without.SendTapbacks || without.SendReplies || without.UnsendMessages || without.EditMessages ||
		without.GroupAdmin || without.SendReadReceipts || without.SendTypingNotifications ||
		without.DeliveredStatus || without.SendCustomEmojiTapbacks {
		t.Fatalf("expected Private API features disabled when PrivateAPI=false, got %+v", without)
	}

	// With Private API enabled (default custom emoji flag=false): all Private API features except custom emoji.
	bb.usingPrivateAPI.Store(true)
	withPrivate := bb.Capabilities()
	if !withPrivate.SendTapbacks || !withPrivate.SendReplies || !withPrivate.UnsendMessages ||
		!withPrivate.EditMessages || !withPrivate.GroupAdmin || !withPrivate.SendReadReceipts ||
		!withPrivate.SendTypingNotifications || !withPrivate.DeliveredStatus {
		t.Fatalf("expected Private API capabilities enabled, got %+v", withPrivate)
	}
	if withPrivate.SendCustomEmojiTapbacks {
		t.Fatalf("expected SendCustomEmojiTapbacks disabled by default even with Private API")
	}

	// With custom emoji support enabled + Private API: enabled.
	bb.supportsCustomEmojiTapbacks.Store(true)
	if !bb.Capabilities().SendCustomEmojiTapbacks {
		t.Fatalf("expected SendCustomEmojiTapbacks enabled when PrivateAPI and custom emoji support are true")
	}
}

func TestBlueBubblesURLSchemeValidationAndPasswordRedaction(t *testing.T) {
	for _, badURL := range []string{"", "localhost:1234", "ftp://localhost:1234", "http://"} {
		fb := newFakeBridge(badURL, "super-secret-pass")
		api, err := NewBlueBubblesConnector(fb)
		if err != nil {
			t.Fatalf("NewBlueBubblesConnector failed: %v", err)
		}
		bb := api.(*blueBubbles)
		if _, err := bb.apiURL("/api/v1/ping", nil); err == nil {
			t.Fatalf("apiURL(%q) should fail without valid http(s) scheme and host", badURL)
		}
		if _, err := bb.wsUrl(); err == nil {
			t.Fatalf("wsUrl(%q) should fail without valid scheme and host", badURL)
		}
	}

	fb := newFakeBridge("http://localhost:1234", "super-secret-pass")
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)
	redacted := bb.sanitizeError(&HTTPStatusError{
		Method:     "GET",
		Path:       "/api/v1/ping?password=super-secret-pass",
		StatusCode: 401,
		Body:       "bad super-secret-pass",
	})
	if strings.Contains(redacted.Error(), "super-secret-pass") {
		t.Fatalf("sanitizeError leaked bluebubbles_password: %v", redacted)
	}
}

type stubTimeoutErr struct{ msg string }

func (e stubTimeoutErr) Error() string   { return e.msg }
func (e stubTimeoutErr) Timeout() bool   { return true }
func (e stubTimeoutErr) Temporary() bool { return true }

func TestSanitizedURLTimeoutPreservesTimeoutClassification(t *testing.T) {
	const secret = "super-secret-pass"
	fb := newFakeBridge("http://localhost:1234", secret)
	api, err := NewBlueBubblesConnector(fb)
	if err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	bb := api.(*blueBubbles)

	raw := &url.Error{
		Op:  "Get",
		URL: "http://localhost:1234/api/v1/attachment/att-1/download?password=" + secret,
		Err: stubTimeoutErr{msg: "dial tcp timeout password=" + secret},
	}
	sanitized := bb.sanitizeError(raw)
	if strings.Contains(sanitized.Error(), secret) {
		t.Fatalf("sanitized timeout error leaked secret: %v", sanitized)
	}
	if !isTimeoutError(sanitized) {
		t.Fatalf("expected isTimeoutError(sanitized) to be true, got false for %T (%v)", sanitized, sanitized)
	}
}
