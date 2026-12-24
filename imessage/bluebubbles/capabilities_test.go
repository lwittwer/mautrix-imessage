package bluebubbles

import (
	"testing"
)

func TestBlueBubblesURLSchemeValidation(t *testing.T) {
	for _, badURL := range []string{"", "localhost:1234", "ftp://localhost:1234", "http://"} {
		fb := newFakeBridge(badURL, "super-secret-pass")
		api := New(fb)
		bb := api.(*blueBubbles)
		if _, err := bb.apiURL("/api/v1/ping", nil); err == nil {
			t.Fatalf("apiURL(%q) should fail without valid http(s) scheme and host", badURL)
		}
		if _, err := bb.wsURL(); err == nil {
			t.Fatalf("wsURL(%q) should fail without valid scheme and host", badURL)
		}
	}
}
