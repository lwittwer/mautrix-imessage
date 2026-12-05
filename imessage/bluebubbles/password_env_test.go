package bluebubbles

import "testing"

func TestNewBlueBubblesConnectorReadsPasswordFromEnv(t *testing.T) {
	t.Setenv("BLUEBUBBLES_PASSWORD", "from-env")
	fb := newFakeBridge("http://localhost:1234", "")
	if _, err := NewBlueBubblesConnector(fb); err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	if got := fb.cfg.BlueBubblesPassword; got != "from-env" {
		t.Fatalf("password = %q, want the BLUEBUBBLES_PASSWORD value", got)
	}
}

func TestNewBlueBubblesConnectorPrefersConfigPassword(t *testing.T) {
	t.Setenv("BLUEBUBBLES_PASSWORD", "from-env")
	fb := newFakeBridge("http://localhost:1234", "from-config")
	if _, err := NewBlueBubblesConnector(fb); err != nil {
		t.Fatalf("NewBlueBubblesConnector failed: %v", err)
	}
	if got := fb.cfg.BlueBubblesPassword; got != "from-config" {
		t.Fatalf("password = %q, want the config value", got)
	}
}
