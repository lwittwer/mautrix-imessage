package config

import (
	"bytes"
	"os"
	"path/filepath"
	"testing"

	up "go.mau.fi/util/configupgrade"
	"gopkg.in/yaml.v3"
	"maunium.net/go/mautrix/bridge/bridgeconfig"

	"go.mau.fi/mautrix-imessage/imessage"
)

func loadExampleConfigBytes(t *testing.T) []byte {
	t.Helper()
	data, err := os.ReadFile(filepath.Join("..", "example-config.yaml"))
	if err != nil {
		t.Fatalf("failed to read example-config.yaml: %v", err)
	}
	return data
}

func decodeConfigStrictLocalSections(t *testing.T, raw []byte) *Config {
	t.Helper()
	cfg := &Config{BaseConfig: &bridgeconfig.BaseConfig{}}
	cfg.BaseConfig.Bridge = &cfg.Bridge
	if err := yaml.Unmarshal(raw, cfg); err != nil {
		t.Fatalf("failed to unmarshal config: %v", err)
	}

	var top struct {
		IMessage yaml.Node `yaml:"imessage"`
		Bridge   yaml.Node `yaml:"bridge"`
	}
	if err := yaml.Unmarshal(raw, &top); err != nil {
		t.Fatalf("failed to parse yaml nodes: %v", err)
	}

	var imCfg imessage.PlatformConfig
	imBytes, err := yaml.Marshal(&top.IMessage)
	if err != nil {
		t.Fatal(err)
	}
	imDec := yaml.NewDecoder(bytes.NewReader(imBytes))
	imDec.KnownFields(true)
	if err := imDec.Decode(&imCfg); err != nil {
		t.Fatalf("imessage section failed strict decode: %v", err)
	}

	var brCfg BridgeConfig
	brBytes, err := yaml.Marshal(&top.Bridge)
	if err != nil {
		t.Fatal(err)
	}
	brDec := yaml.NewDecoder(bytes.NewReader(brBytes))
	brDec.KnownFields(true)
	if err := brDec.Decode(&brCfg); err != nil {
		t.Fatalf("bridge section failed strict decode: %v", err)
	}
	return cfg
}

func TestExampleConfigUnmarshalsAndValidates(t *testing.T) {
	raw := loadExampleConfigBytes(t)
	cfg := decodeConfigStrictLocalSections(t, raw)

	if err := cfg.Validate(); err != nil {
		t.Fatalf("example-config.yaml invalid: %v", err)
	}

	if cfg.Bridge.SyncDirectChatList {
		t.Fatalf("example-config.yaml should default sync_direct_chat_list to false")
	}
	if cfg.IMessage.BlueBubblesCustomEmojiReactions {
		t.Fatalf("example-config.yaml should default bluebubbles_custom_emoji_reactions to false")
	}
	if cfg.IMessage.DeleteMediaAfterUpload {
		t.Fatalf("example-config.yaml should default delete_media_after_upload to false")
	}
}

func TestExampleConfigUpgradeRoundTrip(t *testing.T) {
	examplePath := filepath.Join("..", "example-config.yaml")
	raw := loadExampleConfigBytes(t)
	upgrader := up.StructUpgrader{
		SimpleUpgrader: up.SimpleUpgrader(DoUpgrade),
		Blocks:         SpacedBlocks,
		Base:           string(raw),
	}
	upgraded, _, err := up.Do(examplePath, false, &upgrader)
	if err != nil {
		t.Fatalf("DoUpgrade failed on example-config.yaml: %v", err)
	}

	cfg := decodeConfigStrictLocalSections(t, upgraded)
	if err := cfg.Validate(); err != nil {
		t.Fatalf("upgraded config invalid: %v", err)
	}
}

func TestBridgeConfigValidatePrivateChatPortalMeta(t *testing.T) {
	for _, mode := range []PrivateChatPortalMetaMode{"", PrivateChatPortalMetaDefault, PrivateChatPortalMetaAlways, PrivateChatPortalMetaNever} {
		bc := BridgeConfig{PrivateChatPortalMeta: mode}
		if err := bc.Validate(); err != nil {
			t.Fatalf("expected mode %q to be valid, got error: %v", mode, err)
		}
	}

	for _, bad := range []PrivateChatPortalMetaMode{"nevr", "off", "true", "false"} {
		bc := BridgeConfig{PrivateChatPortalMeta: bad}
		if err := bc.Validate(); err == nil {
			t.Fatalf("expected invalid private_chat_portal_meta %q to fail validation", bad)
		}
	}
}

func TestPlatformConfigValidateBlueBubblesURL(t *testing.T) {
	valid := []string{
		"http://localhost:1234",
		"https://bb.example.com",
		"https://bb.example.com/subpath",
	}
	for _, u := range valid {
		pc := imessage.PlatformConfig{Platform: "bluebubbles", BlueBubblesURL: u}
		if err := pc.Validate(); err != nil {
			t.Fatalf("expected bluebubbles_url %q to be valid, got %v", u, err)
		}
	}

	invalid := []string{
		"",
		"   ",
		"localhost:1234",
		"ftp://localhost:1234",
		"ws://localhost:1234",
		"http://",
	}
	for _, u := range invalid {
		pc := imessage.PlatformConfig{Platform: "bluebubbles", BlueBubblesURL: u}
		if err := pc.Validate(); err == nil {
			t.Fatalf("expected bluebubbles_url %q to fail validation", u)
		}
	}

	if err := (&imessage.PlatformConfig{Platform: "unknown-platform"}).Validate(); err == nil {
		t.Fatal("expected unsupported platform to fail validation")
	}
}
