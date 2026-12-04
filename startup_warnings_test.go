package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridge/bridgeconfig"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage"
)

func TestLogStartupConfigWarnings(t *testing.T) {
	baseCfg := func(software bridgeconfig.HomeserverSoftware) *config.Config {
		return &config.Config{
			BaseConfig: &bridgeconfig.BaseConfig{
				Homeserver: bridgeconfig.HomeserverConfig{
					Software: software,
				},
			},
			IMessage: imessage.PlatformConfig{
				Platform: "bluebubbles",
			},
			Bridge: config.BridgeConfig{
				PrivateChatPortalMeta: config.PrivateChatPortalMetaNever,
			},
		}
	}

	cases := []struct {
		name           string
		cfg            *config.Config
		canConvertHEIF bool
		wantOptions    []string
	}{
		{
			name:           "nil config emits nothing",
			cfg:            nil,
			canConvertHEIF: false,
			wantOptions:    nil,
		},
		{
			name:           "recommended hungryserv bluebubbles config emits no warnings",
			cfg:            baseCfg(bridgeconfig.SoftwareHungry),
			canConvertHEIF: false,
			wantOptions:    nil,
		},
		{
			name: "convert_heif enabled without libheif warns",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareStandard)
				c.Bridge.ConvertHEIF = true
				return c
			}(),
			canConvertHEIF: false,
			wantOptions:    []string{"bridge.convert_heif"},
		},
		{
			name: "convert_heif enabled with libheif does not warn",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareStandard)
				c.Bridge.ConvertHEIF = true
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    nil,
		},
		{
			name: "bluebubbles_custom_emoji_reactions enabled on bluebubbles warns",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareStandard)
				c.IMessage.BlueBubblesCustomEmojiReactions = true
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    []string{"imessage.bluebubbles_custom_emoji_reactions"},
		},
		{
			name: "bluebubbles_custom_emoji_reactions ignored on non-bluebubbles platform",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareStandard)
				c.IMessage.Platform = "mac"
				c.IMessage.BlueBubblesCustomEmojiReactions = true
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    nil,
		},
		{
			name: "hungryserv warns on private_chat_portal_meta default",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareHungry)
				c.Bridge.PrivateChatPortalMeta = config.PrivateChatPortalMetaDefault
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    []string{"bridge.private_chat_portal_meta"},
		},
		{
			name: "hungryserv warns on private_chat_portal_meta always",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareHungry)
				c.Bridge.PrivateChatPortalMeta = config.PrivateChatPortalMetaAlways
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    []string{"bridge.private_chat_portal_meta"},
		},
		{
			name: "hungryserv warns on unset private_chat_portal_meta",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareHungry)
				c.Bridge.PrivateChatPortalMeta = ""
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    []string{"bridge.private_chat_portal_meta"},
		},
		{
			name: "hungryserv warns on sync_direct_chat_list true",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareHungry)
				c.Bridge.SyncDirectChatList = true
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    []string{"bridge.sync_direct_chat_list"},
		},
		{
			name: "standard homeserver does not warn on private_chat_portal_meta or sync_direct_chat_list",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareStandard)
				c.Bridge.PrivateChatPortalMeta = config.PrivateChatPortalMetaDefault
				c.Bridge.SyncDirectChatList = true
				return c
			}(),
			canConvertHEIF: true,
			wantOptions:    nil,
		},
		{
			name: "all four misconfigurations emit four structured warnings",
			cfg: func() *config.Config {
				c := baseCfg(bridgeconfig.SoftwareHungry)
				c.Bridge.ConvertHEIF = true
				c.IMessage.BlueBubblesCustomEmojiReactions = true
				c.Bridge.PrivateChatPortalMeta = config.PrivateChatPortalMetaDefault
				c.Bridge.SyncDirectChatList = true
				return c
			}(),
			canConvertHEIF: false,
			wantOptions: []string{
				"bridge.convert_heif",
				"imessage.bluebubbles_custom_emoji_reactions",
				"bridge.private_chat_portal_meta",
				"bridge.sync_direct_chat_list",
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var buf bytes.Buffer
			zlog := zerolog.New(&buf)
			logStartupConfigWarnings(&zlog, tc.cfg, tc.canConvertHEIF)

			var gotOptions []string
			for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
				if line == "" {
					continue
				}
				var entry map[string]any
				if err := json.Unmarshal([]byte(line), &entry); err != nil {
					t.Fatalf("failed to decode log line %q: %v", line, err)
				}
				if entry["level"] != "warn" {
					t.Fatalf("expected warn level, got %v in %s", entry["level"], line)
				}
				opt, _ := entry["option"].(string)
				gotOptions = append(gotOptions, opt)
			}
			if !reflect.DeepEqual(gotOptions, tc.wantOptions) {
				t.Fatalf("warnings options = %v, want %v\nlogs:\n%s", gotOptions, tc.wantOptions, buf.String())
			}
		})
	}
}
