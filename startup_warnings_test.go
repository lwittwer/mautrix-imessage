package main

import (
	"bytes"
	"encoding/json"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridge/bridgeconfig"

	"go.mau.fi/mautrix-imessage/config"
	"go.mau.fi/mautrix-imessage/imessage/bluebubbles"
)

func TestLogStartupConfigWarnings(t *testing.T) {
	t.Parallel()
	const (
		hungry   = bridgeconfig.SoftwareHungry
		standard = bridgeconfig.SoftwareStandard
		never    = config.PrivateChatPortalMetaNever
		dflt     = config.PrivateChatPortalMetaDefault
	)
	for _, tc := range []struct {
		software    bridgeconfig.HomeserverSoftware
		meta        config.PrivateChatPortalMetaMode
		customEmoji bool
		want        []string
	}{
		{hungry, never, false, nil},
		{standard, dflt, false, nil},
		{standard, never, true, []string{"imessage.bluebubbles_custom_emoji_reactions"}},
		{hungry, dflt, false, []string{"bridge.private_chat_portal_meta"}},
		{hungry, "", false, []string{"bridge.private_chat_portal_meta"}},
		{hungry, dflt, true, []string{
			"imessage.bluebubbles_custom_emoji_reactions",
			"bridge.private_chat_portal_meta",
		}},
	} {
		cfg := &config.Config{BaseConfig: &bridgeconfig.BaseConfig{}}
		cfg.Homeserver.Software = tc.software
		cfg.Bridge.PrivateChatPortalMeta = tc.meta
		cfg.IMessage.BlueBubblesCustomEmojiReactions = tc.customEmoji

		var buf bytes.Buffer
		zlog := zerolog.New(&buf)
		logStartupConfigWarnings(&zlog, cfg)
		var got []string
		for _, line := range strings.Split(strings.TrimSpace(buf.String()), "\n") {
			var entry struct{ Level, Option string }
			if line != "" && json.Unmarshal([]byte(line), &entry) == nil && entry.Level == "warn" {
				got = append(got, entry.Option)
			}
		}
		if !reflect.DeepEqual(got, tc.want) {
			t.Errorf("%+v: warned about %v, want %v", tc, got, tc.want)
		}
	}
}

func TestInitialLimitAboveMaximumWarns(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		enable bool
		limit  int
		warns  bool
	}{
		{true, bluebubbles.MaxInitialBackfillLimit, false},
		{true, bluebubbles.MaxInitialBackfillLimit + 1, true},
		{false, bluebubbles.MaxInitialBackfillLimit + 1, false},
	} {
		cfg := &config.Config{}
		cfg.Bridge.Backfill.Enable = tc.enable
		cfg.Bridge.Backfill.InitialLimit = tc.limit

		var buf bytes.Buffer
		zlog := zerolog.New(&buf)
		logStartupConfigWarnings(&zlog, cfg)
		if got := strings.Contains(buf.String(), "bridge.backfill.initial_limit"); got != tc.warns {
			t.Errorf("%+v: warned = %v, want %v: %s", tc, got, tc.warns, buf.String())
		}
	}
}

func TestDaysToDurationKeepsFractions(t *testing.T) {
	t.Parallel()
	for _, tc := range []struct {
		days float64
		want time.Duration
	}{
		{0.02, 28*time.Minute + 48*time.Second},
		{0.5, 12 * time.Hour},
		{7, 7 * 24 * time.Hour},
		{0, 0},
	} {
		if got := daysToDuration(tc.days); got != tc.want {
			t.Errorf("daysToDuration(%v) = %v, want %v", tc.days, got, tc.want)
		}
	}
}
