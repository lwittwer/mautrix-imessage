package imessage

import (
	"strings"
	"testing"
)

func TestTapbackFromEmojiEmptyDoesNotPanic(t *testing.T) {
	if got := TapbackFromEmoji(""); got != 0 {
		t.Fatalf("expected 0 for empty emoji, got %d", got)
	}
	if got := TapbackFromEmoji("❤️"); got != TapbackLove {
		t.Fatalf("expected TapbackLove, got %d", got)
	}
	if got := TapbackFromEmoji("🔥"); got != 0 {
		t.Fatalf("expected 0 for custom emoji, got %d", got)
	}
}

func TestTapbackCustomEmoji(t *testing.T) {
	tb := &Tapback{
		TargetGUID:  "p:1/MSG-123",
		Type:        TapbackCustomEmoji,
		CustomEmoji: "🔥",
	}
	if _, err := tb.Parse(); err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if tb.TargetGUID != "MSG-123" || tb.TargetPart != 1 || tb.Remove {
		t.Fatalf("unexpected parsed tapback: %+v", tb)
	}
	if got := tb.Emoji(); got != "🔥" {
		t.Fatalf("expected 🔥, got %q", got)
	}

	rm := &Tapback{
		TargetGUID:  "bp:MSG-456",
		Type:        TapbackCustomEmoji + TapbackRemoveOffset,
		CustomEmoji: "🔥",
	}
	if _, err := rm.Parse(); err != nil {
		t.Fatalf("unexpected parse error: %v", err)
	}
	if !rm.Remove || rm.Type != TapbackCustomEmoji || rm.TargetGUID != "MSG-456" {
		t.Fatalf("unexpected parsed removal tapback: %+v", rm)
	}
}

func TestIsValidCustomEmoji(t *testing.T) {
	valid := []string{
		"🔥",
		"💙",
		"👍🏽",
		"🤣",
		"❤️🔥",
		"👩🏽‍💻",
		"👨‍👩‍👧‍👦",
		"🇺🇸",
		"1️⃣",
		"🫩",
		strings.Repeat("🔥", 64), // 256 bytes exact limit
	}
	for _, emoji := range valid {
		if !IsValidCustomEmoji(emoji) {
			t.Fatalf("expected %q to be valid custom emoji", emoji)
		}
	}

	invalid := []string{
		"",
		" ",
		"love",
		"like",
		"emoji",
		"hello",
		":custom:",
		"mxc://example.com/emoji",
		"-🔥",
		"--🔥",
		" 🔥",
		"🔥 ",
		"🔥\t",
		"🔥\n",
		"🔥\r",
		"🔥\u00a0",
		"a 🔥",
		strings.Repeat("🔥", 65), // 260 bytes > 256
		string([]byte{0xff, 0xfe}),
	}
	for _, emoji := range invalid {
		if IsValidCustomEmoji(emoji) {
			t.Fatalf("expected %q to be rejected as invalid custom emoji", emoji)
		}
	}
}

func TestReactionFromEmoji(t *testing.T) {
	// Classic glyphs map to classic TapbackType in custom mode with empty customEmoji.
	classicCases := []struct {
		emoji string
		want  TapbackType
	}{
		{"\u2764", TapbackLove},
		{"\u2764\ufe0f", TapbackLove},
		{"\U0001f44d", TapbackLike},
		{"\U0001f44d\ufe0f", TapbackLike},
		{"\U0001f44e", TapbackDislike},
		{"\U0001f44e\ufe0f", TapbackDislike},
		{"\U0001f602", TapbackLaugh},
		{"\u203c", TapbackEmphasis},
		{"\u203c\ufe0f", TapbackEmphasis},
		{"\u2753", TapbackQuestion},
		{"\u2753\ufe0f", TapbackQuestion},
	}
	for _, tc := range classicCases {
		gotType, gotCustom := ReactionFromEmoji(tc.emoji, true)
		if gotType != tc.want || gotCustom != "" {
			t.Fatalf("ReactionFromEmoji(%q, true) = (%d, %q), want (%d, \"\")", tc.emoji, gotType, gotCustom, tc.want)
		}
	}

	// Variants and arbitrary Unicode emoji are preserved verbatim when custom=true.
	for _, emoji := range []string{"💙", "👍🏽", "👎🏿", "🤣", "❤️🔥", "🔥", "👩🏽‍💻", "🇺🇸", "1️⃣", "❗", "❔"} {
		gotType, gotCustom := ReactionFromEmoji(emoji, true)
		if gotType != TapbackCustomEmoji || gotCustom != emoji {
			t.Fatalf("ReactionFromEmoji(%q, true) = (%d, %q), want (%d, %q)", emoji, gotType, gotCustom, TapbackCustomEmoji, emoji)
		}
		tb := &Tapback{Type: gotType, CustomEmoji: gotCustom}
		if tb.Emoji() != emoji {
			t.Fatalf("Tapback.Emoji() lost %q: got %q", emoji, tb.Emoji())
		}
	}

	// Invalid custom emojis are rejected even when custom=true.
	for _, bad := range []string{"", "hello", "-🔥", "🔥 ", "mxc://example.com/img", strings.Repeat("🔥", 65), string([]byte{0xff})} {
		gotType, gotCustom := ReactionFromEmoji(bad, true)
		if gotType != 0 || gotCustom != "" {
			t.Fatalf("ReactionFromEmoji(%q, true) = (%d, %q), want (0, \"\")", bad, gotType, gotCustom)
		}
	}

	// When custom=false, classic folding behavior is preserved unchanged.
	legacyCases := []struct {
		emoji string
		want  TapbackType
	}{
		{"", 0},
		{"❤️", TapbackLove},
		{"💙", TapbackLove},
		{"👍🏽", TapbackLike},
		{"🤣", TapbackLaugh},
		{"❤️🔥", TapbackLove},
		{"🔥", 0},
	}
	for _, tc := range legacyCases {
		gotType, gotCustom := ReactionFromEmoji(tc.emoji, false)
		if gotType != tc.want || gotCustom != "" {
			t.Fatalf("ReactionFromEmoji(%q, false) = (%d, %q), want (%d, \"\")", tc.emoji, gotType, gotCustom, tc.want)
		}
	}
}
