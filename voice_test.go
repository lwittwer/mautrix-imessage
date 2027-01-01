package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"

	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"
)

// TestConvertVoiceMemoToCAF sends the formats Matrix clients send voice
// messages in to an iMessage chat, with file names that are already .caf or
// have an extension that isn't safe to use on disk. It needs afconvert, so it
// skips on Linux CI. Not parallel: it changes TMPDIR.
func TestConvertVoiceMemoToCAF(t *testing.T) {
	if _, err := exec.LookPath("afconvert"); err != nil {
		t.Skip("afconvert not available")
	}
	ogg, err := os.ReadFile(filepath.Join("testdata", "voice.ogg"))
	if err != nil {
		t.Fatal(err)
	}
	wav := testSineWAV()
	m4a := afconvertBytes(t, wav, "-f", "m4af", "-d", "aac")

	br, im, hs := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	for i, tc := range []struct {
		in, out string
		data    []byte
	}{
		{"voice.ogg", "voice.caf", ogg},
		{"../voice.m4a", "voice.caf", m4a},
		{"voice.wav", "voice.caf", wav},
		{"voice.caf", "voice.caf", wav},
		{"voice.CAF", "voice.caf", wav},
		{"voice", "voice.caf", ogg},
		{"voice.o\x00g", "voice.caf", ogg},
		{"voice.not an ext", "voice.caf", m4a},
	} {
		t.Run(tc.in, func(t *testing.T) {
			evt := &event.Event{ID: id.EventID(fmt.Sprintf("$voice-%d", i)), Content: event.Content{Raw: map[string]any{"org.matrix.msc3245.voice": map[string]any{}}}}
			before := len(sentOf[SentFile](im))
			if _, err := portal.handleMatrixMediaDirect(hs.putMedia(tc.data), nil, tc.in, "", evt, "", 0); err != nil {
				t.Fatal(err)
			}
			sent := sentOf[SentFile](im)
			if len(sent) != before+1 {
				t.Fatalf("expected one file send, got %d", len(sent)-before)
			}
			got := sent[before]
			if got.FileName != tc.out || got.MimeType != "audio/x-caf" || !got.Voice {
				t.Errorf("sent %q as %s (voice %v), want %q as a voice memo", got.FileName, got.MimeType, got.Voice, tc.out)
			}
			assertOpusCAF(t, got.Data)
			assertEmptyDir(t, tmp)
		})
	}
}

func TestSafeExtension(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		".ogg": ".ogg", ".M4A": ".M4A", ".mp3": ".mp3",
		"": "", ".": "", "ogg": "", "./x": "", ".a/b": "", ".a b": "", ".o\x00g": "", ".é": "", ".muchtoolong": "",
	} {
		if got := safeExtension(in); got != want {
			t.Errorf("safeExtension(%q) = %q, want %q", in, got, want)
		}
	}
}

// TestConvertVoiceMemoToCAFTimeout checks that a hung afconvert is killed
// instead of blocking the caller. afconvert is stubbed, so it runs anywhere.
func TestConvertVoiceMemoToCAFTimeout(t *testing.T) {
	binDir := t.TempDir()
	if err := os.WriteFile(filepath.Join(binDir, "afconvert"), []byte("#!/bin/sh\nexec sleep 30\n"), 0o755); err != nil {
		t.Fatal(err)
	}
	t.Setenv("PATH", binDir+string(os.PathListSeparator)+os.Getenv("PATH"))
	orig := voiceConvertTimeout
	voiceConvertTimeout = 200 * time.Millisecond
	t.Cleanup(func() { voiceConvertTimeout = orig })

	br, _, _ := newTestBridge(t)
	portal := seedPortal(t, br, "iMessage;-;+15551234567", room)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)

	start := time.Now()
	_, err := portal.convertVoiceMemoToCAF(context.Background(), []byte("audio"), ".ogg")
	if err == nil {
		t.Fatal("expected an error from the hung afconvert")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("conversion took %v, want it cut off near the timeout", elapsed)
	}
	assertEmptyDir(t, tmp)
}

func assertEmptyDir(t *testing.T, dir string) {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 0 {
		t.Errorf("left %s in the temp dir", entries[0].Name())
	}
}

// afconvertBytes converts WAV data with afconvert and the given format args.
func afconvertBytes(t *testing.T, wav []byte, args ...string) []byte {
	t.Helper()
	dir := t.TempDir()
	in, out := filepath.Join(dir, "in.wav"), filepath.Join(dir, "out")
	if err := os.WriteFile(in, wav, 0o600); err != nil {
		t.Fatal(err)
	}
	cmd := exec.CommandContext(context.Background(), "afconvert", append(args, in, out)...)
	if output, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("afconvert %v failed: %v: %s", args, err, output)
	}
	data, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// testSineWAV returns one second of a 440 Hz tone as 16-bit mono 8 kHz PCM.
func testSineWAV() []byte {
	const rate, samples = 8000, 8000
	var buf bytes.Buffer
	le := func(v any) {
		if err := binary.Write(&buf, binary.LittleEndian, v); err != nil {
			panic(err)
		}
	}
	buf.WriteString("RIFF")
	le(uint32(36 + samples*2))
	buf.WriteString("WAVEfmt ")
	le(uint32(16))
	le(uint16(1)) // PCM
	le(uint16(1)) // mono
	le(uint32(rate))
	le(uint32(rate * 2))
	le(uint16(2))
	le(uint16(16))
	buf.WriteString("data")
	le(uint32(samples * 2))
	for i := 0; i < samples; i++ {
		le(int16(8000 * math.Sin(2*math.Pi*440*float64(i)/rate)))
	}
	return buf.Bytes()
}

// assertOpusCAF fails the test unless data is a CAF file with Opus audio.
func assertOpusCAF(t *testing.T, data []byte) {
	t.Helper()
	if !bytes.HasPrefix(data, []byte("caff")) {
		t.Fatalf("output isn't a CAF file (starts with %q)", data[:min(4, len(data))])
	}
	// The desc chunk is "desc", an 8-byte size, an 8-byte sample rate, then the format ID.
	desc := bytes.Index(data, []byte("desc"))
	if desc < 0 || len(data) < desc+24 {
		t.Fatalf("CAF output has no desc chunk")
	}
	if formatID := string(data[desc+20 : desc+24]); formatID != "opus" {
		t.Fatalf("CAF format is %q, want \"opus\"", formatID)
	}
}

func TestConvertVoiceToOggWithMetadata(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	input := filepath.Join(t.TempDir(), "voice.caf")
	gen := exec.CommandContext(context.Background(), "ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "sine=d=2", "-c:a", "pcm_s16le", input)
	if out, err := gen.CombinedOutput(); err != nil {
		t.Fatalf("failed to generate test input: %v: %s", err, out)
	}
	data, err := os.ReadFile(input)
	if err != nil {
		t.Fatalf("failed to read test input: %v", err)
	}

	ogg, durationMs, waveform, err := convertVoiceToOggWithMetadata(context.Background(), t.TempDir(), data, "audio/x-caf")
	if err != nil {
		t.Fatalf("convertVoiceToOggWithMetadata failed: %v", err)
	}
	if !bytes.HasPrefix(ogg, []byte("OggS")) || !bytes.Contains(ogg, []byte("OpusHead")) {
		t.Fatalf("output isn't Ogg/Opus (starts with %q)", ogg[:min(8, len(ogg))])
	}
	if diff := durationMs - 2000; diff < -50 || diff > 50 {
		t.Fatalf("duration %d ms, want 2000 ms (±50)", durationMs)
	}
	if len(waveform) != voiceWaveformBuckets {
		t.Fatalf("waveform has %d buckets, want %d", len(waveform), voiceWaveformBuckets)
	}
}

func TestConvertVoiceToOggWithMetadataFailsOnInvalidInput(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	if _, _, _, err := convertVoiceToOggWithMetadata(context.Background(), t.TempDir(), []byte("not audio"), "audio/x-caf"); err == nil {
		t.Fatal("expected an error for invalid input")
	}
}

func TestConvertVoiceToOggWithMetadataHonorsContext(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, _, err := convertVoiceToOggWithMetadata(ctx, t.TempDir(), []byte("data"), "audio/x-caf"); err == nil {
		t.Fatal("expected an error for a cancelled context")
	}
}
