package main

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
)

// TestConvertVoiceMemoToCAF converts the format Matrix clients send voice
// messages in, plus inputs whose name collides with the output path. It needs
// afconvert, so it skips on Linux CI.
func TestConvertVoiceMemoToCAF(t *testing.T) {
	if _, err := exec.LookPath("afconvert"); err != nil {
		t.Skip("afconvert not available")
	}
	ogg, err := os.ReadFile(filepath.Join("testdata", "voice.ogg"))
	if err != nil {
		t.Fatal(err)
	}
	wav := testSineWAV()

	for _, tc := range []struct {
		name string
		data []byte
	}{
		{"voice.ogg", ogg},
		{"voice.caf", wav},
		{"voice.CAF", wav},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			input := filepath.Join(dir, tc.name)
			if err := os.WriteFile(input, tc.data, 0o600); err != nil {
				t.Fatal(err)
			}

			output, err := convertVoiceMemoToCAF(context.Background(), input)
			if err != nil {
				t.Fatalf("convertVoiceMemoToCAF failed: %v", err)
			}
			if output == input || filepath.Ext(output) != ".caf" {
				t.Fatalf("output path %q, input %q", output, input)
			}
			assertOpusCAF(t, output)
			if got, err := os.ReadFile(input); err != nil || !bytes.Equal(got, tc.data) {
				t.Fatalf("input was modified or removed (err %v)", err)
			}
			entries, err := os.ReadDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			if len(entries) != 2 {
				t.Fatalf("expected only input and output in temp dir, got %d entries", len(entries))
			}
		})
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

	start := time.Now()
	_, err := convertVoiceMemoToCAF(context.Background(), filepath.Join(t.TempDir(), "voice.ogg"))
	if err == nil {
		t.Fatal("expected an error from the hung afconvert")
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Fatalf("conversion took %v, want it cut off near the timeout", elapsed)
	}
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

// assertOpusCAF fails the test unless path is a CAF file with Opus audio.
func assertOpusCAF(t *testing.T, path string) {
	t.Helper()
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("failed to read output: %v", err)
	}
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
