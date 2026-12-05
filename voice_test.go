package main

import (
	"bytes"
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
)

func TestConvertVoiceMemoToCAFWritesOpusCAF(t *testing.T) {
	if _, err := exec.LookPath("ffmpeg"); err != nil {
		t.Skip("ffmpeg not installed")
	}
	input := filepath.Join(t.TempDir(), "voice.ogg")
	gen := exec.Command("ffmpeg", "-hide_banner", "-loglevel", "error", "-f", "lavfi", "-i", "sine=d=1", "-c:a", "libopus", input)
	if out, err := gen.CombinedOutput(); err != nil {
		t.Fatalf("failed to generate test input: %v: %s", err, out)
	}

	output, err := convertVoiceMemoToCAF(context.Background(), input)
	if err != nil {
		t.Fatalf("convertVoiceMemoToCAF failed: %v", err)
	}
	if filepath.Ext(output) != ".caf" {
		t.Fatalf("output path %q doesn't end in .caf", output)
	}
	data, err := os.ReadFile(output)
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
