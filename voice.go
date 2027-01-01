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
	"strings"
	"time"

	"go.mau.fi/util/exmime"
)

// convertVoiceMemoToCAF converts audio data to Opus in a CAF container, the
// format iMessage uses for audio messages. inputExt is the extension of the
// file the data came from, if known.
//
// It uses macOS's afconvert rather than ffmpeg: FFmpeg 8.1 and newer refuse to
// mux Opus into CAF, and Core Audio reads the formats Matrix clients send voice
// messages in (Ogg/Opus, M4A/AAC).
func (portal *Portal) convertVoiceMemoToCAF(ctx context.Context, data []byte, inputExt string) ([]byte, error) {
	tempdir, err := os.MkdirTemp("", "mautrix_afconvert_*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temp dir: %w", err)
	}
	defer func() {
		if err := os.RemoveAll(tempdir); err != nil {
			portal.log.Warnfln("Failed to remove temp dir %s: %v", tempdir, err)
		}
	}()
	inputPath := filepath.Join(tempdir, "input"+safeExtension(inputExt))
	if err = os.WriteFile(inputPath, data, 0600); err != nil {
		return nil, fmt.Errorf("failed to write input file: %w", err)
	}
	outputPath := filepath.Join(tempdir, "output.caf")

	// Bound the conversion so a malformed file that wedges afconvert can't
	// block the portal's message handling indefinitely.
	ctx, cancel := context.WithTimeout(ctx, voiceConvertTimeout)
	defer cancel()
	cmd := exec.CommandContext(ctx, "afconvert", "-f", "caff", "-d", "opus", inputPath, outputPath)
	cmd.WaitDelay = time.Second
	if out, err := cmd.CombinedOutput(); err != nil {
		return nil, fmt.Errorf("afconvert error: %w (output: %s)", err, strings.TrimSpace(string(out)))
	}
	caf, err := os.ReadFile(outputPath) //nolint:gosec // G304: outputPath is in our own temp dir
	if err != nil {
		return nil, fmt.Errorf("failed to read converted file: %w", err)
	}
	return caf, nil
}

// safeExtension returns ext if it is a dot and a few ASCII letters or digits,
// else "". Extensions come from Matrix file names, so they aren't trusted in
// paths on disk; afconvert also detects the format from the content.
func safeExtension(ext string) string {
	if len(ext) < 2 || len(ext) > 10 || ext[0] != '.' {
		return ""
	}
	for _, c := range ext[1:] {
		if (c < 'a' || c > 'z') && (c < 'A' || c > 'Z') && (c < '0' || c > '9') {
			return ""
		}
	}
	return ext
}

// voiceConvertTimeout bounds convertVoiceMemoToCAF. Real voice messages convert
// in well under a second; tests shorten it.
var voiceConvertTimeout = time.Minute

const (
	voiceAnalysisSampleRate = 8000
	voiceWaveformBuckets    = 64
	voiceWaveformMaxValue   = 1024
	voiceIncomingTimeout    = 2 * time.Minute
)

// analyzeAudioPCM computes duration in milliseconds and an MSC3246/MSC1767 waveform
// (amplitudes in [0, 1024]) from mono signed 16-bit little-endian PCM bytes.
func analyzeAudioPCM(pcm []byte, sampleRate int) (durationMs int, waveform []int) {
	if sampleRate <= 0 || len(pcm) < 2 {
		return 0, nil
	}
	totalSamples := len(pcm) / 2
	durationMs = int(int64(totalSamples) * 1000 / int64(sampleRate))

	buckets := voiceWaveformBuckets
	if totalSamples < buckets {
		buckets = totalSamples
	}
	if buckets <= 0 {
		return durationMs, nil
	}

	rawRMS := make([]float64, buckets)
	var maxRMS float64
	for b := 0; b < buckets; b++ {
		start := b * totalSamples / buckets
		end := (b + 1) * totalSamples / buckets
		if end <= start {
			end = start + 1
		}
		if end > totalSamples {
			end = totalSamples
		}
		var sumSq float64
		count := end - start
		for i := start; i < end; i++ {
			sample := int16(binary.LittleEndian.Uint16(pcm[i*2 : i*2+2]))
			f := float64(sample)
			sumSq += f * f
		}
		rms := math.Sqrt(sumSq / float64(count))
		rawRMS[b] = rms
		if rms > maxRMS {
			maxRMS = rms
		}
	}

	waveform = make([]int, buckets)
	if maxRMS == 0 {
		return durationMs, waveform
	}

	// Normalize against the louder of peak RMS or a noise floor (~5% of full scale)
	// so quiet speech still renders a readable waveform without amplifying near-silence.
	const minNormFloor = 1638.4 // 0.05 * 32768
	scale := maxRMS
	if scale < minNormFloor {
		scale = minNormFloor
	}
	for b, rms := range rawRMS {
		val := int(math.Round((rms / scale) * voiceWaveformMaxValue))
		if val < 0 {
			val = 0
		} else if val > voiceWaveformMaxValue {
			val = voiceWaveformMaxValue
		}
		waveform[b] = val
	}
	return durationMs, waveform
}

// convertVoiceToOggWithMetadata converts an incoming voice message to Opus in
// Ogg and extracts its duration (ms) and waveform, in a single ffmpeg run with
// two outputs: the .ogg file and mono 8kHz s16le PCM on stdout. Its files go
// in tempdir, which the caller removes.
func convertVoiceToOggWithMetadata(ctx context.Context, tempdir string, data []byte, inputMime string) ([]byte, int, []int, error) {
	inputPath := filepath.Join(tempdir, "input"+exmime.ExtensionFromMimetype(inputMime))
	if err := os.WriteFile(inputPath, data, 0600); err != nil {
		return nil, 0, nil, fmt.Errorf("failed to write input file: %w", err)
	}
	outputPath := filepath.Join(tempdir, "output.ogg")

	cmdCtx, cancel := context.WithTimeout(ctx, voiceIncomingTimeout)
	defer cancel()

	cmd := exec.CommandContext(
		cmdCtx,
		"ffmpeg",
		"-hide_banner",
		"-loglevel", "error",
		"-i", inputPath,
		"-c:a", "libopus",
		outputPath,
		"-f", "s16le",
		"-ac", "1",
		"-ar", fmt.Sprintf("%d", voiceAnalysisSampleRate),
		"-vn",
		"pipe:1",
	)
	cmd.WaitDelay = time.Second
	var stdout, stderr bytes.Buffer
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr

	if err := cmd.Run(); err != nil {
		if stderr.Len() > 0 {
			return nil, 0, nil, fmt.Errorf("ffmpeg voice conversion failed: %w (%s)", err, bytes.TrimSpace(stderr.Bytes()))
		}
		return nil, 0, nil, fmt.Errorf("ffmpeg voice conversion failed: %w", err)
	}
	ogg, err := os.ReadFile(outputPath) //nolint:gosec // G304: outputPath is in our own temp dir
	if err != nil {
		return nil, 0, nil, err
	}
	durationMs, waveform := analyzeAudioPCM(stdout.Bytes(), voiceAnalysisSampleRate)
	return ogg, durationMs, waveform, nil
}

// convertVoiceToOgg runs convertVoiceToOggWithMetadata in a temp dir that it
// removes afterwards.
func (portal *Portal) convertVoiceToOgg(data []byte, inputMime string) ([]byte, int, []int, error) {
	tempdir, err := os.MkdirTemp("", "mautrix_ffmpeg_*")
	if err != nil {
		return nil, 0, nil, err
	}
	defer func() {
		if err := os.RemoveAll(tempdir); err != nil {
			portal.log.Warnfln("Failed to remove temp dir %s: %v", tempdir, err)
		}
	}()
	return convertVoiceToOggWithMetadata(context.Background(), tempdir, data, inputMime)
}
