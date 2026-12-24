package main

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"

	"github.com/gabriel-vasile/mimetype"
	"maunium.net/go/mautrix/crypto/attachment"
	"maunium.net/go/mautrix/event"
)

// saveMatrixMedia streams the media in body to a new file at path, decrypting
// it if file is set. The hash of an encrypted file is only known at the end,
// so nothing may use the saved file unless this succeeds. On failure, action
// says what failed.
func saveMatrixMedia(path string, body io.Reader, file *event.EncryptedFileInfo) (action string, err error) {
	if file == nil {
		return "download", writeTempFile(path, body)
	}
	// attachment.DecryptStream can't be used here: when decrypting, it hashes
	// the plaintext, so it never checks the ciphertext against the event.
	if err = file.PrepareForDecryption(); err != nil {
		return "decrypt", err
	}
	// Decode into arrays, as mautrix does, so a malformed event can't make
	// NewCTR panic on a short IV.
	var key [32]byte
	var iv [aes.BlockSize]byte
	var wantHash, gotHash [sha256.Size]byte
	if _, err = base64.RawURLEncoding.Decode(key[:], []byte(file.Key.Key)); err != nil {
		return "decrypt", attachment.InvalidKey
	}
	if _, err = base64.RawStdEncoding.Decode(iv[:], []byte(file.InitVector)); err != nil {
		return "decrypt", attachment.InvalidInitVector
	}
	if _, err = base64.RawStdEncoding.Decode(wantHash[:], []byte(file.Hashes.SHA256)); err != nil {
		return "decrypt", attachment.InvalidHash
	}
	block, err := aes.NewCipher(key[:])
	if err != nil {
		return "decrypt", err
	}
	hash := sha256.New()
	err = writeTempFile(path, cipher.StreamReader{S: cipher.NewCTR(block, iv[:]), R: io.TeeReader(body, hash)})
	if err != nil {
		return "download", err
	}
	hash.Sum(gotHash[:0])
	if gotHash != wantHash {
		return "decrypt", attachment.HashMismatch
	}
	return "", nil
}

func writeTempFile(path string, src io.Reader) error {
	out, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600) //nolint:gosec // G304: path is in our own temp dir
	if err != nil {
		return err
	}
	_, err = io.Copy(out, src)
	if closeErr := out.Close(); err == nil {
		err = closeErr
	}
	return err
}

// nameMatrixMedia renames the file saved at path to filename, or "file" if
// it's empty, adding an extension from the content if it has none, since
// Messages.app relies on it.
func nameMatrixMedia(path, filename string) (newPath, newName, mimeType string, err error) {
	detectedMime, err := mimetype.DetectFile(path)
	if err != nil {
		return "", "", "", fmt.Errorf("failed to detect type of temp file: %w", err)
	}
	mimeType = detectedMime.String()
	if filename == "" {
		filename = "file"
	}
	// The name comes from Matrix: keep the file inside its temp dir.
	filename = filepath.Base(filename)
	if filepath.Ext(filename) == "" {
		ext := detectedMime.Extension()
		if ext == ".oga" {
			ext = ".ogg"
		}
		if ext != "" &&
			(strings.HasPrefix(mimeType, "video/") || strings.HasPrefix(mimeType, "image/") || strings.HasPrefix(mimeType, "audio/")) {
			filename += ext
		}
	}
	newPath = filepath.Join(filepath.Dir(path), filename)
	if err = os.Rename(path, newPath); err != nil {
		return "", "", "", fmt.Errorf("failed to name temp file: %w", err)
	}
	return newPath, filename, mimeType, nil
}
