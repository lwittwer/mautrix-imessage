package imessage

import (
	"os"
	"testing"
)

// A name that isn't a plain file name, or can't be written, is an error and
// leaves no temp dir behind. Not parallel: it changes TMPDIR.
func TestSendFilePrepareFailureLeavesNoTempDir(t *testing.T) {
	root := t.TempDir()
	t.Setenv("TMPDIR", root)
	for _, name := range []string{"../x", "a/b", "..", ".", "/", "", "nul\x00byte"} {
		if dir, path, err := SendFilePrepare(name, []byte("data")); err == nil || dir != "" || path != "" {
			t.Errorf("%q: got dir %q, path %q, error %v; want only an error", name, dir, path, err)
		}
		entries, err := os.ReadDir(root)
		if err != nil {
			t.Fatal(err)
		}
		if len(entries) != 0 {
			t.Fatalf("%q: left %s in the temp root", name, entries[0].Name())
		}
	}
}
