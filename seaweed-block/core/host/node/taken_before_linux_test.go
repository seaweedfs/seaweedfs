package node

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// A copy of a disk has the mark of the first one, and not its serial.
func TestTakingACopyOfADisk(t *testing.T) {
	was := permitDir
	t.Cleanup(func() { permitDir = was })
	permitDir = t.TempDir()
	place := t.TempDir()
	root, err := os.OpenRoot(place)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	for _, dir := range []string{permitDir, place} { // whatever the umask is
		if err := os.Chmod(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	here, err := serialOf(root)
	if err != nil {
		t.Skipf("the serial of the disk under %s cannot be read: %v", place, err)
	}
	for serial, want := range map[string]Answer{
		here:             {Outcome: outTaken},
		here + "-before": {Outcome: outRefused, Reason: "serial_differs"},
	} {
		f := diskFile{Format: 1, ID: "d1", Serial: serial, Number: "0123456789abcdef0123456789abcdef", Path: place}
		b, err := json.Marshal(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, file := range []string{filepath.Join(permitDir, "d1"), filepath.Join(place, markName)} {
			if err := os.WriteFile(file, b, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		if a := (&Node{}).takenBefore(takeCall{Path: place, ID: "d1"}, root, b); a.Outcome != want.Outcome || a.Reason != want.Reason {
			t.Errorf("taken with serial %q, now %q: %+v; want %s %s", serial, here, a, want.Outcome, want.Reason)
		}
	}
}
