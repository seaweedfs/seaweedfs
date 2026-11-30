package storage

import (
	"fmt"
	"os"
	"sync"
	"testing"
)

// TestMain runs every test in this package with the chunk record's shadow
// strict: a kernel refusal of a shell event, or an engine candidate the
// record does not name, anywhere in the suite fails the run.
func TestMain(m *testing.M) {
	var mu sync.Mutex
	var found []string
	shadowFindings = func(msg string) {
		mu.Lock()
		found = append(found, msg)
		mu.Unlock()
	}
	code := m.Run()
	mu.Lock()
	defer mu.Unlock()
	if len(found) > 0 && !shadowFindingsExpected {
		fmt.Fprintf(os.Stderr, "FAIL: %d chunk record shadow findings; first: %s\n", len(found), found[0])
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

// shadowFindingsExpected is set by no test today; it exists so a focused
// run can inspect findings without failing (go test -run X with it set).
var shadowFindingsExpected = os.Getenv("SHADOW_FINDINGS_OK") != ""

// forgetMarksAsARestart drops the clean marks, which are memory only, as a
// restart does, and rebuilds the chunk record from the engine's state as a
// restart's attach builds it (the record is memory only in shadow mode too).
func forgetMarksAsARestart(t *testing.T, l *chunkLayerImpl) {
	t.Helper()
	l.stMu.Lock()
	l.filledClean = map[uint64]filledMark{}
	l.stMu.Unlock()
	sh, err := newChunkRecordShadow(l)
	if err != nil {
		t.Fatal(err)
	}
	l.shadow = sh
}
