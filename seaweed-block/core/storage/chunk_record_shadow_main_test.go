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
	// While the flat map and the ref table both exist (V4-B PR 4), every
	// ref-table read is checked against the map: a difference is a finding.
	if os.Getenv("REF_TABLE_MIRROR_CHILD") == "1" {
		refTableMirror = true
	}
	refTableCheck = func(msg string) {
		mu.Lock()
		found = append(found, "ref table: "+msg)
		mu.Unlock()
	}
	// CHUNK_RECORD_V11=1 runs the whole package on the draft v1.1 store
	// format (the lab build's mode); it selects a format, it turns no check
	// off.
	if os.Getenv("CHUNK_RECORD_V11") == "1" {
		chunkV11Format = true
	}
	code := m.Run()
	mu.Lock()
	defer mu.Unlock()
	if len(found) > 0 {
		fmt.Fprintf(os.Stderr, "FAIL: %d chunk record shadow findings; first: %s\n", len(found), found[0])
		if code == 0 {
			code = 1
		}
	}
	os.Exit(code)
}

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
