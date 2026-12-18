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
	// Every barrier also checks its touched-set candidates against the full
	// scan; a chunk the set missed is a finding too.
	candidateOracle = func(msg string) {
		fmt.Fprintln(os.Stderr, msg) // in place, next to the test that ran it
		shadowFindings(msg)
	}
	// CHUNK_RECORD_V11=1 runs the whole package on the draft v1.1 store
	// format (the lab build's mode); it selects a format, it turns no check
	// off.
	if os.Getenv("CHUNK_RECORD_V11") == "1" {
		chunkFormatLevelTestFloor = 1
	}
	// The WAL fault's hard exit is armed at the latch and, by design, not
	// cancelled while a marker is not durable: a test whose marker fails
	// (with a FailStop) leaves it armed past its own end, and the real exit
	// would end the whole test binary 4 s later. In this package it records
	// instead; tests that assert it install their own. The real exit is
	// proven in a process of its own (cmd/blockvolume's subprocess test).
	faultFatalExit = func(err error) { fmt.Fprintf(os.Stderr, "(test binary) WAL fault fatal exit suppressed: %v\n", err) }
	code := m.Run()
	mu.Lock()
	defer mu.Unlock()
	if len(found) > 0 {
		fmt.Fprintf(os.Stderr, "FAIL: %d chunk record shadow or candidate oracle findings; first: %s\n", len(found), found[0])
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
	forgotten := make([]uint64, 0, len(l.filledClean))
	for idx := range l.filledClean {
		forgotten = append(forgotten, idx)
	}
	l.filledClean = map[uint64]filledMark{}
	l.stMu.Unlock()
	l.touch(forgotten...) // a restarted layer's seed judges them again
	sh, err := newChunkRecordShadow(l)
	if err != nil {
		t.Fatal(err)
	}
	l.shadow = sh
}
