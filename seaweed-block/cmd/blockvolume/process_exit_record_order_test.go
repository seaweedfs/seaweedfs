package main

import (
	"bytes"
	"io"
	"sync"
	"testing"
	"time"
)

// A record write that outlives its budget must not land after the rewrite
// that followed it: one process's records to one path publish in order.
func TestExitRecordRewriteIsNotOvertakenByALateFirstWrite(t *testing.T) {
	var mu sync.Mutex
	var file []byte
	started, release := make(chan struct{}), make(chan struct{})
	returned := make(chan []byte, 2)
	write := func(_ string, data []byte, deadline time.Time) error {
		if bytes.Contains(data, []byte(`"reason":"signal"`)) {
			close(started)
			<-release // the rename passed its deadline check and is outstanding
		} else if !time.Now().Before(deadline) {
			returned <- nil
			return io.ErrShortWrite
		}
		mu.Lock()
		file = data
		mu.Unlock()
		returned <- data
		return nil
	}
	f := flags{durableRoot: t.TempDir(), volumeID: "volume-a"}
	record := exitRecords(f, io.Discard, write)

	first := record(workspaceExit{code: 0, reason: "signal"})
	<-started
	<-first // the decision's diagnostic budget ended with its write outstanding
	second := record(workspaceExit{code: 1, reason: "drain_timeout", detail: drainTimeoutDetail})
	select { // the rewrite, if not held behind the first write, lands now
	case <-returned:
	case <-time.After(200 * time.Millisecond):
	}
	close(release) // the first write completes inside the rewrite's budget
	<-second
	for i := 0; i < 2; i++ {
		select {
		case <-returned:
		case <-time.After(5 * time.Second):
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if !bytes.Contains(file, []byte(`"reason":"drain_timeout"`)) {
		t.Fatalf("the late first write overtook the rewrite: the record says %s", bytes.TrimSpace(file))
	}
}

// A first write still blocked when the rewrite's budget ends leaves the
// rewrite unwritten and says so on stderr; it never lands silently later.
func TestExitRecordRewriteBehindABlockedWriteFailsLoudly(t *testing.T) {
	started, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	rewrites := make(chan struct{}, 1)
	write := func(_ string, data []byte, _ time.Time) error {
		if bytes.Contains(data, []byte(`"reason":"signal"`)) {
			close(started)
			<-release
			return nil
		}
		rewrites <- struct{}{}
		return nil
	}
	var stderr lockedBuffer
	record := exitRecords(flags{durableRoot: t.TempDir(), volumeID: "volume-a"}, &stderr, write)
	first := record(workspaceExit{code: 0, reason: "signal"})
	<-started
	<-first
	<-record(workspaceExit{code: 1, reason: "drain_timeout", detail: drainTimeoutDetail})
	select {
	case <-rewrites:
		t.Fatal("the rewrite ran while the first write was still outstanding")
	default:
	}
	if !bytes.Contains(stderr.Bytes(), []byte("last-exit record unavailable")) {
		t.Fatalf("no failure line for the unwritten rewrite: %s", stderr.Bytes())
	}
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) Bytes() []byte {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]byte(nil), b.buf.Bytes()...)
}
