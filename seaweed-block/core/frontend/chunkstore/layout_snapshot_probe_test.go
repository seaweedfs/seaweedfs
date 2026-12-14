package chunkstore

import (
	"context"
	"errors"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type probeReadCounter struct {
	sessionStore
	reads  int
	absent bool
	err    error
}

func (s *probeReadCounter) ReadHead(ctx context.Context) (layout.Head, bool, error) {
	s.reads++
	if s.err != nil || s.absent {
		return layout.Head{}, false, s.err
	}
	return s.sessionStore.ReadHead(ctx)
}

func TestLayoutSnapshotProbeSkipsOpenActivityWithoutReadingHEAD(t *testing.T) {
	lh := newLayoutHost(t)
	r, err := NewLayoutRemote(lh.cat, lh.v, lh.me)
	if err != nil {
		t.Fatal(err)
	}
	probe, ok := any(r).(interface {
		ProbeSnapshots(context.Context) (map[string]struct{}, error)
	})
	if !ok {
		t.Fatal("layout runtime has no idle-only snapshot probe")
	}
	count := &probeReadCounter{sessionStore: r.st}
	r.st = count
	ctx := context.Background()
	names, err := probe.ProbeSnapshots(ctx)
	if err != nil || names == nil || count.reads != 1 {
		t.Fatalf("idle: %v %v reads=%d", names, err, count.reads)
	}
	r.mu.Lock()
	names, err = probe.ProbeSnapshots(ctx)
	r.mu.Unlock()
	if err != nil || names != nil || count.reads != 1 {
		t.Fatal("probe waited for busy runtime or read HEAD")
	}
	if _, err = r.Begin(ctx); err != nil {
		t.Fatal(err)
	}
	before := count.reads
	names, err = probe.ProbeSnapshots(ctx)
	if err != nil || names != nil || count.reads != before {
		t.Fatal("probe read HEAD inside staged session")
	}
	if _, err = r.AbortOpenSession(ctx); err != nil {
		t.Fatal(err)
	}
	err = r.Clean(ctx, func(context.Context, layout.HolderID, string) error {
		before := count.reads
		names, err := probe.ProbeSnapshots(ctx)
		if err != nil || names != nil || count.reads != before {
			t.Fatal("probe read HEAD during cleaning")
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	count.absent = true
	names, err = probe.ProbeSnapshots(ctx)
	if names != nil || !errors.Is(err, layout.ErrHeadAbsent) {
		t.Fatalf("absent HEAD: %v %v", names, err)
	}
	count.absent = false
	count.err = errors.New("filer unavailable")
	names, err = probe.ProbeSnapshots(ctx)
	if names != nil || !errors.Is(err, count.err) {
		t.Fatalf("failed HEAD: %v %v", names, err)
	}
}
