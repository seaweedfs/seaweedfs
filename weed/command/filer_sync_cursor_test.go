package command

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type cursorSave struct {
	tsNs         int64
	checkpointed bool
}

func startKeepSyncCursor(t *testing.T, stored int64, failures int) (firstSeenTsNs *atomic.Int64, firstSeen chan struct{}, tick chan time.Time, saves chan cursorSave) {
	var storedOffsetTsNs atomic.Int64
	storedOffsetTsNs.Store(stored)
	firstSeenTsNs = &atomic.Int64{}
	firstSeen = make(chan struct{})
	tick = make(chan time.Time)
	saves = make(chan cursorSave, 16)
	stop := make(chan struct{})
	done := make(chan struct{})
	t.Cleanup(func() {
		close(stop)
		<-done
	})
	go func() {
		defer close(done)
		keepSyncCursor(stop, firstSeen, tick, &storedOffsetTsNs, firstSeenTsNs, func(tsNs int64, checkpointed bool) error {
			saves <- cursorSave{tsNs, checkpointed}
			if failures > 0 {
				failures--
				return errors.New("filer unavailable")
			}
			return nil
		})
	}()
	return
}

func expectCursorSave(t *testing.T, saves chan cursorSave, want cursorSave) {
	t.Helper()
	select {
	case got := <-saves:
		if got != want {
			t.Fatalf("saved %+v, want %+v", got, want)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("no cursor save, want %+v", want)
	}
}

func expectNoCursorSave(t *testing.T, saves chan cursorSave) {
	t.Helper()
	select {
	case got := <-saves:
		t.Fatalf("unexpected cursor save %+v", got)
	default:
	}
}

func TestKeepSyncCursorSavesOnFirstEvent(t *testing.T) {
	firstSeenTsNs, firstSeen, tick, saves := startKeepSyncCursor(t, 0, 0)
	tick <- time.Now()
	expectNoCursorSave(t, saves)

	firstSeenTsNs.Store(100)
	close(firstSeen)
	expectCursorSave(t, saves, cursorSave{99, false})

	tick <- time.Now()
	tick <- time.Now()
	expectNoCursorSave(t, saves)
}

func TestKeepSyncCursorRetriesFailedSave(t *testing.T) {
	_, _, tick, saves := startKeepSyncCursor(t, 500, 2)
	expectCursorSave(t, saves, cursorSave{500, true})
	tick <- time.Now()
	expectCursorSave(t, saves, cursorSave{500, true})
	tick <- time.Now()
	expectCursorSave(t, saves, cursorSave{500, true})

	tick <- time.Now()
	tick <- time.Now()
	expectNoCursorSave(t, saves)
}

// entryFilerServer keeps the entries SaveInsideFiler writes, so that
// ReadInsideFiler reads them back.
type entryFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
}

func (s *entryFilerServer) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.entries[req.Directory+"/"+req.Name]}, nil
}

func (s *entryFilerServer) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[req.Directory+"/"+req.Entry.Name] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (s *entryFilerServer) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.entries[req.Directory+"/"+req.Entry.Name] = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

// The next run of the sync reads back the chunks the source served, its probes
// until it serves some itself.
func TestSyncCursorKeepsServedChunksForTheNextRun(t *testing.T) {
	address, dial := startFiler(t, &entryFilerServer{entries: map[string]*filer_pb.Entry{}})
	name := syncCursorName(7, "/buckets")

	if _, err := loadSyncCursor(dial, address, nil, name); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Fatalf("a sync that never ran has no cursor, got %v", err)
	}
	for _, served := range [][]string{{"5,01abc", "3,02def"}, {"6,04aaa"}} {
		if err := saveSyncCursor(dial, address, nil, name, filer.SyncCursor{TsNs: 100, ServedChunks: served}); err != nil {
			t.Fatalf("save: %v", err)
		}
		got, err := loadSyncCursor(dial, address, nil, name)
		if err != nil {
			t.Fatalf("load: %v", err)
		}
		if got.TsNs != 100 || !slices.Equal(got.ServedChunks, served) {
			t.Fatalf("read back %+v, want the served chunks %v", got, served)
		}
	}
}
