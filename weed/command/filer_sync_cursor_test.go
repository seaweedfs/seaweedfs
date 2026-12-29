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
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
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
		keepSyncCursor(stop, firstSeen, tick, &storedOffsetTsNs, firstSeenTsNs, func() bool { return false }, func(tsNs int64, checkpointed bool) error {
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

// A cursor no run can read does not stop the saves.
func TestLoadSyncCursorUnreadableContent(t *testing.T) {
	name := syncCursorName(7, "/buckets")
	for _, entry := range []*filer_pb.Entry{
		{Name: name, Content: []byte(`{"ts_ns":5,"served_chunks":7}`)},
		{Name: name, Chunks: []*filer_pb.FileChunk{{FileId: "5,01abc"}}},
	} {
		address, dial := startFiler(t, &entryFilerServer{entries: map[string]*filer_pb.Entry{filer.SyncCursorDir + "/" + name: entry}})
		if cursor, err := loadSyncCursor(dial, address, nil, name); err != nil || cursor.TsNs != 0 {
			t.Fatalf("load %+v, err %v", cursor, err)
		}
	}
}

// A cursor that could not be read is not replaced before it is, or its probes
// would be lost to every later run.
func TestCursorProbesReadBeforeTheyAreReplaced(t *testing.T) {
	loadErr := errors.New("filer unavailable")
	probes := &cursorProbes{sink: &filersink.FilerSink{}, load: func() (filer.SyncCursor, error) {
		return filer.SyncCursor{ServedChunks: []string{"5,01abc"}}, loadErr
	}}
	var written [][]string
	write := func(servedChunks []string) error {
		written = append(written, servedChunks)
		return nil
	}
	if err := probes.save(write); !errors.Is(err, loadErr) || len(written) != 0 {
		t.Fatalf("saved %v over an unread cursor, err %v", written, err)
	}
	loadErr = nil
	if err := probes.save(write); err != nil {
		t.Fatalf("save: %v", err)
	}
	if len(written) != 1 || !slices.Equal(written[0], []string{"5,01abc"}) {
		t.Fatalf("saved %v, want the probes of the previous run", written)
	}
}

// Probes the cursor lacks are saved on the next tick, not after an hour: a
// reconnect starts from the cursor again.
func TestKeepSyncCursorSavesNewProbes(t *testing.T) {
	sink := &filersink.FilerSink{}
	probes := &cursorProbes{sink: sink, load: func() (filer.SyncCursor, error) {
		return filer.SyncCursor{}, filer_pb.ErrNotFound
	}}
	var stored, firstSeenTsNs atomic.Int64
	stored.Store(500)
	stop, done := make(chan struct{}), make(chan struct{})
	tick := make(chan time.Time)
	saves := make(chan []string, 16)
	failures := 0
	go func() {
		defer close(done)
		keepSyncCursor(stop, nil, tick, &stored, &firstSeenTsNs, probes.unsaved, func(int64, bool) error {
			return probes.save(func(servedChunks []string) error {
				saves <- servedChunks
				if len(servedChunks) == 2 && failures == 0 {
					failures++
					return errors.New("filer unavailable")
				}
				return nil
			})
		})
	}()
	defer func() {
		close(stop)
		<-done
	}()
	expect := func(want ...string) {
		t.Helper()
		select {
		case got := <-saves:
			if !slices.Equal(got, want) {
				t.Fatalf("saved %v, want %v", got, want)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("no cursor save, want %v", want)
		}
	}
	expect()
	sink.SeedServedChunks([]string{"5,01abc"})
	tick <- time.Now()
	expect("5,01abc")
	sink.SeedServedChunks([]string{"6,02def"})
	tick <- time.Now()
	expect("5,01abc", "6,02def")
	tick <- time.Now()
	expect("5,01abc", "6,02def")
	tick <- time.Now()
	tick <- time.Now()
	if len(saves) != 0 {
		t.Fatalf("unexpected cursor save %v", <-saves)
	}
}
