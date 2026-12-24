package filer

import (
	"context"
	"fmt"
	"sort"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

var sharedLogTestFilerIds = []int32{0xabcd, 0xbeef}

// sharedLogTestHost is the address of the filer with id.
func sharedLogTestHost(id int32) pb.ServerAddress {
	return pb.ServerAddress(fmt.Sprintf("%08x:8888", id))
}

// newSharedLogTestFilers returns two filers on one store. Each wrote a log
// file for the minutes 12-29 to 12-31, with one event before and one after the
// half minute. written is what each logged after listingTestCursor.
func newSharedLogTestFilers(t *testing.T) (filers []*Filer, written map[int32][]int64) {
	store := newStubFilerStore()
	store.entries[string(SystemLogDir)] = &Entry{FullPath: SystemLogDir, Attr: Attr{Mode: 0755}}
	day := peerTestLogDay("2026-10-25")
	store.entries[string(day.FullPath)] = day

	byChunk := make(map[string][]*filer_pb.LogEntry)
	written = make(map[int32][]int64)
	for k, id := range sharedLogTestFilerIds {
		for minute := 29; minute <= 31; minute++ {
			fileId := fmt.Sprintf("%d,%02d", k+1, minute)
			for _, second := range []int{10 + k, 40 + k} {
				tsNs := time.Date(2026, 10, 25, 12, minute, second, 0, time.UTC).UnixNano()
				byChunk[fileId] = append(byChunk[fileId], &filer_pb.LogEntry{TsNs: tsNs})
				if tsNs > listingTestCursor.UnixNano() {
					written[id] = append(written[id], tsNs)
				}
			}
			file := &Entry{
				FullPath: util.NewFullPath(string(day.FullPath), fmt.Sprintf("12-%02d.%08x", minute, id)),
				Chunks:   []*filer_pb.FileChunk{{FileId: fileId, Size: 10, ModifiedTsNs: time.Date(2026, 10, 25, 12, minute, 59, 0, time.UTC).UnixNano()}},
				Extended: map[string][]byte{ExtLogWriterKey: []byte(sharedLogTestHost(id)), ExtLogWriterHostKey: fmt.Appendf(nil, "filer-%d:8888", k)},
			}
			store.entries[string(file.FullPath)] = file
		}
	}
	prevLoad := loadLogFileEntriesFn
	loadLogFileEntriesFn = func(_ LogChunkLocator, chunk *filer_pb.FileChunk) ([]*filer_pb.LogEntry, bool, error) {
		return byChunk[chunk.FileId], true, nil
	}
	t.Cleanup(func() { loadLogFileEntriesFn = prevLoad })

	for _, id := range sharedLogTestFilerIds {
		f := newReplayTestFiler(store)
		f.UniqueFilerId = id
		f.Dlm = lock_manager.NewDistributedLockManager(sharedLogTestHost(id))
		f.persistedLogCache = newPersistedLogCache(1 << 20)
		f.MetaAggregator = &MetaAggregator{}
		f.MetaAggregator.storeShared.Store(true)
		filers = append(filers, f)
	}
	return filers, written
}

func readPersistedLogTsNs(t *testing.T, f *Filer, ctx context.Context) (tsNs []int64) {
	t.Helper()
	start := log_buffer.NewMessagePosition(listingTestCursor.UnixNano(), -2)
	_, _, err := f.ReadPersistedLogBuffer(ctx, start, 0, func(logEntry *filer_pb.LogEntry) (bool, error) {
		tsNs = append(tsNs, logEntry.TsNs)
		return false, nil
	})
	if err != nil {
		t.Fatalf("ReadPersistedLogBuffer: %v", err)
	}
	return tsNs
}

func collectedRefNames(t *testing.T, f *Filer, ctx context.Context) []string {
	t.Helper()
	start := log_buffer.NewMessagePosition(listingTestCursor.UnixNano(), -2)
	refs, _, err := f.CollectLogFileRefs(ctx, start, 0)
	if err != nil {
		t.Fatalf("CollectLogFileRefs: %v", err)
	}
	return refNames(refs)
}

// TestLocalLogReadOnSharedStoreKeepsToOwnFiles: on a shared store the log
// directory holds every filer's files. A local read serves the filer's own,
// so a follower of both local streams gets each event once, not once per filer.
func TestLocalLogReadOnSharedStoreKeepsToOwnFiles(t *testing.T) {
	filers, written := newSharedLogTestFilers(t)
	local := WithOwnLogFiles(context.Background(), false)

	delivered := 0
	for _, f := range filers {
		got := readPersistedLogTsNs(t, f, local)
		delivered += len(got)
		if want := written[f.UniqueFilerId]; fmt.Sprint(got) != fmt.Sprint(want) {
			t.Errorf("local read on %08x delivered %d events %v, want its own %d %v", f.UniqueFilerId, len(got), got, len(want), want)
		}
		own := fmt.Sprintf("%08x", f.UniqueFilerId)
		if got, want := collectedRefNames(t, f, local), []string{"12-29." + own, "12-30." + own, "12-31." + own}; !equalStrings(got, want) {
			t.Errorf("local refs on %s = %v, want %v", own, got, want)
		}
	}
	events := len(written[sharedLogTestFilerIds[0]]) + len(written[sharedLogTestFilerIds[1]])
	if delivered != events {
		t.Errorf("the %d local streams delivered %d events for the %d written", len(filers), delivered, events)
	}
}

// TestAggregatedLogReadOnSharedStoreKeepsAllFiles: the aggregated read, and a
// local one delegated from it, still serve every filer's files.
func TestAggregatedLogReadOnSharedStoreKeepsAllFiles(t *testing.T) {
	filers, written := newSharedLogTestFilers(t)
	events := len(written[sharedLogTestFilerIds[0]]) + len(written[sharedLogTestFilerIds[1]])

	for _, ctx := range []context.Context{context.Background(), WithPeerLogFiles(context.Background())} {
		for _, f := range filers {
			if got := readPersistedLogTsNs(t, f, ctx); len(got) != events {
				t.Errorf("read on %08x delivered %d events %v, want all %d", f.UniqueFilerId, len(got), got, events)
			}
			if got := collectedRefNames(t, f, ctx); len(got) != 3*len(filers) {
				t.Errorf("refs on %08x = %v, want the 3 files of each filer", f.UniqueFilerId, got)
			}
		}
	}
}

// TestLocalLogReadAfterRestartKeepsToOwnFiles: a peer resumes the stream of a
// restarted filer where the earlier run's ended. It is owed what that run
// logged, under another id. What the other filers logged meanwhile it already
// has from their own streams, and would deliver a second time as news.
func TestLocalLogReadAfterRestartKeepsToOwnFiles(t *testing.T) {
	filers, written := newSharedLogTestFilers(t)
	f := filers[0]
	ownId, peerId := sharedLogTestFilerIds[0], sharedLogTestFilerIds[1]
	f.UniqueFilerId = 0xcafe
	f.startedTsNs = time.Date(2026, 10, 25, 12, 32, 0, 0, time.UTC).UnixNano()
	ownFiles := []string{"12-29.0000abcd", "12-30.0000abcd", "12-31.0000abcd"}
	allFiles := append([]string{"12-29.0000beef", "12-30.0000beef", "12-31.0000beef"}, ownFiles...)
	sort.Strings(allFiles)
	own, peer := sharedLogTestHost(ownId), sharedLogTestHost(peerId)
	// The host of the test has to be the one that is named as the writer's.
	nameHost := func(id int32, host string) {
		for name, entry := range f.Store.(*FilerStoreWrapper).defaultStore.(*stubFilerStore).entries {
			if getFilerId(name) == fmt.Sprintf("%08x", id) {
				entry.Extended[ExtLogWriterHostKey] = []byte(host)
			}
		}
	}
	nameHost(ownId, f.logWriterHost())

	for _, tc := range []struct {
		name          string
		followingSelf bool
		followed      map[pb.ServerAddress]bool
		wantFiles     []string
		wantEvents    int
	}{
		{"for a peer", false, map[pb.ServerAddress]bool{peer: true}, ownFiles, len(written[ownId])},
		{"for a peer, while another filer is away", false, nil, ownFiles, len(written[ownId])},
		{"for this filer", true, map[pb.ServerAddress]bool{peer: true}, ownFiles, len(written[ownId])},
		{"for this filer, after another one got a new gRPC port", true, map[pb.ServerAddress]bool{peer + ".28888": true}, ownFiles, len(written[ownId])},
		{"for this filer, after another one left", true, nil, allFiles, len(written[ownId]) + len(written[peerId])},
	} {
		for _, address := range []pb.ServerAddress{own, "10.0.0.9:8888"} {
			t.Run(tc.name+", now at "+string(address), func(t *testing.T) {
				f.Dlm.Host = address
				f.MetaAggregator.peerSharesStore = tc.followed
				ctx := WithOwnLogFiles(context.Background(), tc.followingSelf)
				if got := collectedRefNames(t, f, ctx); !equalStrings(got, tc.wantFiles) {
					t.Errorf("local refs = %v, want %v", got, tc.wantFiles)
				}
				if got := readPersistedLogTsNs(t, f, ctx); len(got) != tc.wantEvents {
					t.Errorf("local read delivered %d events %v, want %d", len(got), got, tc.wantEvents)
				}
			})
		}
	}

	nameHost(peerId, f.logWriterHost())
	f.MetaAggregator.peerSharesStore = map[pb.ServerAddress]bool{peer: true}
	if got := collectedRefNames(t, f, WithOwnLogFiles(context.Background(), false)); !equalStrings(got, ownFiles) {
		t.Errorf("local refs = %v with a followed filer on a host of the same name, want %v", got, ownFiles)
	}

	// Not followed yet, its files from before the start pass for an earlier
	// run's. One written to since then cannot be.
	f.MetaAggregator.peerSharesStore = nil
	entries := f.Store.(*FilerStoreWrapper).defaultStore.(*stubFilerStore).entries
	written31 := entries[string(util.NewFullPath(string(peerTestLogDay("2026-10-25").FullPath), "12-31.0000beef"))].GetChunks()[0]
	written31.ModifiedTsNs = f.startedTsNs + int64(time.Second)
	want := append([]string{"12-29.0000beef", "12-30.0000beef"}, ownFiles...)
	sort.Strings(want)
	if got := collectedRefNames(t, f, WithOwnLogFiles(context.Background(), false)); !equalStrings(got, want) {
		t.Errorf("local refs = %v with a filer on a host of the same name that wrote since the start, want %v", got, want)
	}

	// Nor can one named since the start, also for this filer.
	addSharedLogTestFile(t, f, peerId, f.startedTsNs+int64(70*time.Second))
	named33 := entries[string(util.NewFullPath(string(peerTestLogDay("2026-10-25").FullPath), "12-33.0000beef"))]
	named33.Extended = map[string][]byte{ExtLogWriterKey: []byte(peer), ExtLogWriterHostKey: []byte(f.logWriterHost())}
	named33.Chunks[0].ModifiedTsNs = f.startedTsNs + int64(71*time.Second)
	if got := collectedRefNames(t, f, WithOwnLogFiles(context.Background(), true)); !equalStrings(got, allFiles) {
		t.Errorf("refs for this filer = %v with a filer on a host of the same name that named a file since the start, want %v", got, allFiles)
	}
}

// TestLocalLogReadKeepsFilesFromBeforeStart: a file from before this process
// started that does not name its writer may be the earlier run's, and stays in
// the local read. One written to since then is another filer's. A peer has it
// from that one, whether or not that is known to be on the store.
func TestLocalLogReadKeepsFilesFromBeforeStart(t *testing.T) {
	filers, _ := newSharedLogTestFilers(t)
	f := filers[0]
	f.startedTsNs = time.Date(2026, 10, 25, 12, 30, 50, 0, time.UTC).UnixNano()
	for _, entry := range f.Store.(*FilerStoreWrapper).defaultStore.(*stubFilerStore).entries {
		entry.Extended = nil
	}

	forPeer := []string{"12-29.0000abcd", "12-29.0000beef", "12-30.0000abcd", "12-31.0000abcd"}
	forSelf := append([]string{"12-30.0000beef"}, forPeer...)
	sort.Strings(forSelf)
	all := append([]string{"12-31.0000beef"}, forSelf...)
	sort.Strings(all)
	for _, tc := range []struct {
		name                       string
		followingSelf, storeShared bool
		want                       []string
	}{
		{"for a peer", false, true, forPeer},
		{"for a peer, with no other filer known on the store", false, false, forPeer},
		{"for this filer", true, true, forSelf},
		{"for this filer, with no other filer known on the store", true, false, all},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f.MetaAggregator.storeShared.Store(tc.storeShared)
			if got := collectedRefNames(t, f, WithOwnLogFiles(context.Background(), tc.followingSelf)); !equalStrings(got, tc.want) {
				t.Fatalf("local refs = %v, want %v", got, tc.want)
			}
		})
	}
}

// TestLocalLogReadOnOwnStoreKeepsAllFiles: a store no peer shares holds only
// this filer's files, under whatever ids its runs had.
func TestLocalLogReadOnOwnStoreKeepsAllFiles(t *testing.T) {
	filers, _ := newSharedLogTestFilers(t)
	f := filers[0]
	f.MetaAggregator.storeShared.Store(false)

	if got := collectedRefNames(t, f, WithOwnLogFiles(context.Background(), false)); len(got) != 3*len(filers) {
		t.Fatalf("local refs = %v, want all %d files", got, 3*len(filers))
	}
	f.MetaAggregator = nil
	if got := collectedRefNames(t, f, WithOwnLogFiles(context.Background(), false)); len(got) != 3*len(filers) {
		t.Fatalf("local refs without an aggregator = %v, want all %d files", got, 3*len(filers))
	}
}

// addSharedLogTestFile adds a log file holding one event at tsNs, named for
// its minute and the filer with id.
func addSharedLogTestFile(t *testing.T, f *Filer, id int32, tsNs int64) {
	t.Helper()
	store := f.Store.(*FilerStoreWrapper).defaultStore.(*stubFilerStore)
	ts := time.Unix(0, tsNs).UTC()
	day := peerTestLogDay(ts.Format("2006-01-02"))
	store.entries[string(day.FullPath)] = day
	fileId := fmt.Sprintf("9,%d", tsNs)
	file := &Entry{
		FullPath: util.NewFullPath(string(day.FullPath), fmt.Sprintf("%s.%08x", ts.Format("15-04"), id)),
		Chunks:   []*filer_pb.FileChunk{{FileId: fileId, Size: 10}},
	}
	store.entries[string(file.FullPath)] = file
	prevLoad := loadLogFileEntriesFn
	loadLogFileEntriesFn = func(mc LogChunkLocator, chunk *filer_pb.FileChunk) ([]*filer_pb.LogEntry, bool, error) {
		if chunk.FileId == fileId {
			return []*filer_pb.LogEntry{{TsNs: tsNs}}, true, nil
		}
		return prevLoad(mc, chunk)
	}
	t.Cleanup(func() { loadLogFileEntriesFn = prevLoad })
}

// TestLocalLogReadCrossesADayOfOtherFilersFiles: a day that holds only the
// files a local read skips must not end the read before the days after it.
func TestLocalLogReadCrossesADayOfOtherFilersFiles(t *testing.T) {
	filers, _ := newSharedLogTestFilers(t)
	f := filers[0]
	store := f.Store.(*FilerStoreWrapper).defaultStore.(*stubFilerStore)
	for minute := 29; minute <= 31; minute++ {
		delete(store.entries, fmt.Sprintf("%s/2026-10-25/12-%02d.%08x", SystemLogDir, minute, f.UniqueFilerId))
	}
	nextDayTsNs := time.Date(2026, 10, 26, 0, 5, 10, 0, time.UTC).UnixNano()
	addSharedLogTestFile(t, f, f.UniqueFilerId, nextDayTsNs)

	if got := readPersistedLogTsNs(t, f, WithOwnLogFiles(context.Background(), false)); fmt.Sprint(got) != fmt.Sprint([]int64{nextDayTsNs}) {
		t.Fatalf("local read delivered %v, want the next day's own event %d", got, nextDayTsNs)
	}
}

// TestLogReadKeepsAFilerPastADayItWroteNothing: a filer that wrote no log file
// one day while another did still has its files of the days after read.
func TestLogReadKeepsAFilerPastADayItWroteNothing(t *testing.T) {
	filers, written := newSharedLogTestFilers(t)
	f := filers[0]
	want := append(append([]int64(nil), written[sharedLogTestFilerIds[0]]...), written[sharedLogTestFilerIds[1]]...)
	otherTsNs := time.Date(2026, 10, 26, 0, 5, 10, 0, time.UTC).UnixNano()
	ownTsNs := time.Date(2026, 10, 27, 0, 5, 10, 0, time.UTC).UnixNano()
	addSharedLogTestFile(t, f, sharedLogTestFilerIds[1], otherTsNs)
	addSharedLogTestFile(t, f, sharedLogTestFilerIds[0], ownTsNs)
	want = append(want, otherTsNs, ownTsNs)
	sort.Slice(want, func(i, j int) bool { return want[i] < want[j] })

	if got := readPersistedLogTsNs(t, f, context.Background()); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("read delivered %v, want %v", got, want)
	}
}
