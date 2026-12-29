package weed_server

// End-to-end tests for the local stream of a filer on a shared store, where
// the log directory holds the files of every filer.

import (
	"context"
	"fmt"
	"io"
	"sort"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const testPeerFilerIdSuffix = "0000beef"

// newSharedStoreHarness is a filer, with the aggregator start gives it, on a
// store it shares with a peer. Both have flushed log files there. The peer's
// file ends after ownTail starts: three of this filer's events still in memory.
func newSharedStoreHarness(t *testing.T, start func(*subscribeHarness) *filer.MetaAggregator) (h *subscribeHarness, ownFlushed, ownTail, peerFlushed []int64) {
	h = newSubscribeHarness(t)
	h.f.Dlm.Host = testSelfAddress
	start(h)
	h.f.ShareStoreForTesting(h.base - int64(time.Hour))

	ts := func(i int) int64 { return h.base + int64(i)*int64(time.Millisecond) }
	for i := 0; i < 6; i++ {
		ownFlushed = append(ownFlushed, ts(i))
		h.append(ts(i))
		if i%3 == 2 {
			h.f.LocalMetaLogBuffer.ForceFlush()
		}
	}
	waitForFlushedFiles(t, h, ts(5))
	for i := 6; i < 9; i++ {
		ownTail = append(ownTail, ts(i))
		h.append(ts(i))
	}

	var peerLog []byte
	for i := 0; i < 8; i++ {
		tsNs := ts(i) + int64(500*time.Microsecond)
		peerFlushed = append(peerFlushed, tsNs)
		data, err := proto.Marshal(testEvent(tsNs, fmt.Sprintf("peer-%d", tsNs)))
		if err != nil {
			t.Fatalf("marshal: %v", err)
		}
		size := make([]byte, 4)
		util.Uint32toBytes(size, uint32(len(data)))
		peerLog = append(append(peerLog, size...), data...)
	}
	h.appendLogFile(testPeerFilerIdSuffix, time.Unix(0, h.base), peerLog)
	return h, ownFlushed, ownTail, peerFlushed
}

// TestSubscribeLoop_SharedStoreLocalStreamServesOwnLog: the local stream
// serves what its filer logged, from disk and then memory, each event once.
// The peer's files are its own local stream's to serve; reading them here
// also moved the cursor past this filer's events still in memory.
func TestSubscribeLoop_SharedStoreLocalStreamServesOwnLog(t *testing.T) {
	h, ownFlushed, ownTail, peerFlushed := newSharedStoreHarness(t, (*subscribeHarness).startAggregator)

	own := append(append([]int64(nil), ownFlushed...), ownTail...)
	r := h.subscribe(0, nil)
	waitForEvents(t, r, own, 5*time.Second)
	live := h.base + int64(time.Second)
	h.append(live)
	waitForEvents(t, r, append(own, live), 5*time.Second)

	// The aggregated stream reads the same store and still serves both logs.
	all := append(append([]int64(nil), ownFlushed...), peerFlushed...)
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	waitForEvents(t, h.subscribeAggregated(0), all, 5*time.Second)
}

// TestSubscribeLoop_SharedStoreRestartedFilerServesOwnLog: after a restart the
// local stream serves what this filer's earlier run logged, and no file of a
// peer from before the start. Only this filer itself, following its own stream,
// still gets the files of a peer that has left: no other stream carries them.
func TestSubscribeLoop_SharedStoreRestartedFilerServesOwnLog(t *testing.T) {
	h, ownFlushed, ownTail, peerFlushed := newSharedStoreHarness(t, (*subscribeHarness).startAggregator)
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, ownTail[len(ownTail)-1])
	h.f.UniqueFilerId = 0xcafe
	h.f.ShareStoreForTesting(time.Now().UnixNano())

	own := append(append([]int64(nil), ownFlushed...), ownTail...)
	all := append(append([]int64(nil), own...), peerFlushed...)
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	follower := func(clientId int32, epoch int64) func(*filer_pb.SubscribeMetadataRequest) {
		return func(req *filer_pb.SubscribeMetadataRequest) { req.ClientId, req.ClientEpoch = clientId, epoch }
	}
	waitForEvents(t, h.subscribe(0, follower(0xbeef, 1)), own, 5*time.Second)
	waitForEvents(t, h.subscribe(0, follower(h.f.UniqueFilerId, 1)), own, 5*time.Second)

	h.f.MetaAggregator.OnPeerUpdate(&master_pb.ClusterNodeUpdate{Address: string(testPeerAddress)}, time.Now())
	waitForEvents(t, h.subscribe(0, follower(0xbeef, 2)), own, 5*time.Second)
	waitForEvents(t, h.subscribe(0, follower(h.f.UniqueFilerId, 2)), all, 5*time.Second)
}

// TestSubscribeLoop_SharedStoreDelegatedStreamServesEveryLog: once the peer
// has left, SubscribeMetadata delegates to the local loop. That stream stands
// in for the aggregated one, so it still reads the peer's files.
func TestSubscribeLoop_SharedStoreDelegatedStreamServesEveryLog(t *testing.T) {
	h, ownFlushed, ownTail, peerFlushed := newSharedStoreHarness(t, (*subscribeHarness).startAggregatorWithoutPeers)
	if h.f.MetaAggregator.HasRemotePeers() {
		t.Fatal("test setup: the peer must have left, so that SubscribeMetadata delegates")
	}
	// The tail is flushed too: the disk pass ends at the peer's last event,
	// which is past where the tail starts in memory.
	h.f.LocalMetaLogBuffer.ForceFlush()
	waitForFlushedFiles(t, h, ownTail[len(ownTail)-1])

	all := append(append(append([]int64(nil), ownFlushed...), peerFlushed...), ownTail...)
	sort.Slice(all, func(i, j int) bool { return all[i] < all[j] })
	waitForEvents(t, h.subscribeAggregated(0), all, 5*time.Second)
}

// TestSubscribeLoop_SharedStoreLocalRefsAreOwnFiles: the same for a chunk
// subscriber, which is how a peer's aggregator follows the stream.
func TestSubscribeLoop_SharedStoreLocalRefsAreOwnFiles(t *testing.T) {
	h, ownFlushed, ownTail, _ := newSharedStoreHarness(t, (*subscribeHarness).startAggregator)

	r := h.subscribe(0, func(req *filer_pb.SubscribeMetadataRequest) { req.ClientSupportsMetadataChunks = true })

	// The refs, the marker that ends them, then the tail inline.
	var refs []*filer_pb.LogFileChunkRef
	var inline []int64
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		msgs := r.stream.snapshot()
		refs = refs[:0]
		for _, m := range msgs {
			refs = append(refs, m.LogFileRefs...)
		}
		if inline = eventTimestamps(msgs); len(inline) >= len(ownTail) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	for _, ref := range refs {
		if ref.FilerId != testFilerIdSuffix {
			t.Errorf("local stream shipped the %v log file of filer %s", time.Unix(0, ref.FileTsNs).UTC().Format("15-04"), ref.FilerId)
		}
	}

	// Apply the refs the way the peer's aggregator does.
	var applied []int64
	_, err := pb.ReadLogFileRefs(context.Background(), refs,
		func(chunks []*filer_pb.FileChunk) (io.ReadCloser, error) {
			return &chunkStreamReader{vol: h.vol, chunks: chunks}, nil
		},
		0, 0, pb.PathFilter{},
		func(resp *filer_pb.SubscribeMetadataResponse) error {
			applied = append(applied, resp.TsNs)
			return nil
		}, nil)
	if err != nil {
		t.Fatalf("client replay: %v", err)
	}
	if fmt.Sprint(applied) != fmt.Sprint(ownFlushed) {
		t.Errorf("follower applied %d events from the refs %v, want the filer's own %d %v", len(applied), applied, len(ownFlushed), ownFlushed)
	}
	if fmt.Sprint(inline) != fmt.Sprint(ownTail) {
		t.Errorf("follower got %v after the refs, want the filer's unflushed %v", inline, ownTail)
	}
}

// TestSubscribeLoop_FirstEventsAfterAStartReachAPeer: when a filer has just
// started, a peer can write a log file that ends after events of this filer that
// are only in memory. The local stream must not go on from there, nor carry that
// file: the later events must not come before the earlier ones, and whoever
// follows this filer has them from the one that wrote the file.
func TestSubscribeLoop_FirstEventsAfterAStartReachAPeer(t *testing.T) {
	for _, tc := range []struct {
		name               string
		storeShared, named bool
	}{
		{"the peer is not known to share the store yet", false, true},
		{"the file names no writer", true, false},
		{"the file names a filer on the store", true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newSubscribeHarness(t)
			h.startAggregator()
			minute := time.Unix(0, h.base).Truncate(time.Minute).UnixNano()
			at := func(second int) int64 { return minute + int64(second)*int64(time.Second) }
			h.f.ShareStoreForTesting(at(10))
			if !tc.storeShared {
				h.f.MetaAggregator = nil
				h.startAggregator()
			}

			var peerLog []byte
			for second := range 20 {
				data, err := proto.Marshal(testEvent(at(second)+1, "peer"))
				if err != nil {
					t.Fatalf("marshal: %v", err)
				}
				size := make([]byte, 4)
				util.Uint32toBytes(size, uint32(len(data)))
				peerLog = append(append(peerLog, size...), data...)
			}
			h.appendLogFile(testPeerFilerIdSuffix, time.Unix(0, at(0)), peerLog)
			if !tc.named {
				path := util.FullPath(filer.SystemLogDir + time.Unix(0, at(0)).UTC().Format("/2006-01-02/15-04.") + testPeerFilerIdSuffix)
				entry, err := h.f.FindEntry(context.Background(), path)
				if err != nil {
					t.Fatalf("find %s: %v", path, err)
				}
				entry.Extended = nil
				if err := h.f.Store.UpdateEntry(context.Background(), entry); err != nil {
					t.Fatalf("update %s: %v", path, err)
				}
			}
			own := []int64{at(11), at(12), at(18), at(25)}
			for _, tsNs := range own {
				h.append(tsNs)
			}

			for _, follower := range []struct {
				name     string
				clientId int32
				chunks   bool
			}{
				{"a peer", 0xbeef, true},
				{"a peer that does not read chunks", 0xbeef + 1, false},
				{"this filer", h.f.UniqueFilerId, true},
			} {
				t.Run(follower.name, func(t *testing.T) {
					r := h.subscribe(at(5), func(req *filer_pb.SubscribeMetadataRequest) {
						req.ClientId, req.ClientSupportsMetadataChunks = follower.clientId, follower.chunks
					})
					waitForEvents(t, r, own, 5*time.Second)
					for _, msg := range r.stream.snapshot() {
						if len(msg.LogFileRefs) > 0 {
							t.Fatalf("got the log file of another filer: %v", msg.LogFileRefs)
						}
					}
				})
			}
		})
	}
}

// A peer's next-day directory says nothing about this filer's unflushed
// events before midnight. A bounded local stream must deliver them before
// returning, even if there is nothing for this filer on disk.
func TestSubscribeLoop_PeerNextDayDoesNotSkipLocalTail(t *testing.T) {
	h := newSubscribeHarness(t)
	h.f.Dlm.Host = testSelfAddress
	h.startAggregator()
	since := time.Date(2026, 3, 8, 0, 0, 0, 0, time.UTC)
	h.f.ShareStoreForTesting(since.UnixNano() - 1)
	midnight := since.Add(24 * time.Hour)
	own := midnight.Add(-time.Second).UnixNano()
	h.blockFlushes()
	h.append(own)

	data, err := proto.Marshal(testEvent(midnight.UnixNano(), "peer"))
	if err != nil {
		t.Fatal(err)
	}
	size := make([]byte, 4)
	util.Uint32toBytes(size, uint32(len(data)))
	h.appendLogFile(testPeerFilerIdSuffix, midnight, append(size, data...))

	for i, chunks := range []bool{false, true} {
		r := h.subscribe(since.UnixNano(), func(req *filer_pb.SubscribeMetadataRequest) {
			req.ClientEpoch = int64(i + 1)
			req.ClientSupportsMetadataChunks = chunks
			req.UntilNs = midnight.Add(time.Second).UnixNano()
		})
		select {
		case err := <-r.done:
			if err != nil {
				t.Fatalf("chunks=%v: %v", chunks, err)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("chunks=%v: bounded subscription did not terminate", chunks)
		}
		if got := eventTimestamps(r.stream.snapshot()); len(got) != 1 || got[0] != own {
			t.Errorf("chunks=%v: delivered %v, want [%d]", chunks, got, own)
		}
	}
}
