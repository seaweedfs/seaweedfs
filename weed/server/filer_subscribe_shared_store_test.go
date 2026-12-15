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
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const testPeerFilerIdSuffix = "0000beef"

// newSharedStoreHarness is a filer, with the aggregator start gives it, on a
// store it shares with a peer. Both have flushed log files there. The peer's
// file ends after ownTail starts: three of this filer's events still in memory.
func newSharedStoreHarness(t *testing.T, start func(*subscribeHarness) *filer.MetaAggregator) (h *subscribeHarness, ownFlushed, ownTail, peerFlushed []int64) {
	h = newSubscribeHarness(t)
	h.f.UniqueFilerId = 0xabcd // testFilerIdSuffix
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
