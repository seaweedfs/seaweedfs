package storage

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"testing"
)

// segmentRemote reads HEAD one segment at a time (ChunkSegmentReader), in
// segments of seg chunks, counting the segments it hands out and every
// whole read (GetHead) made through it.
type segmentRemote struct {
	*fakeChunkRemote
	seg                  uint64
	segments, wholeReads int
}

func (r *segmentRemote) GetHead(ctx context.Context) (chunkHead, error) {
	r.wholeReads++
	return r.fakeChunkRemote.GetHead(ctx)
}

func (r *segmentRemote) EachSegment(ctx context.Context, fn func(first, end uint64, refs map[uint64]ChunkRef) error) (ChunkHead, error) {
	h, err := r.fakeChunkRemote.GetHead(ctx) // the remote's own read: the layer sees segments
	if err != nil {
		return chunkHead{}, err
	}
	shards := map[uint64]map[uint64]chunkRef{}
	for idx, ref := range h.Chunks {
		sh := idx / r.seg
		if shards[sh] == nil {
			shards[sh] = map[uint64]chunkRef{}
		}
		shards[sh][idx] = ref
	}
	order := make([]uint64, 0, len(shards))
	for sh := range shards {
		order = append(order, sh)
	}
	sort.Slice(order, func(i, j int) bool { return order[i] < order[j] })
	for _, sh := range order {
		r.segments++
		if err := fn(sh*r.seg, (sh+1)*r.seg, shards[sh]); err != nil {
			return chunkHead{}, err
		}
	}
	h.Chunks = nil
	return h, nil
}

// On the v1.1 format a layer attaches to a remote that reads HEAD by segment
// one segment at a time: no whole read of HEAD, no flat map kept, and the
// ref table names exactly HEAD's chunks. A segment naming a chunk beyond
// the volume is refused (a malformed HEAD), as the whole read's install
// cannot tell.
func TestV11AttachReadsHeadOneSegmentAtATime(t *testing.T) {
	withV11Format(t)
	head := func(extra bool) chunkHead {
		h := chunkHead{Gen: 3, Epoch: 1, Holder: "old", RemoteLSN: 0, Chunks: map[uint64]chunkRef{}}
		for i := uint64(0); i < 16; i += 2 { // every other chunk of the 16-chunk store
			h.Chunks[i] = chunkRef{Key: fmt.Sprintf("c%d", i), Encoding: "full"}
		}
		if extra {
			h.Chunks[17] = chunkRef{Key: "beyond", Encoding: "full"}
		}
		return h
	}
	attach := func(t *testing.T, h chunkHead) (*segmentRemote, *chunkLayerImpl, error) {
		s, _ := v11Store(t)
		f := newFakeChunkRemote()
		f.head = h
		r := &segmentRemote{fakeChunkRemote: f, seg: 4}
		cfg := ctConfig(1)
		cfg.Bitmap, cfg.Epoch, cfg.FreshFromHead = nil, 2, true
		l, err := attachChunkLayer(s, r, cfg)
		if err != nil {
			return r, nil, err
		}
		t.Cleanup(func() { _ = l.Close() })
		return r, l.(*chunkLayerImpl), nil
	}
	r, l, err := attach(t, head(false))
	if err != nil {
		t.Fatal(err)
	}
	l.stMu.Lock()
	flat, whole := l.head.Chunks, l.wholeHeadLocked()
	l.stMu.Unlock()
	if r.wholeReads != 0 || r.segments != 4 {
		t.Fatalf("attach read HEAD whole %d times and %d segments, want none and 4", r.wholeReads, r.segments)
	}
	if flat != nil {
		t.Fatalf("the attached layer keeps a flat map of %d chunks", len(flat))
	}
	if want := head(false).Chunks; !reflect.DeepEqual(whole.Chunks, want) {
		t.Fatalf("the ref table names %d chunks, HEAD %d", len(whole.Chunks), len(want))
	}
	if _, _, err := attach(t, head(true)); err == nil {
		t.Fatal("a segment naming a chunk beyond the volume was attached")
	}
}
