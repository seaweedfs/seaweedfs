package weed_server

import (
	"context"
	"errors"
	"slices"
	"testing"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

type tailTestStream struct {
	grpc.ServerStream
	ctx       context.Context
	sent      []types.NeedleId
	onContext func() // after a record's header is read, before its body
	onSend    func()
}

func (s *tailTestStream) Context() context.Context {
	if s.onContext != nil {
		s.onContext()
	}
	return s.ctx
}

func (s *tailTestStream) Send(resp *volume_server_pb.VolumeTailSenderResponse) error {
	if len(resp.NeedleHeader) > 0 {
		n := new(needle.Needle)
		n.ParseNeedleHeader(resp.NeedleHeader)
		s.sent = append(s.sent, n.Id)
	}
	if s.onSend != nil {
		s.onSend()
	}
	return nil
}

func vacuumTailTestVolume(t *testing.T, v *storage.Volume) {
	t.Helper()
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit: %v", err)
	}
}

func TestTailStopsWhenReceiverLeft(t *testing.T) {
	const vid = needle.VolumeId(62)
	store := newTailTestStore(t, vid)
	v := store.GetVolume(vid)
	latest := writeTailTestNeedle(t, store, vid, 1, 7, []byte("has")).AppendAtNs
	vacuumTailTestVolume(t, v)

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	stream := &tailTestStream{ctx: ctx}
	if _, err := sendNeedlesSince(stream, v, latest, &storage.TailPosition{}); !errors.Is(err, context.Canceled) {
		t.Errorf("a pass that skips every record: err %v, want canceled", err)
	}

	stream.ctx, cancel = context.WithCancel(context.Background())
	stream.onSend = func() {
		cancel()
		vacuumTailTestVolume(t, v)
	}
	if _, err := sendNeedlesSince(stream, v, 0, &storage.TailPosition{}); !errors.Is(err, context.Canceled) {
		t.Errorf("a pass cut short by a vacuum: err %v, want canceled", err)
	}
}

func TestTailVacuumedDuringPass(t *testing.T) {
	const vid = needle.VolumeId(63)
	store := newTailTestStore(t, vid)
	v := store.GetVolume(vid)
	since := writeTailTestNeedle(t, store, vid, 1, 7, []byte("has")).AppendAtNs
	for k := uint64(2); k <= 4; k++ {
		writeTailTestNeedle(t, store, vid, k, 7, []byte("lacks"))
	}

	stream := &tailTestStream{ctx: context.Background()}
	var position storage.TailPosition
	pass := func(step string, wantSentAny bool, want ...types.NeedleId) {
		t.Helper()
		stream.sent = nil
		sentAny, err := sendNeedlesSince(stream, v, since, &position)
		if err != nil || sentAny != wantSentAny || !slices.Equal(stream.sent, want) {
			t.Fatalf("%s: sent %v, sentAny %v, err %v, want %v, %v", step, stream.sent, sentAny, err, want, wantSentAny)
		}
	}
	stream.onContext = func() {
		stream.onContext = nil
		vacuumTailTestVolume(t, v)
	}
	pass("a vacuum between a header and its body", true)
	stream.onSend = func() {
		stream.onSend = nil
		vacuumTailTestVolume(t, v)
	}
	pass("a vacuum after the first record", true, 2)
	pass("the pass after them", true, 2, 3, 4)
	pass("nothing new", false)

	writeTailTestNeedle(t, store, vid, 5, 7, []byte("lacks"))
	deleteTailTestNeedle(t, store, vid, 3, 7)
	stream.onSend = func() {
		stream.onSend = nil
		vacuumTailTestVolume(t, v)
	}
	if _, err := sendNeedlesSince(stream, v, since, &position); err == nil {
		t.Error("a vacuum dropped a delete the pass had not sent, and the pass did not fail")
	}
}
