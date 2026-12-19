package weed_server

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

type tailTestStream struct {
	grpc.ServerStream
	ctx    context.Context
	sent   []types.NeedleId
	onSend func()
}

func (s *tailTestStream) Context() context.Context { return s.ctx }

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
}
