package weed_server

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/pb"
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

type copyTestStream struct {
	fakeVolumeCopyStream
	lastAppendAtNs uint64
}

func (s *copyTestStream) Send(resp *volume_server_pb.VolumeCopyResponse) error {
	if resp.LastAppendAtNs > 0 {
		s.lastAppendAtNs = resp.LastAppendAtNs
	}
	return nil
}

// A vacuum leaves the records in key order, so the last one copied is not the
// newest. A tail that starts from it sends the newer ones again, and an empty
// one sent again reads as a delete.
func TestTailAfterCopyOfVacuumedVolume(t *testing.T) {
	const vid = needle.VolumeId(64)
	source := newTailTestStore(t, vid)
	writeTailTestNeedle(t, source, vid, 2, 7, []byte("oldest"))
	writeTailTestNeedle(t, source, vid, 3, 7, nil)
	newest := writeTailTestNeedle(t, source, vid, 1, 7, nil).AppendAtNs
	vacuumTailTestVolume(t, source.GetVolume(vid))

	target := newVolumeCopyTestStore(t, t.TempDir())
	vs := &VolumeServer{
		store:                         target,
		grpcDialOption:                grpc.WithTransportCredentials(insecure.NewCredentials()),
		AllowUntrustedRemoteEndpoints: true,
	}
	address := serveTailSource(t, source)
	copied := &copyTestStream{}
	if err := vs.VolumeCopy(&volume_server_pb.VolumeCopyRequest{VolumeId: uint32(vid), SourceDataNode: string(address)}, copied); err != nil {
		t.Fatalf("copy: %v", err)
	}
	if copied.lastAppendAtNs != newest {
		t.Errorf("last append time of the copy = %d, want the newest, %d", copied.lastAppendAtNs, newest)
	}
	writeTailTestNeedle(t, source, vid, 4, 7, nil)
	if err := runTailReceiver(t, target, address, vid, copied.lastAppendAtNs); err != nil {
		t.Fatalf("tail: %v", err)
	}
	for k := uint64(1); k <= 4; k++ {
		if _, err := target.ReadVolumeNeedle(vid, &needle.Needle{Id: types.Uint64ToNeedleId(k)}, nil, nil); err != nil {
			t.Errorf("key %d after the copy and the tail: %v", k, err)
		}
	}
}

type repeatedTailServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	delegate *VolumeServer
}

func (s *repeatedTailServer) VolumeTailSender(req *volume_server_pb.VolumeTailSenderRequest, stream volume_server_pb.VolumeServer_VolumeTailSenderServer) error {
	if err := s.delegate.VolumeTailSender(req, stream); err != nil {
		return err
	}
	return s.delegate.VolumeTailSender(req, stream)
}

// A sender that starts again after a vacuum repeats the empty writes the
// receiver has applied. They are not deletes.
func TestTailRepeatsEmptyWrite(t *testing.T) {
	const vid = needle.VolumeId(65)
	source := newTailTestStore(t, vid)
	writeTailTestNeedle(t, source, vid, 1, 7, nil)
	writeTailTestNeedle(t, source, vid, 2, 7, nil)
	deleteTailTestNeedle(t, source, vid, 2, 7)
	port := serveGrpc(t, func(s *grpc.Server) {
		volume_server_pb.RegisterVolumeServerServer(s, &repeatedTailServer{delegate: &VolumeServer{store: source}})
	})

	target := newTailTestStore(t, vid)
	if err := runTailReceiver(t, target, pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port)), vid, 0); err != nil {
		t.Fatalf("tail: %v", err)
	}
	read := func(k uint64) error {
		_, err := target.ReadVolumeNeedle(vid, &needle.Needle{Id: types.Uint64ToNeedleId(k)}, nil, nil)
		return err
	}
	if err := read(1); err != nil {
		t.Errorf("an empty write sent twice: %v", err)
	}
	if err := read(2); !errors.Is(err, storage.ErrorDeleted) {
		t.Errorf("an empty write and its delete, sent twice: err %v, want deleted", err)
	}
}

// changedTargetServer sends the same records again once the target has applied
// them and its volume has changed.
type changedTargetServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	source, target *storage.Store
	change         func() error
}

func (s *changedTargetServer) VolumeTailSender(req *volume_server_pb.VolumeTailSenderRequest, stream volume_server_pb.VolumeServer_VolumeTailSenderServer) error {
	vid := needle.VolumeId(req.VolumeId)
	send := func() error {
		_, err := sendNeedlesSince(stream, s.source.GetVolume(vid), 0, &storage.TailPosition{})
		return err
	}
	if err := send(); err != nil {
		return err
	}
	for {
		if _, err := s.target.ReadVolumeNeedle(vid, &needle.Needle{Id: 1}, nil, nil); err == nil {
			break
		}
		if err := stream.Context().Err(); err != nil {
			return err
		}
		time.Sleep(time.Millisecond)
	}
	if err := s.change(); err != nil {
		return err
	}
	return send()
}

// What the receiver has applied says nothing about a volume that took the
// place of the one it started with.
func TestTailFailsWhenTargetChanges(t *testing.T) {
	const vid = needle.VolumeId(66)
	for _, remount := range []bool{false, true} {
		t.Run(fmt.Sprintf("remount=%v", remount), func(t *testing.T) {
			source, target := newTailTestStore(t, vid), newTailTestStore(t, vid)
			writeTailTestNeedle(t, source, vid, 1, 7, nil)
			change := func() error {
				err := target.UnmountVolume(vid)
				if err == nil && remount {
					err = target.MountVolume(vid, nil)
				}
				return err
			}
			port := serveGrpc(t, func(s *grpc.Server) {
				volume_server_pb.RegisterVolumeServerServer(s, &changedTargetServer{source: source, target: target, change: change})
			})
			err := runTailReceiver(t, target, pb.ServerAddress(fmt.Sprintf("127.0.0.1:%d.%d", port-10000, port)), vid, 0)
			if err == nil || !strings.Contains(err.Error(), "unmounted or replaced") {
				t.Errorf("tail: err %v, want the volume was unmounted or replaced", err)
			}
		})
	}
}
