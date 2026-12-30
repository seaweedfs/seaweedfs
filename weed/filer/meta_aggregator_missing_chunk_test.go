package filer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// loggedPeer is a filer on the same store with one event, in a log file on disk.
// It hands the chunk of that file to a subscriber that reads chunks itself, and
// the event to one that does not.
type loggedPeer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	event     *filer_pb.SubscribeMetadataResponse
	lookupErr error
	asked     []*filer_pb.SubscribeMetadataRequest
}

func (p *loggedPeer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{}, nil
}

func (p *loggedPeer) LookupVolume(context.Context, *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return nil, p.lookupErr
}

func (p *loggedPeer) SubscribeLocalMetadata(req *filer_pb.SubscribeMetadataRequest, stream filer_pb.SeaweedFiler_SubscribeLocalMetadataServer) error {
	p.asked = append(p.asked, req)
	backlog := []*filer_pb.SubscribeMetadataResponse{p.event, {TsNs: time.Now().UnixNano()}}
	if req.ClientSupportsMetadataChunks {
		backlog = []*filer_pb.SubscribeMetadataResponse{
			{LogFileRefs: []*filer_pb.LogFileChunkRef{{
				FilerId:  "f0",
				FileTsNs: p.event.TsNs,
				Chunks:   []*filer_pb.FileChunk{{FileId: "7,01637037d6", Size: 8}},
			}}},
			{EventNotification: &filer_pb.EventNotification{}, TsNs: p.event.TsNs},
		}
	}
	for _, resp := range backlog {
		if err := stream.Send(resp); err != nil {
			return err
		}
	}
	return nil
}

// A chunk of a peer's log is missing until its volume server has reported to the
// master. The peer is asked for the events then, so that none is skipped. It is
// not for a chunk that cannot be looked up for another reason.
func TestPeerDecodesItsLogWhenAChunkIsMissing(t *testing.T) {
	for name, test := range map[string]struct {
		lookupErr error
		decodes   bool
	}{
		"the master does not know the volume": {errors.New("volume 7 not found"), true},
		"the master gave no answer":           {errors.Join(fmt.Errorf("provider lookup failed: %w: no master", pb.ErrLookupUnanswered), errors.New("volume 7 not found")), true},
		"the lookup is refused":               {errors.New("wrong signature"), false},
	} {
		t.Run(name, func(t *testing.T) {
			since := time.Now().Add(-time.Minute).UnixNano()
			peer := &loggedPeer{event: deleteEvent("/dir", "file", since+1), lookupErr: test.lookupErr}
			address := serveTestPeer(t, peer)
			ma := newOrderTestAggregator(t, address)
			ma.filer = newReplayTestFiler(newStubFilerStore())
			_, err := ma.doSubscribeToOneFiler(ma.filer, "self:8888", address, since, make(chan struct{}))

			if !test.decodes {
				if !errors.Is(err, pb.ErrLogFileRead) || len(peer.asked) != 1 {
					t.Fatalf("asked the peer %d times, the last one ended with %v", len(peer.asked), err)
				}
				return
			}
			if err != nil {
				t.Fatalf("subscribe: %v", err)
			}
			if len(peer.asked) != 2 || !peer.asked[0].ClientSupportsMetadataChunks || peer.asked[1].ClientSupportsMetadataChunks {
				t.Fatalf("asked the peer for %v, want its log chunks and then its events", peer.asked)
			}
			if peer.asked[1].SinceNs != since || peer.asked[1].ClientEpoch <= peer.asked[0].ClientEpoch {
				t.Fatalf("asked for the events with %v, after %v", peer.asked[1], peer.asked[0])
			}
			expectAppended(t, ma, "after the peer decoded its log", since+1)
		})
	}
}
