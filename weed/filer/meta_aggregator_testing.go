package filer

import (
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// TrackPeerForTesting registers a peer as if the master had announced it, but
// without starting its subscription goroutine, so loop tests can drive the
// low-watermarks by hand. Test support only.
func (ma *MetaAggregator) TrackPeerForTesting(peer pb.ServerAddress) {
	ma.peerChansLock.Lock()
	ma.peerChans[peer] = make(chan struct{})
	if peer != ma.self {
		ma.noteRemotePeerArrivalLocked()
	}
	ma.peerChansLock.Unlock()
	ma.initPeerWatermark(peer)
}

// LosePeerForTesting stands in for a tracked peer that could not be reached for so long
// that nothing waits for it any more. Test support only.
func (ma *MetaAggregator) LosePeerForTesting(peer pb.ServerAddress) {
	ma.peerWatermarksLock.Lock()
	defer ma.peerWatermarksLock.Unlock()
	ma.peerRemovedAtNs[peer] = time.Now().UnixNano() - int64(peerWatermarkRemovalGrace) - 1
	ma.dropExpiredRemovedPeersLocked()
}

// StartPeerForTesting is TrackPeerForTesting for a peer first followed from
// startFrom, as OnPeerUpdate records it. Test support only.
func (ma *MetaAggregator) StartPeerForTesting(peer pb.ServerAddress, startFrom time.Time) {
	ma.TrackPeerForTesting(peer)
	ma.peerResumeStartFrom(peer, startFrom)
}

// ReportPeerWatermarksForTesting stands in for what a peer's stream reports:
// its delivery watermark (events and idle heartbeats) and its flush
// watermark. Test support only.
func (ma *MetaAggregator) ReportPeerWatermarksForTesting(peer pb.ServerAddress, deliveredTsNs, flushedTsNs int64) {
	ma.advancePeerWatermark(peer, deliveredTsNs)
	ma.advancePeerFlushWatermark(peer, flushedTsNs)
}

// ReportPeerReplayedForTesting stands in for a claim of peer that its changes
// stamped up to tsNs are all sent, once they are replayed here. Test support only.
func (ma *MetaAggregator) ReportPeerReplayedForTesting(peer pb.ServerAddress, tsNs int64) {
	ma.peerChansLock.Lock()
	stopChan := ma.peerChans[peer]
	ma.peerChansLock.Unlock()
	ma.notePeerReplayed(peer, stopChan, tsNs)
}

// NotePeerStoreForTesting records whether a tracked peer runs on this filer's
// store, and the capabilities it reported, as its stream does once connected.
// Test support only.
func (ma *MetaAggregator) NotePeerStoreForTesting(peer pb.ServerAddress, sharesStore bool, capabilities ...string) {
	ma.peerChansLock.Lock()
	defer ma.peerChansLock.Unlock()
	ma.peerSharesStore[peer] = sharesStore
	ma.peerCapabilities[peer] = capabilities
}

// DeliverPeerEventForTesting stands in for a peer's stream that brings an event.
// Test support only.
func (ma *MetaAggregator) DeliverPeerEventForTesting(peer pb.ServerAddress, event *filer_pb.SubscribeMetadataResponse) error {
	peerTsNs := event.TsNs
	data, err := proto.Marshal(event)
	if err != nil {
		return err
	}
	if ma.SharesStore(peer) {
		_, err = ma.addPeerEvent(event, data)
	} else {
		var late bool
		if _, late, err = ma.addCopiedEvent(event, data); late {
			err = ma.filer.replay(peer, event, ma.addLateEvent)
		}
	}
	ma.advancePeerWatermark(peer, peerTsNs)
	return err
}
