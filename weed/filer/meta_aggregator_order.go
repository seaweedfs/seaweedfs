package filer

import (
	"container/heap"
	"math"
	"slices"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

// waitingPeerEvent is an event a peer delivered that is not in the aggregated
// log yet.
type waitingPeerEvent struct {
	tsNs int64 // the position in the peer's log
	dir  string
	// target is the directory a move leads to, when that is another one.
	target string
	data   []byte
}

// waitingPeerEvents is a heap with the earliest event first.
type waitingPeerEvents []waitingPeerEvent

func (w waitingPeerEvents) Len() int           { return len(w) }
func (w waitingPeerEvents) Less(i, j int) bool { return w[i].tsNs < w[j].tsNs }
func (w waitingPeerEvents) Swap(i, j int)      { w[i], w[j] = w[j], w[i] }
func (w *waitingPeerEvents) Push(x any)        { *w = append(*w, x.(waitingPeerEvent)) }
func (w *waitingPeerEvents) Pop() any {
	old := *w
	last := old[len(old)-1]
	old[len(old)-1] = waitingPeerEvent{}
	*w = old[:len(old)-1]
	return last
}

// waitingEventsMaxAge is how old an event gets at most while it waits for the
// peers that are behind. The subscribers of the aggregated log wait no longer
// for a peer either (see peerWatermarkRemovalGrace).
const waitingEventsMaxAge = peerWatermarkRemovalGrace

// waitingEventsMaxBytes bounds the memory of the waiting events. Past it the
// earliest are appended without waiting for the peers that are behind, whose
// events then come after them. Two minutes of waiting need all of it from
// 4.5 MB/s of metadata log on.
const waitingEventsMaxBytes = aggregatedLogMaxBytes / 2

// waitingEventsBatch is how many events are appended under one hold of the
// lock. A peer that was away for a minute can have held back that many events of
// the others, and every listing needs the lock for its snapshot.
const waitingEventsBatch = 256

// addPeerEvent gives an event of a peer its place in the aggregated log and
// returns its position there. data is the event marshaled.
//
// Changes to one path are logged by its owner among the filers, and that is
// another one once a filer left or came back. The streams of the peers arrive
// side by side: after a start, each brings the last minute, and one that was
// interrupted is behind the others. Taken in the order of arrival, the delete of
// a file could end up after the create that followed it, and the subscribers
// would be left without the file. So an event waits until every peer has
// delivered everything before it. That delays no subscriber: they are not given
// an event earlier than that (see PeerLowWatermarkTsNs).
func (ma *MetaAggregator) addPeerEvent(event *filer_pb.SubscribeMetadataResponse, data []byte) (int64, error) {
	ma.peerWatermarksLock.Lock()
	defer ma.peerWatermarksLock.Unlock()
	return ma.addPeerEventLocked(event, data)
}

func (ma *MetaAggregator) addPeerEventLocked(event *filer_pb.SubscribeMetadataResponse, data []byte) (int64, error) {
	waiting := waitingPeerEvent{tsNs: event.TsNs, dir: event.Directory, data: data}
	if target := filer_pb.MetadataEventTargetDirectory(event); target != event.Directory {
		waiting.target = target
	}
	if waiting.tsNs <= ma.MetaLogBuffer.LastTsNs.Load() {
		// Too late for its place: the log is past it.
		return ma.appendPeerEvent(waiting)
	}
	heap.Push(&ma.waitingEvents, waiting)
	ma.waitingBytes += int64(len(data))
	ma.armWaitingReleaseLocked()
	return waiting.tsNs, nil
}

// addCopiedEvent is addPeerEvent for a peer with a store of its own. What was
// changed there was in no read here before the event came. If it comes after
// clients were told that they have everything up to its time, its position is one
// after what they were told (see ClaimThrough). By a position later than its time
// they would also take it for newer than what it lost against, so only what the
// store has nothing newer for is added.
func (ma *MetaAggregator) addCopiedEvent(event *filer_pb.SubscribeMetadataResponse, data []byte) (int64, error) {
	tsNs, late, err := ma.placeCopiedEvent(event, data, false)
	if !late {
		return tsNs, err
	}
	part := ma.filer.notReplaced(event)
	if part == nil {
		return event.TsNs, nil
	}
	if part != event {
		if data, err = proto.Marshal(part); err != nil {
			return 0, err
		}
	}
	tsNs, _, err = ma.placeCopiedEvent(part, data, true)
	return tsNs, err
}

// placeCopiedEvent adds the event, unless it would get a later position than its
// time and that was not allowed: then it only reports late.
func (ma *MetaAggregator) placeCopiedEvent(event *filer_pb.SubscribeMetadataResponse, data []byte, allowLate bool) (tsNs int64, late bool, err error) {
	ma.peerWatermarksLock.Lock()
	defer ma.peerWatermarksLock.Unlock()
	last := ma.MetaLogBuffer.LastTsNs.Load()
	if event.TsNs <= max(ma.claimedTsNs, last) {
		if !allowLate {
			return 0, true, nil
		}
		if last < ma.claimedTsNs {
			ma.MetaLogBuffer.LastTsNs.Store(ma.claimedTsNs)
		}
	}
	tsNs, err = ma.addPeerEventLocked(event, data)
	return tsNs, false, err
}

// appendWaitingEvents appends, in the order of their time, the waiting events
// that no peer can deliver an earlier one than, that waited long enough, or that
// take too much memory.
func (ma *MetaAggregator) appendWaitingEvents() {
	for ma.appendWaitingEventsBatch() {
	}
}

// appendWaitingEventsBatch reports whether there are more to append.
func (ma *MetaAggregator) appendWaitingEventsBatch() (more bool) {
	ma.peerWatermarksLock.Lock()
	defer ma.peerWatermarksLock.Unlock()
	through := max(lowWatermarkOf(ma.peerWatermarks), time.Now().Add(-waitingEventsMaxAge).UnixNano())
	for i := 0; len(ma.waitingEvents) > 0 && (ma.waitingEvents[0].tsNs <= through || ma.waitingBytes > waitingEventsMaxBytes); i++ {
		if i == waitingEventsBatch {
			more = true
			break
		}
		waiting := heap.Pop(&ma.waitingEvents).(waitingPeerEvent)
		ma.waitingBytes -= int64(len(waiting.data))
		if _, err := ma.appendPeerEvent(waiting); err != nil {
			glog.Errorf("failed to add data to log buffer for %s: %v", waiting.dir, err)
		}
	}
	ma.armWaitingReleaseLocked()
	ma.noteLowWatermarksLocked()
	return more
}

// armWaitingReleaseLocked has the earliest waiting event appended once it
// waited waitingEventsMaxAge, also when no peer reports anything by then.
// Caller must hold peerWatermarksLock.
func (ma *MetaAggregator) armWaitingReleaseLocked() {
	if len(ma.waitingEvents) == 0 || ma.MetaLogBuffer.IsStopping() {
		return
	}
	at := ma.waitingEvents[0].tsNs + int64(waitingEventsMaxAge)
	if ma.waitingReleaseAt != 0 && ma.waitingReleaseAt <= at {
		return
	}
	ma.waitingReleaseAt = at
	delay := time.Until(time.Unix(0, at))
	if ma.waitingReleaseTimer == nil {
		ma.waitingReleaseTimer = time.AfterFunc(delay, ma.releaseAgedWaitingEvents)
		return
	}
	ma.waitingReleaseTimer.Reset(delay)
}

func (ma *MetaAggregator) releaseAgedWaitingEvents() {
	ma.peerWatermarksLock.Lock()
	ma.waitingReleaseAt = 0
	ma.peerWatermarksLock.Unlock()
	if !ma.MetaLogBuffer.IsStopping() {
		ma.appendWaitingEvents()
	}
}

// FirstWaitingEventTsNs returns the time of the earliest event that a peer has
// delivered and that is not in MetaLogBuffer yet, or 0 when there is none.
func (ma *MetaAggregator) FirstWaitingEventTsNs() int64 {
	ma.peerWatermarksLock.Lock()
	defer ma.peerWatermarksLock.Unlock()
	if len(ma.waitingEvents) == 0 {
		return 0
	}
	return ma.waitingEvents[0].tsNs
}

// EventsSince hands on what the peers have delivered since then, as far as it is
// in memory.
func (ma *MetaAggregator) EventsSince(sinceNs int64, each func(*filer_pb.SubscribeMetadataResponse)) error {
	// The waiting events first: they move on to the log.
	ma.peerWatermarksLock.Lock()
	waiting := slices.Clone(ma.waitingEvents)
	ma.peerWatermarksLock.Unlock()
	read := func(data []byte) error {
		event := &filer_pb.SubscribeMetadataResponse{}
		if err := proto.Unmarshal(data, event); err != nil {
			return err
		}
		each(event)
		return nil
	}
	for _, event := range waiting {
		if event.tsNs < sinceNs {
			continue
		}
		if err := read(event.data); err != nil {
			return err
		}
	}
	if earliest := ma.MetaLogBuffer.GetEarliestTime(); !earliest.IsZero() {
		sinceNs = max(sinceNs, earliest.UnixNano())
	}
	from := log_buffer.NewMessagePosition(sinceNs-1, -1)
	_, _, err := ma.MetaLogBuffer.LoopProcessLogData("EventsSince", from, math.MaxInt64, func() bool { return false },
		func(logEntry *filer_pb.LogEntry) (bool, error) { return false, read(logEntry.Data) })
	return err
}

// appendPeerEvent appends an event to the aggregated log and wakes the
// subscribers of the directories it is about.
func (ma *MetaAggregator) appendPeerEvent(event waitingPeerEvent) (int64, error) {
	tsNs, err := ma.MetaLogBuffer.AddDataToBufferAndGetTs([]byte(event.dir), event.data, event.tsNs)
	if err == nil && event.target != "" {
		ma.MetaLogBuffer.NotifySubscribers([]byte(event.target))
	}
	return tsNs, err
}

// supersededEvents are those of the buckets, up to the time through.
type supersededEvents struct {
	through int64
	buckets map[string]bool
}

// DropDeadPeer has no event wait for a peer any more that can not be reached and
// whose buckets have new owners. These sent its last events in them again, so
// what it still brings of them once it is back is left out. It returns false
// while the peer answers.
func (ma *MetaAggregator) DropDeadPeer(peer pb.ServerAddress, buckets map[string]bool) bool {
	ma.peerChansLock.Lock()
	for followed := range ma.peerChans {
		if _, isUnreachable := ma.peerUnreachableSinceNs[followed]; !isUnreachable && followed.ToGrpcAddress() == peer.ToGrpcAddress() {
			ma.peerChansLock.Unlock()
			return false
		}
	}
	ma.peerWatermarksLock.Lock()
	now := time.Now().UnixNano()
	for known := range ma.peerWatermarks {
		if known.ToGrpcAddress() == peer.ToGrpcAddress() {
			ma.superseded[known] = supersededEvents{through: now, buckets: buckets}
			ma.peerRemovedAtNs[known] = now - int64(peerWatermarkRemovalGrace) - 1
		}
	}
	ma.dropExpiredRemovedPeersLocked()
	ma.peerWatermarksLock.Unlock()
	ma.peerChansLock.Unlock()
	ma.appendWaitingEvents()
	return true
}

func (ma *MetaAggregator) isSuperseded(peer pb.ServerAddress, event *filer_pb.SubscribeMetadataResponse) bool {
	ma.peerWatermarksLock.Lock()
	defer ma.peerWatermarksLock.Unlock()
	superseded, found := ma.superseded[peer]
	if !found {
		return false
	}
	if event.TsNs > superseded.through {
		delete(ma.superseded, peer)
		return false
	}
	path := filer_pb.MetadataEventSourceFullPath(event)
	if event.GetEventNotification().GetOldEntry() == nil {
		path = filer_pb.MetadataEventTargetFullPath(event)
	}
	return superseded.buckets[ma.filer.DetectBucket(util.FullPath(path))]
}
