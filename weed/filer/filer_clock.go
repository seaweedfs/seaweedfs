package filer

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// clockCheckInterval is how often a filer compares its host's clock with those of
// the others.
const clockCheckInterval = time.Minute

// logClock is the clock that a filer's log positions are on: the stamps of its
// changes, its claims, and the time it compares those of its peers with. It is
// the host's clock, unless that is far off from what most of the masters and the
// filers say. Then it goes by theirs.
//
// Stamps decide which of two changes to a path is the later one. While one filer
// stamps far ahead, what the others change after it is dropped as the older one. A
// filer that is far behind has its own changes dropped, and its claims hold back
// those of all.
type logClock struct {
	sync.Mutex
	// ask returns how far the clocks of the others are ahead of the host's, of
	// as many as answer. It is nil until this filer knows whom to ask.
	ask    func() (ahead []time.Duration, asked int)
	offset time.Duration // how far this clock is ahead of the host's
	last   clockReading
	// confirmed is when the others last said that the clock of the host is right,
	// unless it was set since.
	confirmed time.Time
}

// clockReading is what the host's clock showed, and how long this process had been
// running. The two go on together, unless the clock is set.
type clockReading struct {
	at      time.Time
	running time.Duration
}

var processStart = time.Now()

// A variable so tests can set the clock.
var readHostClock = func() clockReading {
	now := time.Now()
	return clockReading{at: now.Round(0), running: now.Sub(processStart)}
}

// stepSince returns by how much the clock was set after last.
func (r clockReading) stepSince(last clockReading) time.Duration {
	if last.at.IsZero() {
		return 0
	}
	return r.at.Sub(last.at) - (r.running - last.running)
}

func (c *logClock) now() time.Time {
	c.Lock()
	defer c.Unlock()
	host := readHostClock()
	if c.ask == nil {
		return host.at
	}
	for step := host.stepSince(c.last); step.Abs() > maxClockLead; step = host.stepSince(c.last) {
		// Either it is right now or it was before. Unless the others can tell,
		// this clock goes on as if it had not been set.
		offset, known := offsetOfMost(c.ask())
		if !known {
			offset = c.offset - step
		}
		c.setOffset(offset)
		c.confirmed = time.Time{}
		c.last, host = host, readHostClock()
	}
	c.last = host
	return host.at.Add(c.offset)
}

// due reports whether to ask the others again. While they have not confirmed the
// clock of the host, that is every time: some of them may not have answered, or be
// about to be set, too.
func (c *logClock) due() bool {
	c.Lock()
	defer c.Unlock()
	return time.Since(c.confirmed) >= clockCheckInterval
}

// check asks the others for the time, and reports whether most agree on one. Stamps
// do not wait for it.
func (c *logClock) check(ask func() (ahead []time.Duration, asked int)) bool {
	before := readHostClock()
	offset, known := offsetOfMost(ask())
	c.Lock()
	defer c.Unlock()
	c.ask = ask
	host := readHostClock()
	if known = known && host.stepSince(before).Abs() <= maxClockLead; known {
		c.setOffset(offset)
		c.last = host
		if c.offset == 0 {
			c.confirmed = time.Now()
		}
	}
	return known
}

// setOffset leaves small differences to clockLead: this clock is not to go back and
// forth.
func (c *logClock) setOffset(offset time.Duration) {
	if (offset - c.offset).Abs() <= maxClockLead/2 {
		return
	}
	if offset.Abs() <= maxClockLead {
		if c.offset != 0 {
			glog.Warningf("the clock of this host is right again, changes are stamped by it")
		}
		offset = 0
	} else {
		glog.Warningf("the clock of this host is %v off, changes are stamped by the time of most masters and filers until it is set right", -offset)
	}
	c.offset = offset
}

// offsetOfMost tells how far the time that most clocks agree on is ahead of the
// host's clock, given how far those are that answered. Most of all have to agree: a
// host with a wrong clock can be left alone with the master that runs on it.
func offsetOfMost(ahead []time.Duration, asked int) (offset time.Duration, known bool) {
	clocks := append([]time.Duration{0}, ahead...)
	slices.Sort(clocks)
	median := clocks[len(clocks)/2] // one of them, if most agree
	agree := 0
	for _, clock := range clocks {
		if (clock - median).Abs() <= maxClockLead {
			agree++
		}
	}
	return median, agree > (1+asked)/2
}

// Now is the time on the clock that this filer's log positions are on.
func (f *Filer) Now() time.Time {
	if f == nil {
		return time.Now()
	}
	return f.metaLogInflight.clock.now()
}

// StartClock asks the masters and the other filers for the time before this filer
// stamps its first change.
func (f *Filer) StartClock(self pb.ServerAddress, nodes []*master_pb.ClusterNodeUpdate) {
	var filers []pb.ServerAddress
	for _, node := range nodes {
		if filer := pb.ServerAddress(node.Address); !filer.Equals(self) {
			filers = append(filers, filer)
		}
	}
	for range 3 {
		if f.checkClock(filers) {
			break
		}
	}
	f.startedTsNs += int64(f.metaLogInflight.clock.offset)
	// Not before: the first save is a stamp, too, and so is a flush of the restored log.
	f.restoreMetaLogClock()
	f.replayUnflushedMetaLog()
	f.keepMetaLogClock(LogFlushInterval)
}

// LoopCheckClock asks them again every now and then: a clock can also run too fast
// or too slow.
func (f *Filer) LoopCheckClock(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if f.metaLogInflight.clock.due() {
				f.checkClock(f.MetaAggregator.remotePeers())
			}
		}
	}
}

func (f *Filer) checkClock(filers []pb.ServerAddress) (known bool) {
	masters := f.MasterClient.ListCachedMasters()
	return f.metaLogInflight.clock.check(func() (ahead []time.Duration, asked int) {
		return f.askForTime(masters, filers), len(masters) + len(filers)
	})
}

// askForTime returns how far the clocks of the masters and the filers are ahead of
// the host's. An answer that took longer than maxClockLead would tell too little.
func (f *Filer) askForTime(masters, filers []pb.ServerAddress) (ahead []time.Duration) {
	ctx, cancel := context.WithTimeout(context.Background(), maxClockLead)
	defer cancel()
	var wg sync.WaitGroup
	var mu sync.Mutex
	type pingFunc func(ctx context.Context, conn *grpc.ClientConn) (tsNs int64, err error)
	// It pings with one of the contexts after the other, until one is not refused.
	ask := func(server pb.ServerAddress, dialOption grpc.DialOption, ping pingFunc, contexts ...context.Context) {
		defer wg.Done()
		var asked, answered, said time.Time
		if err := pb.WithGrpcClient(ctx, false, f.UniqueFilerId, func(conn *grpc.ClientConn) (err error) {
			for _, ctx := range contexts {
				var tsNs int64
				asked = time.Now()
				tsNs, err = ping(ctx, conn)
				answered, said = time.Now(), time.Unix(0, tsNs)
				if status.Code(err) != codes.Unauthenticated {
					break
				}
			}
			return err
		}, server.ToGrpcAddress(), false, dialOption); err != nil {
			glog.V(1).Infof("ask %s for the time: %v", server, err)
			return
		}
		took := answered.Sub(asked)
		if took > maxClockLead {
			return // this process was held up after the answer had come
		}
		mu.Lock()
		defer mu.Unlock()
		ahead = append(ahead, said.Sub(asked.Add(took/2)))
	}
	wg.Add(len(masters) + len(filers))
	for _, master := range masters {
		go ask(master, f.masterGrpcDialOption(), func(ctx context.Context, conn *grpc.ClientConn) (int64, error) {
			resp, err := master_pb.NewSeaweedClient(conn).Ping(ctx, &master_pb.PingRequest{})
			return resp.GetStartTimeNs(), err
		}, ctx)
	}
	// By a clock that is far behind, the token of peerCallContext has expired.
	toFilers := []context.Context{f.peerCallContext(ctx)}
	if f.PeerPingContext != nil {
		toFilers = append(toFilers, f.PeerPingContext(ctx))
	}
	for _, filer := range filers {
		go ask(filer, f.GrpcDialOption, func(ctx context.Context, conn *grpc.ClientConn) (int64, error) {
			resp, err := filer_pb.NewSeaweedFilerClient(conn).Ping(ctx, &filer_pb.PingRequest{})
			return resp.GetStartTimeNs(), err
		}, toFilers...)
	}
	wg.Wait()
	return ahead
}

// maxClockLead is the largest lead of a peer's clock that stamps follow. A
// subscriber gets a change once the clock of every filer has passed its
// stamp, so to follow a clock that is far off would hold back all changes.
const maxClockLead = 500 * time.Millisecond

// clockLeadWindow is how long a measured lead counts at least; it counts
// twice that at most, so a clock that was set back is soon followed.
var clockLeadWindow = time.Minute

// clockLead is how far the clock of the fastest filer is ahead of this one's.
//
// The stamp of a change decides which of two changes to a path is the later one,
// here, on the peers and in the clients. With stamps from each filer's own clock,
// a change made after one on a faster filer gets a lower stamp than that one, and
// is dropped as the older. So stamps are taken this much ahead of the wall clock.
//
// The lead is measured from the delivery claims of the peers (see peerClock). A
// claim never exceeds its sender's clock, so what it shows is too little by the
// time it was under way, never too much: the most of a window is the best value.
// Claims stay on the sender's own clock, whatever its stamps are ahead by, or two
// filers would keep up each other's lead once the fast clock is set right.
type clockLead struct {
	since             time.Time // start of the current window
	current, previous int64     // the largest lead in it, and in the one before
}

// note takes a lead that was measured at now.
func (c *clockLead) note(leadNs int64, now time.Time) {
	c.roll(now)
	c.current = max(c.current, leadNs)
}

// ns is the lead at now.
func (c *clockLead) ns(now time.Time) int64 {
	c.roll(now)
	return max(c.current, c.previous)
}

// roll goes on to the window now is in, also when no claims come any more.
func (c *clockLead) roll(now time.Time) {
	switch age := now.Sub(c.since); {
	case age < 0: // this clock was set back
		c.since = now
	case age >= 2*clockLeadWindow:
		c.since, c.current, c.previous = now, 0, 0
	case age >= clockLeadWindow:
		c.since, c.current, c.previous = c.since.Add(clockLeadWindow), 0, c.current
	}
}

// peerClock follows the clock of one peer, by what a subscription to it brings.
type peerClock struct {
	peer     pb.ServerAddress
	inflight *metaLogInflight // its stamps keep up with the peer
	lead     clockLead        // of this peer alone, as its claims show it
	noted    time.Time        // the last claim, or when event last noted the lead again
	warned   time.Time
}

// claim takes a delivery claim of the peer that arrived at now.
func (p *peerClock) claim(claimTsNs int64, now time.Time) {
	p.noted = now
	leadNs := claimTsNs - now.UnixNano()
	if leadNs > int64(maxClockLead) {
		if now.Sub(p.warned) >= clockLeadWindow {
			p.warned = now
			glog.Warningf("the clock of filer %s is %v ahead, too far to follow: changes made on this filer can be dropped as older ones until the clocks are set right", p.peer, time.Duration(leadNs))
		}
		leadNs = 0 // counts as not ahead, and what it showed before runs out
	}
	p.lead.note(leadNs, now)
	p.inflight.followClock(leadNs, now)
}

// event says that an event of the peer arrived at now. A peer claims nothing
// while its stream is behind, for however long. The events show that it is still
// there, so its lead goes on to count as the last claims showed it.
func (p *peerClock) event(now time.Time) {
	if age := now.Sub(p.noted); 0 <= age && age < clockLeadWindow/2 {
		return
	}
	p.noted = now
	p.inflight.followClock(max(p.lead.current, p.lead.previous), now)
}

// KvKeyMetaLogClock keeps in the filer store how far the stamps and claims of the
// metadata log have come. They do not go back while a filer runs, and must not
// over a restart either: peers and subscribers go on after what they have read. A
// filer that starts with its clock behind would stamp its changes below that, and
// none of them would ever get these.
const KvKeyMetaLogClock = "filer.metaLog.clock.v1"

// metaLogClockKey is the key it is kept under. A local store is this filer's
// whatever its host is called when it starts again. Another store can be one that
// other filers use too. A pod that is started again often has another address,
// but still its host name.
func (f *Filer) metaLogClockKey() string {
	if f.Dlm == nil || slices.Contains(localStores, f.Store.GetName()) {
		return KvKeyMetaLogClock
	}
	return KvKeyMetaLogClock + "." + f.logWriterHost()
}

// loopKeepMetaLogClock saves it while the filer runs, for a start after a crash.
func (f *Filer) loopKeepMetaLogClock() {
	ticker := time.NewTicker(LogFlushInterval)
	defer ticker.Stop()
	for {
		select {
		case <-f.deletionQuit:
			return
		case <-ticker.C:
			f.keepMetaLogClock(LogFlushInterval)
		}
	}
}

// keptMetaLogClock is what the saves under it need.
type keptMetaLogClock struct {
	sync.Mutex      // a save must not land after a later one
	closed     bool // the last one is done
}

// keepMetaLogClock saves what is reached now, and what can be reached until the
// next save, which is not to come after the last one of 0. While the clock is
// behind, each stamp and claim is only a nanosecond after the one before.
func (f *Filer) keepMetaLogClock(untilNext time.Duration) {
	f.metaLogClock.Lock()
	defer f.metaLogClock.Unlock()
	if f.metaLogClock.closed {
		return
	}
	f.metaLogClock.closed = untilNext == 0
	reached := f.metaLogInflight.fence()
	end := reached
	if untilNext > 0 {
		end = max(reached, f.Now().Add(untilNext).UnixNano()) + int64(time.Second)
	}
	value := make([]byte, 16)
	util.Uint64toBytes(value, uint64(reached))
	util.Uint64toBytes(value[8:], uint64(end))
	key := f.metaLogClockKey()
	if err := f.Store.KvPut(context.Background(), []byte(key), value); err != nil {
		glog.Warningf("save %s: %v", key, err)
	}
}

// restoreMetaLogClock goes on from what the last run had reached if the clock is
// behind that. If it crashed and the clock is behind by less than what it can
// have reached since its last save, that cannot be told from a clock that is
// right.
func (f *Filer) restoreMetaLogClock() {
	var value []byte
	key := f.metaLogClockKey()
	if err := util.Retry("read "+key, func() (err error) {
		if value, err = f.Store.KvGet(context.Background(), []byte(key)); errors.Is(err, ErrKvNotFound) {
			return nil
		}
		return err
	}); err != nil {
		glog.Fatalf("read %s: %v", key, err) // as without the id of the store
	}
	if len(value) != 16 {
		return
	}
	reached, end := int64(util.BytesToUint64(value[:8])), int64(util.BytesToUint64(value[8:]))
	if behind := time.Duration(reached - f.Now().UnixNano()); behind > 0 {
		glog.Warningf("the clock is %v behind what this filer has already reported: changes are stamped after that until the clock has passed it", behind)
		f.metaLogInflight.delivered(end)
		f.startedTsNs = max(f.startedTsNs, end) // what the last run wrote is from before this start
	}
}
