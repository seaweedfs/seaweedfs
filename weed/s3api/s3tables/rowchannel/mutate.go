package rowchannel

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

const (
	lockOwner = "s3tables.ingest"
	// lockWait bounds how long a mutation waits for another holder of the
	// table lock, such as a worker committing.
	lockWait = time.Minute
	// mutationAttempts bounds the rereads of one channel mutation.
	mutationAttempts = 16
	retryPause       = 200 * time.Millisecond
	// lockContendedPause is the first pause after another holder answers
	// for the table lock; it doubles up to the lock client's fixed pause.
	lockContendedPause = 20 * time.Millisecond
	// lockReleaseWait is how long the lock server holds an attempt on a
	// held table lock for its release.
	lockReleaseWait = time.Second
)

// NewLockClient takes row ingestion's table and worker locks through
// client, at the holder's release: a gateway writing back to back lets go
// only between two of its writes, which polls alone rarely land in.
func NewLockClient(client filer_pb.SeaweedFilerClient) *cluster.LockClient {
	lc := cluster.NewLockClientVia(client)
	lc.ContendedPause = lockContendedPause
	lc.ReleaseWait = lockReleaseWait
	return lc
}

// Ingester admits batches into channels. One serves every table of a
// process; it is safe for concurrent use.
type Ingester struct {
	filer filer_pb.FilerClient
	blobs blobStore
	now   func() time.Time

	mu    sync.Mutex
	gates map[string]*gate
}

// gate serializes one process's mutations of a table's channel, so its
// requests queue here instead of polling the filer for the table lock. The
// mutations that queued while one was written are applied in one write.
type gate struct {
	// mutate is held by the one mutation running; a request that ends while
	// waiting for it stops waiting.
	mutate chan struct{}
	paging sync.Mutex
	users  int

	queueMu sync.Mutex
	queue   []*queued
}

// queued is a mutation waiting at a gate, and once applied, its outcome.
type queued struct {
	ctx   context.Context
	m     mutation
	done  bool
	state *State
	err   error
	// out is closed once the write running q's group has left it out
	out  chan struct{}
	left bool
}

// NewIngester is an Ingester writing through filer.
func NewIngester(filer filer_pb.FilerClient) *Ingester {
	return &Ingester{filer: filer, blobs: volumeBlobs{filer: filer}, now: time.Now, gates: make(map[string]*gate)}
}

func (in *Ingester) gate(t Table) (*gate, func()) {
	key := t.LockName()
	in.mu.Lock()
	g := in.gates[key]
	if g == nil {
		g = &gate{mutate: make(chan struct{}, 1)}
		in.gates[key] = g
	}
	g.users++
	in.mu.Unlock()
	return g, func() {
		in.mu.Lock()
		if g.users--; g.users == 0 {
			delete(in.gates, key)
		}
		in.mu.Unlock()
	}
}

// Read returns the channel's state and entry, or ErrNotEnabled.
func (in *Ingester) Read(ctx context.Context, t Table) (*State, *filer_pb.Entry, error) {
	if err := t.validate(); err != nil {
		return nil, nil, err
	}
	var state *State
	var entry *filer_pb.Entry
	err := in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		state, entry, err = readChannel(ctx, client, t)
		return err
	})
	return state, entry, err
}

func readChannel(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table) (*State, *filer_pb.Entry, error) {
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: t.Root(), Name: channelName})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil, ErrNotEnabled
	}
	if err != nil {
		return nil, nil, fmt.Errorf("read channel %s: %w", t.Root(), err)
	}
	if string(resp.Entry.GetExtended()[filer_pb.ExtLockRequiredKey]) != t.LockName() {
		return nil, nil, fmt.Errorf("%w: channel %s does not carry the table lock mark", ErrInvalidState, t.Root())
	}
	state, err := decodeState(t, resp.Entry.Content)
	if err != nil {
		return nil, nil, err
	}
	return state, resp.Entry, nil
}

// mutation changes a channel's state in place and reports whether it
// changed it. It runs again on the state as stored on every retry, including
// one after a reply was lost, so it must recognize its own change as done.
// Grouped, it runs on the state the mutations before it in its write left.
type mutation func(s *State) (changed bool, err error)

// mutate applies m to the channel under the table lock by a durable
// compare-and-swap of the whole entry, and returns the state as stored.
// The mutations of the table queued behind the one being written go
// together in the next write, each as if alone on the state the ones before
// it left.
func (in *Ingester) mutate(ctx context.Context, t Table, m mutation) (*State, error) {
	if err := t.validate(); err != nil {
		return nil, err
	}
	g, done := in.gate(t)
	defer done()
	q := &queued{ctx: ctx, m: m, out: make(chan struct{})}
	g.queueMu.Lock()
	g.queue = append(g.queue, q)
	g.queueMu.Unlock()
	select {
	case g.mutate <- struct{}{}:
	case <-ctx.Done():
		if g.dequeue(q) {
			return nil, q.ended(t)
		}
		// a running write took q into its group: wait for its outcome,
		// unless the group leaves q out
		select {
		case g.mutate <- struct{}{}:
		case <-q.out:
			return nil, q.ended(t)
		}
	}
	defer func() { <-g.mutate }()
	if !q.done {
		g.queueMu.Lock()
		group := g.queue
		g.queue = nil
		g.queueMu.Unlock()
		in.mutateGroup(t, group)
	}
	return q.state, q.err
}

// mutateGroup applies the mutations of group in one write. When that write
// fails, each is applied again alone, so it fails or succeeds on its own.
func (in *Ingester) mutateGroup(t Table, group []*queued) {
	defer func() {
		for _, q := range group {
			q.done = true
		}
	}()
	var live []*queued
	for _, q := range group {
		if q.err = q.ended(t); q.err == nil {
			live = append(live, q)
		} else {
			q.leaveOut()
		}
	}
	switch len(live) {
	case 0:
		return
	case 1:
		live[0].state, live[0].err = in.mutateAlone(live[0].ctx, t, live[0].m)
		return
	}
	// The write stops only once every member's context has ended.
	ctx, cancel := context.WithCancel(context.WithoutCancel(live[0].ctx))
	defer cancel()
	waiting := int32(len(live))
	for _, q := range live {
		stop := context.AfterFunc(q.ctx, func() {
			if atomic.AddInt32(&waiting, -1) == 0 {
				cancel()
			}
		})
		defer stop()
	}
	errs := make([]error, len(live))
	state, err := in.mutateAlone(ctx, t, func(s *State) (bool, error) {
		changed := false
		for i, q := range live {
			if errs[i] = q.ended(t); errs[i] != nil {
				q.leaveOut()
				continue
			}
			next := s.clone()
			var c bool
			c, errs[i] = q.m(next)
			if c && errs[i] == nil {
				*s = *next
				changed = true
			}
		}
		return changed, nil
	})
	if err == nil {
		for i, q := range live {
			q.state, q.err = state, errs[i]
		}
		return
	}
	glog.V(1).Infof("row ingest %s: write of %d mutations: %v; applying each alone", t.Root(), len(live), err)
	for _, q := range live {
		if q.err = q.ended(t); q.err != nil {
			q.leaveOut()
			continue
		}
		q.state, q.err = in.mutateAlone(q.ctx, t, q.m)
	}
}

// dequeue takes q out of the queue, unless a write already took it into its
// group, and reports whether it did.
func (g *gate) dequeue(q *queued) bool {
	g.queueMu.Lock()
	defer g.queueMu.Unlock()
	for i, waiting := range g.queue {
		if waiting == q {
			g.queue = append(g.queue[:i], g.queue[i+1:]...)
			return true
		}
	}
	return false
}

// leaveOut lets q return once its request has ended and the group no
// longer carries it. Only the goroutine running the group calls it.
func (q *queued) leaveOut() {
	if !q.left {
		q.left = true
		close(q.out)
	}
}

// ended is the error of a member whose request has ended, or nil.
func (q *queued) ended(t Table) error {
	if err := q.ctx.Err(); err != nil {
		return fmt.Errorf("mutate channel %s: %w", t.Root(), err)
	}
	return nil
}

func (in *Ingester) mutateAlone(ctx context.Context, t Table, m mutation) (*State, error) {
	var state *State
	err := in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		state, err = mutateChannel(ctx, client, t, m)
		return err
	})
	return state, err
}

func mutateChannel(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table, m mutation) (*State, error) {
	return mutateChannelHeld(ctx, client, t, nil, m)
}

// mutateChannelHeld is mutateChannel under held, a table lock its caller
// holds, or under one it takes for its own length when held is nil.
func mutateChannelHeld(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table, held *cluster.LiveLock, m mutation) (*State, error) {
	lock := held
	defer func() {
		if lock != nil && lock != held {
			lock.Stop()
		}
	}()
	var lastErr error
	for attempt := 0; attempt < mutationAttempts; attempt++ {
		state, entry, err := readChannel(ctx, client, t)
		if err != nil {
			return nil, err
		}
		next := state.clone()
		changed, err := m(next)
		if err != nil || !changed {
			return state, err
		}
		if lock == nil {
			if lock, err = NewLockClient(client).NewBlockingLongLivedLockContext(ctx, t.LockName(), lockOwner, 0, lockWait); err != nil {
				return nil, fmt.Errorf("take table lock %s: %w", t.LockName(), err)
			}
			// The entry read before the lock was taken is written as is:
			// one that changed meanwhile fails the compare.
		}
		retry, err := writeChannel(ctx, client, t, entry, next, lock)
		switch {
		case err == nil && !retry:
			return next, nil
		case errors.Is(err, filer_pb.ErrLockNotHeld):
			if lock == held {
				return nil, err
			}
			lock.Stop()
			lock = nil
		case !retry:
			return nil, err
		}
		lastErr = err
		if err != nil {
			if pauseErr := pause(ctx); pauseErr != nil {
				return nil, pauseErr
			}
		}
	}
	if lastErr == nil {
		lastErr = errors.New("the channel kept changing")
	}
	return nil, fmt.Errorf("mutate channel %s: %w: %w", t.Root(), s3tables.ErrConcurrentUpdate, lastErr)
}

// writeChannel stores next over expected. It asks for a retry when the
// entry changed, when the lock was lost, and when the reply was lost: the
// mutation rerun on the stored state tells whether the write landed.
func writeChannel(ctx context.Context, client filer_pb.SeaweedFilerClient, t Table, expected *filer_pb.Entry, next *State, lock *cluster.LiveLock) (retry bool, err error) {
	content, err := next.encode()
	if err != nil {
		return false, err
	}
	entry := channelEntry(expected, t, content)
	var condition *filer_pb.WriteCondition
	if expected != nil {
		condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: expected,
		}}}
	}
	resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory:    t.Root(),
		Entry:        entry,
		OExcl:        expected == nil,
		Condition:    condition,
		Fsync:        true,
		RequireNoTtl: true,
		LockName:     t.LockName(),
		LockToken:    lock.Token(),
	})
	if err != nil {
		if coded := filer_pb.FilerErrorFromStatus(err); errors.Is(coded, filer_pb.ErrStoreNotShared) || errors.Is(coded, filer_pb.ErrLockNotHeld) {
			return false, fmt.Errorf("write channel %s: %w", t.Root(), coded)
		}
		if ctx.Err() != nil {
			return false, fmt.Errorf("write channel %s: %w", t.Root(), err)
		}
		// Turned down unapplied while the lock moved, or a lost reply:
		// the mutation rerun on the stored state tells which.
		return true, fmt.Errorf("write channel %s: %w", t.Root(), err)
	}
	switch resp.ErrorCode {
	case filer_pb.FilerError_OK:
		if resp.Error != "" {
			return false, fmt.Errorf("write channel %s: %s", t.Root(), resp.Error)
		}
		return false, nil
	case filer_pb.FilerError_PRECONDITION_FAILED, filer_pb.FilerError_ENTRY_ALREADY_EXISTS:
		return true, nil
	case filer_pb.FilerError_LOCK_NOT_HELD:
		return true, fmt.Errorf("write channel %s: %w: %s", t.Root(), filer_pb.ErrLockNotHeld, resp.Error)
	}
	if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
		return false, fmt.Errorf("write channel %s: %w: %s", t.Root(), sentinel, resp.Error)
	}
	return false, fmt.Errorf("write channel %s: %s", t.Root(), resp.Error)
}

// channelEntry is the channel entry holding content, marked with the table
// lock, keeping the attributes of the entry it replaces.
func channelEntry(previous *filer_pb.Entry, t Table, content []byte) *filer_pb.Entry {
	now := time.Now().Unix()
	attributes := &filer_pb.FuseAttributes{Crtime: now, FileMode: 0600, Mime: "application/json"}
	if previous != nil && previous.Attributes != nil {
		attributes.Crtime = previous.Attributes.Crtime
	}
	attributes.Mtime = now
	attributes.FileSize = uint64(len(content))
	return &filer_pb.Entry{
		Name:       channelName,
		Attributes: attributes,
		Content:    content,
		Extended:   map[string][]byte{filer_pb.ExtLockRequiredKey: []byte(t.LockName())},
	}
}

func pause(ctx context.Context) error {
	timer := time.NewTimer(retryPause)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
