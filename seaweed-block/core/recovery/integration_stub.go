package recovery

import (
	"context"
	"errors"
	"fmt"
	"log"
	"net"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage"
)

// integration_stub.go is a *thin* integration shim that demonstrates
// how the recovery package would be called from the existing
// `core/transport/BlockExecutor` and `core/adapter/CommandExecutor`
// surfaces, WITHOUT replacing them. Production integration will live
// in those packages — this file proves the lifecycle/callback shape
// so mismatches surface early (per architect's priority #1).
//
// Per architect ruling on G7-redo Layer-2 review: "与 BlockExecutor /
// engine 出一条「薄」链路 — 单次 Run(session) 可调、不换全 transport".
//
// P2c-slice B-2 lifecycle change: barrier auto-fires when sink.DrainBacklog
// returns (the bridging sink flushes its live-write buffer + seals there).
// Engine no longer needs an explicit "go barrier" signal — the previous
// FinishLiveWrites / sender.Close pattern is gone. Live writes that arrive
// after the sink seals get a "session is closing" error from PushLiveWrite
// so callers can fall back to steady-live or retry on a fresh session.
//
// What this file deliberately does NOT do:
//
//   - Plug into core/transport/BlockExecutor.StartRebuild (that is
//     the integration PR's job).
//   - Replace the existing wire format (we use this package's frame
//     format on a separate connection; production may keep both
//     paths in parallel behind a flag).
//   - Implement the full CommandExecutor surface (Probe, Fence,
//     CatchUp, etc.); this stub covers only the rebuild lifecycle.

// SessionStartCallback fires once per session AFTER the wire
// connection is established and the SessionStart frame has been
// written. Mirrors the existing `OnSessionStart` callback shape.
type SessionStartCallback func(replicaID ReplicaID, sessionID uint64)

// SessionCloseCallback fires once per session at termination
// (success or failure). Mirrors the existing `OnSessionClose`
// callback shape: success means the session close predicate accepted
// the barrier result; achievedLSN is the observed replica frontier.
// On failure `err` is non-nil and `achievedLSN` is 0.
type SessionCloseCallback func(replicaID ReplicaID, sessionID uint64, achievedLSN uint64, err error)

// DurableAckCallback fires when a sender observes a receiver durable ack.
// It is progress telemetry; session close remains the terminal callback.
type BridgeDurableAckCallback func(replicaID ReplicaID, sessionID, acknowledgedLSN, primaryS, primaryH uint64)

// PrimaryBridge is the primary-side adapter. One bridge instance
// per primary daemon; it serializes session starts per replica via
// the embedded coordinator's INV-SINGLE-FLIGHT-PER-REPLICA check.
//
// Live writes for active sessions are pushed via PushLiveWrite,
// which the WAL shipper calls after consulting RouteLocalWrite. The
// session converges autonomously: sender.Run barriers as soon as
// sink.DrainBacklog returns (P2c-slice B-2 lifecycle).
type PrimaryBridge struct {
	epochRows func() []byte // see SetEpochRows
	asksHeld  bool          // see AskForHeldChunks

	store storage.LogicalStorage
	coord *PeerShipCoordinator

	onStart SessionStartCallback
	onClose SessionCloseCallback
	onAck   BridgeDurableAckCallback

	mu         sync.Mutex
	senders    map[ReplicaID]*Sender
	cancels    map[ReplicaID]context.CancelFunc
	conns      map[ReplicaID]net.Conn
	starting   map[ReplicaID]*bridgeStart
	stopped    bool
	stopOnce   sync.Once
	stopDone   chan struct{}
	startWG    sync.WaitGroup
	wg         sync.WaitGroup
	callbackWG sync.WaitGroup
}

type bridgeStart struct {
	launch chan struct{}
	once   sync.Once
}

func (s *bridgeStart) release() {
	s.once.Do(func() {
		close(s.launch)
	})
}

// ErrNoActiveSession means the bridge has no sender registered for the
// requested replica.
var ErrNoActiveSession = errors.New("recovery bridge: no active session")

// ErrPrimaryBridgeStopped means no new recovery session can be registered
// because the bridge owner has ended its lifecycle.
var ErrPrimaryBridgeStopped = errors.New("recovery bridge: stopped")

// ErrSessionNotLiveReady means a session is registered and owns the
// peer's WAL route, but the sink has not entered its live feeder window
// yet. Callers must retain/replay the WAL fact, not fall back to steady.
var ErrSessionNotLiveReady = errors.New("recovery bridge: session not live-ready")

// NewPrimaryBridge constructs a bridge bound to the primary's
// substrate. Callbacks may be nil (fire-and-forget).
func NewPrimaryBridge(store storage.LogicalStorage, coord *PeerShipCoordinator, onStart SessionStartCallback, onClose SessionCloseCallback) *PrimaryBridge {
	return &PrimaryBridge{
		store:    store,
		coord:    coord,
		onStart:  onStart,
		onClose:  onClose,
		senders:  make(map[ReplicaID]*Sender),
		cancels:  make(map[ReplicaID]context.CancelFunc),
		conns:    make(map[ReplicaID]net.Conn),
		starting: make(map[ReplicaID]*bridgeStart),
		stopDone: make(chan struct{}),
	}
}

// SetOnDurableAck installs an optional progress callback. Safe to call
// after construction; senders snapshot the bridge callback at ack time.
// SetEpochRows installs the primary's epoch rows (wire form) that every
// session's final barrier carries.
func (b *PrimaryBridge) SetEpochRows(fn func() []byte) {
	b.mu.Lock()
	b.epochRows = fn
	b.mu.Unlock()
}

// AskForHeldChunks says whether the replica answers which chunks it holds: a
// session then sends only the others. It takes effect with epoch rows, on a
// store that records the last write of each chunk.
func (b *PrimaryBridge) AskForHeldChunks(answers bool) {
	_, records := b.store.(storage.LastWriteRecorder)
	b.mu.Lock()
	b.asksHeld = answers && records
	b.mu.Unlock()
}

func (b *PrimaryBridge) SetOnDurableAck(fn BridgeDurableAckCallback) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.onAck = fn
}

// StartRebuildSession is shaped like CommandExecutor.StartRebuild:
// non-blocking, returns immediately after spawning the session
// goroutine. After P2c-slice B-2 the session terminates on its own
// when sink.DrainBacklog returns; the caller can still abort early
// via context cancellation, but no explicit "go barrier" call is
// needed.
//
// This method uses the in-package `senderBacklogSink` (bridging path,
// emits frameWALEntry on the dual-lane port). Callers that want to
// route the recovery WAL pump through a real `transport.WalShipper`
// adapter use `StartRebuildSessionWithSink` instead — the wire format
// alignment between the two paths is gated by P2d.
//
// Wire detail (POC): caller provides the dialed `conn`. Production
// integration would dial through the existing connection pool /
// listener registry.
func (b *PrimaryBridge) StartRebuildSession(ctx context.Context, conn net.Conn, replicaID ReplicaID, sessionID, fromLSN, frontierHint uint64) error {
	return b.startRebuildSessionLocked(ctx, conn, replicaID, sessionID, 0, fromLSN, frontierHint, nil)
}

// StartRebuildSessionWithSink is the variant that accepts an external
// `WalShipperSink` — typically a `transport.RecoverySink` that wraps
// the per-replica `WalShipper` and enforces architect rules 1+2
// (emit context set BEFORE StartSession; restored AFTER EndSession).
//
// Pre-decision parallel-safe wiring: this method exists so production
// callers can plug a real adapter today without changing the bridge's
// public surface later. The actual format compatibility between the
// adapter's emits and the receiver's decoder is gated by P2d — until
// that decision lands, callers should typically prefer the bridging
// `StartRebuildSession` to avoid wire-format mismatch in production.
//
// `sink` MUST be non-nil; nil reverts to the bridging path (use
// `StartRebuildSession` for that explicitly).
func (b *PrimaryBridge) StartRebuildSessionWithSink(ctx context.Context, conn net.Conn, replicaID ReplicaID, sessionID, fromLSN, frontierHint uint64, sink WalShipperSink) error {
	if sink == nil {
		return fmt.Errorf("recovery bridge: StartRebuildSessionWithSink: sink is required (use StartRebuildSession for the bridging path)")
	}
	return b.startRebuildSessionLocked(ctx, conn, replicaID, sessionID, 0, fromLSN, frontierHint, sink)
}

// StartRebuildSessionAtEpoch is StartRebuildSessionWithSink for production:
// the epoch travels in SessionStart so a gated replica can check it.
func (b *PrimaryBridge) StartRebuildSessionAtEpoch(ctx context.Context, conn net.Conn, replicaID ReplicaID, sessionID, epoch, fromLSN, frontierHint uint64, sink WalShipperSink) error {
	if sink == nil {
		return fmt.Errorf("recovery bridge: StartRebuildSessionAtEpoch: sink is required")
	}
	return b.startRebuildSessionLocked(ctx, conn, replicaID, sessionID, epoch, fromLSN, frontierHint, sink)
}

// startRebuildSessionLocked is the shared implementation. When `sink`
// is nil, it constructs a bridging `senderBacklogSink` via
// NewSenderWithBacklogRelay (legacy compatible). When non-nil, the
// caller-provided sink is installed via NewSenderWithSink.
func (b *PrimaryBridge) startRebuildSessionLocked(ctx context.Context, conn net.Conn, replicaID ReplicaID, sessionID, epoch, fromLSN, frontierHint uint64, sink WalShipperSink) error {
	// Single-flight check at the bridge level (before coordinator),
	// so a second call observes our internal sender map first and
	// reports the racing-bridge-call case distinctly from the
	// coordinator's INV-SINGLE-FLIGHT-PER-REPLICA.
	b.mu.Lock()
	if b.stopped {
		b.mu.Unlock()
		return ErrPrimaryBridgeStopped
	}
	if _, busy := b.senders[replicaID]; busy {
		b.mu.Unlock()
		return fmt.Errorf("recovery bridge: replica %q already has active sender (single-flight)", replicaID)
	}

	// Register the session with the coordinator SYNCHRONOUSLY so the
	// caller's next read of `coord.RouteLocalWrite` deterministically
	// observes a non-Idle phase. If StartSession fails we don't
	// install the sender or fire OnStart.
	var err error
	if sink == nil {
		err = b.coord.StartSessionLegacyBand(replicaID, sessionID, fromLSN, frontierHint)
	} else {
		err = b.coord.StartSession(replicaID, sessionID, fromLSN, frontierHint)
	}
	if err != nil {
		b.mu.Unlock()
		return fmt.Errorf("recovery bridge: %w", err)
	}

	var sender *Sender
	if sink == nil {
		sender = NewSenderWithBacklogRelay(b.store, b.coord, conn, replicaID)
	} else {
		sender = NewSenderWithSink(b.store, b.coord, conn, replicaID, sink)
	}
	sender.epoch = epoch
	sender.epochRows = b.epochRows
	sender.asksHeld = b.asksHeld && b.epochRows != nil
	sender.holdFloor = true // released once onClose returned, below
	sender.SetOnDurableAck(func(rid ReplicaID, sid, acknowledgedLSN, primaryS, primaryH uint64) {
		b.mu.Lock()
		cb := b.onAck
		if b.stopped {
			cb = nil
		}
		if cb != nil {
			b.callbackWG.Add(1)
		}
		b.mu.Unlock()
		if cb != nil {
			b.runCallback(func() {
				cb(rid, sid, acknowledgedLSN, primaryS, primaryH)
			})
		}
	})
	sessionCtx, cancel := context.WithCancel(ctx)
	start := &bridgeStart{launch: make(chan struct{})}
	b.senders[replicaID] = sender
	b.cancels[replicaID] = cancel
	b.conns[replicaID] = conn
	b.starting[replicaID] = start
	b.startWG.Add(1)
	onStart := b.onStart
	if onStart != nil {
		b.callbackWG.Add(1)
	}
	b.mu.Unlock()

	go func() {
		<-start.launch
		b.mu.Lock()
		if b.stopped || b.starting[replicaID] != start {
			b.mu.Unlock()
			b.startWG.Done()
			return
		}
		delete(b.starting, replicaID)
		b.wg.Add(1)
		b.mu.Unlock()
		b.startWG.Done()

		log.Printf("g7-debug: sender goroutine entry replica=%s sessionID=%d", replicaID, sessionID)
		achieved, runErr := sender.Run(sessionCtx, sessionID, fromLSN, frontierHint)
		log.Printf("g7-debug: sender goroutine exit replica=%s sessionID=%d achieved=%d err=%v", replicaID, sessionID, achieved, runErr)
		_ = conn.Close()
		b.mu.Lock()
		delete(b.senders, replicaID)
		delete(b.cancels, replicaID)
		delete(b.conns, replicaID)
		onClose := b.onClose
		if b.stopped {
			onClose = nil
		}
		b.callbackWG.Add(1)
		b.mu.Unlock()
		cancel()
		b.wg.Done()
		b.runCallback(func() {
			defer b.coord.ReleaseFloor(replicaID, sessionID)
			if onClose != nil {
				onClose(replicaID, sessionID, achieved, runErr)
			}
		})
	}()

	if onStart != nil {
		b.runCallback(func() {
			onStart(replicaID, sessionID)
		})
	}

	log.Printf("g7-debug: bridge.startRebuildSessionLocked spawning sender goroutine replica=%s sessionID=%d fromLSN=%d frontierHint=%d sinkType=%T",
		replicaID, sessionID, fromLSN, frontierHint, sink)
	start.release()
	b.mu.Lock()
	stopped := b.stopped
	b.mu.Unlock()
	if stopped {
		return ErrPrimaryBridgeStopped
	}
	return nil
}

func (b *PrimaryBridge) runCallback(fn func()) {
	defer b.callbackWG.Done()
	fn()
}

// Stop initiates bridge shutdown without waiting. Callback code may call it
// safely. Lifecycle owners that need the borrowed store released must call
// StopAndWait.
func (b *PrimaryBridge) Stop() {
	b.stopOnce.Do(func() {
		b.mu.Lock()
		b.stopped = true
		cancels := make([]context.CancelFunc, 0, len(b.cancels))
		conns := make([]net.Conn, 0, len(b.conns))
		starts := make([]*bridgeStart, 0, len(b.starting))
		startingReplicas := make([]ReplicaID, 0, len(b.starting))
		for _, cancel := range b.cancels {
			cancels = append(cancels, cancel)
		}
		for _, conn := range b.conns {
			conns = append(conns, conn)
		}
		for replicaID, start := range b.starting {
			starts = append(starts, start)
			startingReplicas = append(startingReplicas, replicaID)
			delete(b.starting, replicaID)
			delete(b.senders, replicaID)
			delete(b.cancels, replicaID)
			delete(b.conns, replicaID)
		}
		b.mu.Unlock()

		for _, cancel := range cancels {
			cancel()
		}
		for _, conn := range conns {
			_ = conn.Close()
		}
		for _, replicaID := range startingReplicas {
			b.coord.EndSession(replicaID)
		}
		for _, start := range starts {
			start.release()
		}

		go func() {
			b.startWG.Wait()
			b.wg.Wait()
			b.callbackWG.Wait()
			close(b.stopDone)
		}()
	})
}

// StopAndWait initiates shutdown and waits until starting work, senders, and
// callbacks can no longer access the borrowed store or bridge state.
func (b *PrimaryBridge) StopAndWait() {
	b.Stop()
	<-b.stopDone
}

// HasActiveSession reports whether a dual-lane recovery session is
// currently in flight for the given replica. Transport uses this as the
// active-session gate before the legacy steady Ship path can touch the
// resident WalShipper's emit context.
func (b *PrimaryBridge) HasActiveSession(replicaID ReplicaID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	sender, ok := b.senders[replicaID]
	return ok && sender.LiveReady()
}

// HasRegisteredSession reports whether recovery currently owns this
// peer's WAL route, regardless of whether the sender is live-ready yet.
// This is the routing-state check; HasActiveSession is only the
// push-ready check. Transport must not use "not live-ready" as license
// to fall back to steady while a recovery session is registered.
func (b *PrimaryBridge) HasRegisteredSession(replicaID ReplicaID) bool {
	b.mu.Lock()
	defer b.mu.Unlock()
	_, ok := b.senders[replicaID]
	return ok
}

// PushLiveWrite forwards a primary-side WAL append to the active
// session for this peer (if any). Caller is the WAL shipper
// integration; they MUST have already consulted
// `coord.RouteLocalWrite(replicaID, lsn)` and confirmed
// RouteSessionLane.
//
// Returns whether this call wrote the entry (Sender.PushLiveWrite), or
// an error if no session is active or the session has sealed for
// barrier.
func (b *PrimaryBridge) PushLiveWrite(replicaID ReplicaID, lba uint32, lsn uint64, data []byte) (bool, error) {
	b.mu.Lock()
	sender, ok := b.senders[replicaID]
	b.mu.Unlock()
	if !ok {
		return false, fmt.Errorf("%w for replica %q", ErrNoActiveSession, replicaID)
	}
	if !sender.LiveReady() {
		return false, fmt.Errorf("%w for replica %q", ErrSessionNotLiveReady, replicaID)
	}
	return sender.PushLiveWrite(lba, lsn, data)
}

// ReplicaBridge is the replica-side adapter. One bridge instance per
// replica daemon; it accepts inbound recover-session connections and
// drives a Receiver per connection.
//
// Production integration: this would be a side-channel listener on
// a separate port from the existing ReplicaListener (parallel-path,
// flag-toggled, per architect ruling).
type ReplicaBridge struct {
	store storage.LogicalStorage
	gate  DualLaneGate
}

// NewReplicaBridge constructs a bridge bound to the replica's substrate.
func NewReplicaBridge(store storage.LogicalStorage) *ReplicaBridge {
	return &ReplicaBridge{store: store}
}

// NewReplicaBridgeWithGate is the production constructor: every session and
// mutating frame goes through gate, the same rules as the replication port.
func NewReplicaBridgeWithGate(store storage.LogicalStorage, gate DualLaneGate) *ReplicaBridge {
	return &ReplicaBridge{store: store, gate: gate}
}

// Serve accepts one inbound connection and drives a Receiver until
// barrier ack returns or the connection errors. Returns the
// achievedLSN reported on the wire, or an error.
//
// Caller spawns this in a goroutine per accepted connection.
func (b *ReplicaBridge) Serve(ctx context.Context, conn net.Conn) (uint64, error) {
	receiver := NewReceiver(b.store, conn)
	receiver.gate = b.gate
	// Caller is responsible for closing conn on return; wire the
	// ctx through a goroutine that closes the conn on cancel so
	// receiver.Run returns from its blocking read.
	if ctx != nil {
		go func() {
			<-ctx.Done()
			_ = conn.Close()
		}()
	}
	return receiver.Run()
}

// AcceptDualLaneLoop runs an accept loop on the given listener,
// dispatching every accepted connection to a fresh ReplicaBridge.Serve
// goroutine. Returns when the listener is closed (caller's signal to
// stop is `ln.Close()`). Production daemon (cmd/blockvolume) uses this
// to bind the dual-lane port; tests can use it directly with a
// temporary `net.Listen("tcp", "127.0.0.1:0")`.
//
// The function is non-blocking-safe: each conn handler runs in its
// own goroutine, so a long-lived recovery session does not block
// further accepts.
//
// Lifecycle: this loop OWNS the goroutines it spawns until the
// listener is closed. After ln.Close, in-flight handlers continue
// (they exit on ctx cancel or their own conn read error). Caller
// owns ctx and listener lifecycles.
func (b *ReplicaBridge) AcceptDualLaneLoop(ctx context.Context, ln net.Listener) {
	for {
		conn, err := ln.Accept()
		if errors.Is(err, net.ErrClosed) {
			// The caller's signal. Per-conn goroutines spawned earlier
			// keep running until they exit on their own.
			return
		}
		if err != nil {
			// Out of file descriptors or of memory, for example. The next call can
			// succeed, and nobody would start this loop again.
			log.Printf("replica: dual-lane accept error: %v", err)
			time.Sleep(time.Second)
			continue
		}
		log.Printf("g7-debug: replica accepted dual-lane conn from %s", conn.RemoteAddr())
		go func(c net.Conn) {
			subCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			achieved, serveErr := b.Serve(subCtx, c)
			log.Printf("g7-debug: replica Serve exit remote=%s achieved=%d err=%v", c.RemoteAddr(), achieved, serveErr)
		}(conn)
	}
}
