package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

const (
	exitWorkspaceRetry      = 75
	exitWorkspaceSuperseded = 78
	exitWorkspaceRevoked    = 79
	// Post-drain ACK wait; M2 Revoking -> Revoked, Part D. It covers the
	// guard's stop reply (the resource owner has drained by then) and its
	// ACK attempts, which the guard repeats until the lease deadline when an
	// answer is lost. The units kill the process TimeoutStopSec=30s after
	// the stop (deploy/systemd). Before this wait the drain is bounded by
	// WorkspaceDrainTimeout (5 s); after it, superviseProcess waits at most
	// WorkspaceDrainTimeout (5 s) for the exit. 30 s - 5 s - 5 s = 20 s,
	// less 1 s margin = 19 s. The guard's attempts end at the lease deadline
	// (about 20 s after the last renewal); attempts still running here end
	// as an unconfirmed ACK (exit 75), as before.
	workspaceLeaseCloseoutTimeout = 19 * time.Second
)

type workspaceExit struct {
	output string // human-readable parser output, not an exit fact
	code   int
	reason string
	// detail is the operator's cure, printed on the final exit line.
	detail string
	facts  holderExitFacts
}

// INV-WS-STARTUP-RETRY-001: the first outcome is immutable. The channel is a
// single latched wakeup, not a queue of competing shutdown events.
type processExit struct {
	parent        context.Context
	once          sync.Once
	done          chan struct{}
	decision      chan workspaceExit
	startupMu     sync.Mutex
	startupCtx    context.Context
	startupCancel context.CancelFunc
	observe       func(workspaceExit) <-chan struct{}
	observed      <-chan struct{}
}

func newProcessExit(ctx context.Context) *processExit {
	startupCtx, cancel := context.WithCancel(ctx)
	return &processExit{parent: ctx, done: make(chan struct{}), decision: make(chan workspaceExit, 1), startupCtx: startupCtx, startupCancel: cancel}
}

// INV-WS-STARTUP-RETRY-001: once the resource owner takes shutdown, startup
// outcomes cannot arbitrate it. ACK success is still selected only after ACK.
func (e *processExit) stopChunkStartup() {
	e.startupMu.Lock()
	defer e.startupMu.Unlock()
	e.startupCancel()
}
func (e *processExit) chooseChunkStartup(out workspaceExit) {
	e.startupMu.Lock()
	defer e.startupMu.Unlock()
	if e.startupCtx.Err() == nil {
		e.choose(out)
	}
}

func (e *processExit) choose(out workspaceExit) {
	e.once.Do(func() {
		signal.Ignore(syscall.SIGPIPE) // Cleanup output must not replace the chosen status.
		if e.parent.Err() != nil {
			out = workspaceExit{reason: "signal"}
		}
		if e.observe != nil {
			e.observed = e.observe(out)
		}
		e.decision <- out // exactly one send fits the buffer without blocking under a provider lock
		close(e.done)
	})
}

// The original resource owner still drains everything. This outer process
// owner bounds even a stuck Close or deferred cleanup; main alone calls Exit.
func run(f flags) int {
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	return superviseProcessFor(ctx, f, func(e *processExit) int { return runVolume(f, e) })
}

// INV-WS-STARTUP-RETRY-001: M2 process exit owns the cleanup bound.
func superviseProcess(ctx context.Context, work func(*processExit) int) int {
	return superviseProcessFor(ctx, flags{}, work)
}

func superviseProcessFor(ctx context.Context, f flags, work func(*processExit) int) int {
	e := newProcessExit(ctx)
	e.observe = func(out workspaceExit) <-chan struct{} { return beginExitDiagnostics(f, out, os.Stderr) }
	defer func() {
		if e.observed != nil {
			<-e.observed
		}
	}()
	finished := make(chan int, 1)
	go func() { finished <- work(e) }()
	var out workspaceExit
	select {
	case code := <-finished:
		select {
		case out = <-e.decision:
			return reportWorkspaceExit(out)
		default:
			reason := "completed"
			if code != 0 {
				reason = "process_failed"
			}
			e.choose(workspaceExit{code: code, reason: reason})
			out = <-e.decision
			return out.code
		}
	case <-ctx.Done():
		e.choose(workspaceExit{reason: "signal"})
		out = <-e.decision
	case out = <-e.decision:
	}
	if out.code == 0 {
		<-finished
		return 0
	}
	timer := time.NewTimer(volume.WorkspaceDrainTimeout)
	defer timer.Stop()
	return finishWorkspaceExit(out, finished, timer.C)
}

func finishWorkspaceExit(out workspaceExit, finished <-chan int, deadline <-chan time.Time) int {
	select {
	case <-finished:
	case <-deadline:
	}
	return reportWorkspaceExit(out)
}

// Reporting is owned by the outer process supervisor. A decision site only
// latches its outcome; it must never do filesystem or stderr I/O under a lock.
func reportWorkspaceExit(out workspaceExit) int { return out.code }

// walFaultFailStop stops the process when a WAL fault marker or dirty mark
// cannot be written: without the marker a restart would serve the failed
// pages from the page cache. It latches 78 wal_fault through the typed exit
// (the supervisor bounds the drain and writes the last-exit record); the
// store has already refused the write or sync that failed. Safe under the
// store's lock: choose does no I/O.
func (e *processExit) walFaultFailStop(err error) {
	e.choose(workspaceExit{code: exitWorkspaceSuperseded, reason: "wal_fault",
		detail: "the WAL fault marker could not be written: check the fault marker directory's filesystem, then clear the WAL fault",
		facts:  holderExitFacts{Cause: boundedExitCause(err.Error())}})
}

func (e *processExit) result(out workspaceExit) int {
	e.choose(out)
	return out.code
}

func (e *processExit) failure(reason string, err error) int {
	return e.result(workspaceExit{code: 1, reason: reason, detail: err.Error()})
}

// lostStoreDetail is store_lost's cure: the volume's creation ended with a
// store this host no longer has (a wiped or missing state directory, or a
// re-created store), and a walstore volume has no other copy here.
const lostStoreDetail = "this replica's local store is missing or was re-created; its data is not on this host: restore it from a replica or a backup (an operator's call); a fresh empty store is never served"

// INV-WS-STARTUP-RETRY-001: one decision combines a newer other-replica
// authority fact and the provider's generation-bound foreign-HEAD proof.
// durableOpenFatalExit is the exit of a fatal durable storage open: 78 with
// reason store_format_newer for a store written by a newer format (no
// restart can open it), or 75 for a timed-out conditional HEAD startup
// probe. A deadline alone is not evidence of a full store.
func durableOpenFatalExit(err error) (int, string) {
	if errors.Is(err, chunkstore.ErrConditionalHead) && (errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded) {
		return exitWorkspaceRetry, "startup_probe_timeout"
	}
	if (errors.Is(err, chunkstore.ErrConditionalHead) || errors.Is(err, chunkstore.ErrNotSingleFiler)) && status.Code(err) == codes.Unavailable {
		return exitWorkspaceRetry, "remote_unavailable"
	}
	if errors.Is(err, storage.ErrStoreFormatNewer) {
		return exitWorkspaceSuperseded, "store_format_newer"
	}
	if errors.Is(err, durable.ErrLostStore) {
		return exitWorkspaceSuperseded, "store_lost"
	}
	// A WAL fault: not restarted until an operator clears it (or, for the
	// same-boot dirty mark, a host reboot).
	if errors.Is(err, storage.ErrFaultMarked) {
		return exitWorkspaceSuperseded, "wal_fault"
	}
	if errors.Is(err, storage.ErrWALUnclean) {
		return exitWorkspaceSuperseded, "wal_unclean"
	}
	if errors.Is(err, storage.ErrFaultMarkerDirUnwritable) {
		return exitWorkspaceSuperseded, "fault_marker_dir_unwritable"
	}
	// A held lock: retryable, so the start comes back once the holder ends.
	if errors.Is(err, storage.ErrLockedByClear) {
		return exitWorkspaceRetry, "lock_held_by_clear"
	}
	if errors.Is(err, storage.ErrWALStoreLocked) {
		return exitWorkspaceRetry, "lock_held"
	}
	return 1, "storage_open_failed"
}

func workspaceRetryOutcome(reason string, h *volume.Host, claimSuperseded bool) workspaceExit {
	facts := holderExitFacts{}
	// Optional diagnostic facts must not wait on the adapter before arbitration.
	if claimSuperseded || h.IsCurrentReplicaSuperseded() {
		facts.Superseded = true
		return workspaceExit{code: exitWorkspaceSuperseded, reason: "superseded", facts: facts}
	}
	return workspaceExit{code: exitWorkspaceRetry, reason: reason, facts: facts}
}

// M2 startup outcome; INV-WS-STARTUP-RETRY-001. Workspace chunk primaries only.
func watchChunkStartup(ctx context.Context, e *processExit, f flags, h *volume.Host, p *durable.DurableProvider) {
	if !f.workspaceLease || f.durableImpl != "walstore-chunk" {
		return
	}
	for {
		if chooseChunkStartupExit(e, f, h, p) {
			return
		}

		select {
		case <-e.startupCtx.Done():
			return
		case <-ctx.Done():
			return
		case <-e.done:
			return
		case <-p.ChunkStartupUpdates():
		}
	}
}

// chunkRuntimeFenceProvider reports a runtime HEAD fence of the attached layer.
type chunkRuntimeFenceProvider interface {
	ChunkRuntimeFenced(string) bool
	ChunkRuntimeFenceUpdates() <-chan struct{}
}

// watchChunkRuntimeFence: a HEAD fence after startup, while the lease may
// still be valid, ends the process with no restart (78 head_fenced): another
// holder owns HEAD (INV-FE-PRIMARY-READY-OPERATIONAL-001). Workspace chunk
// primaries only.
func watchChunkRuntimeFence(ctx context.Context, e *processExit, f flags, p chunkRuntimeFenceProvider) {
	if !f.workspaceLease || f.durableImpl != "walstore-chunk" {
		return
	}
	for {
		if p.ChunkRuntimeFenced(f.volumeID) {
			e.choose(workspaceExit{code: exitWorkspaceSuperseded, reason: "head_fenced", facts: holderExitFacts{HeadFenced: true}})
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-e.done:
			return
		case <-p.ChunkRuntimeFenceUpdates():
		}
	}
}

// M2 process exit / Revoking -> Revoked; INV-WS-STARTUP-RETRY-001.
func waitWorkspaceStop(e *processExit, f flags, h *volume.Host, requests <-chan workspaceStopRequest, done <-chan error) (*workspaceStopRequest, <-chan error) {
	select {
	case <-e.parent.Done():
		e.choose(workspaceExit{reason: "signal"})
		return nil, done
	case <-e.done:
		return nil, done
	case request := <-requests:
		fmt.Fprintln(os.Stderr, "blockvolume: stopping: the workspace lease guard fenced and requested the drain")
		e.stopChunkStartup()
		out := workspaceExit{reason: "revoked"}
		if !h.WorkspaceLeaseRevoking() {
			out = workspaceRetryOutcome("lease_expired", h, false)
		}
		out.facts.Epoch = request.id.GetEpoch()
		if out.code != 0 {
			e.choose(out)
		}
		return &request, done
	case err := <-done:
		e.stopChunkStartup()
		fmt.Fprintln(os.Stderr, "blockvolume: workspace lease stopped:", err)
		e.choose(workspaceRetryOutcome("lease_expired", h, false))
		return nil, nil
	}
}

// An ACKed revocation completes with status zero. A failure to confirm that
// ACK is retryable; a signal observed first still retains the signal status.
// M2 Revoking -> Revoked; INV-WS-REVOKE-ACK-001, INV-WS-STARTUP-RETRY-001.
// closeoutLog receives the closeout's failure lines (os.Stderr; tests replace it).
var closeoutLog io.Writer = os.Stderr

func finishWorkspaceLease(e *processExit, f flags, h *volume.Host, done <-chan error) {
	if done == nil {
		return
	}
	select {
	case err := <-done:
		if err == nil {
			e.choose(workspaceExit{reason: "revoked", facts: holderExitFacts{ACKConfirmed: true}})
			return
		}
		// A signal stopped the process: the lease worker's stop request ended
		// with it (run's own shutdown closes the volume), so a cancelled stop is
		// expected, not a closeout failure; the exit keeps the signal status.
		if !(e.parent.Err() != nil && errors.Is(err, context.Canceled)) {
			fmt.Fprintln(closeoutLog, "blockvolume: workspace lease closeout:", err)
		}
	case <-time.After(workspaceLeaseCloseoutTimeout):
		fmt.Fprintln(os.Stderr, "blockvolume: workspace lease closeout deadline")
	}
	e.choose(workspaceExit{code: exitWorkspaceRetry, reason: "revoke_ack_unconfirmed"})
}

// staleLocalRootCure reports a cure latched by a stale local root refusal
// (the layout one, or the chunk one without a foreign claim). A missing
// local root's cure is not one: it has its own exit reason.
func staleLocalRootCure(cure string) bool {
	return cure != "" && (cure == layout.StaleLocalRootCure || cure == durable.ChunkStaleLocalRootCure)
}

// The provider publishes only a generation-bound outcome and an atomic choice.
type chunkStartupOutcomeProvider interface {
	ChunkStartupOutcome(string) (uint64, bool)
	ChunkStartupSuperseded(string, uint64) bool
	ChooseChunkStartupExit(string, uint64, func()) bool
}

func chooseChunkStartupExit(e *processExit, f flags, h *volume.Host, p chunkStartupOutcomeProvider) bool {
	if !f.workspaceLease || f.durableImpl != "walstore-chunk" {
		return false
	}
	gen, failed := p.ChunkStartupOutcome(f.volumeID)
	if !failed {
		return false
	}
	// INV-WS-STARTUP-RETRY-001: one exit decision consumes both proof
	// sources; the provider rechecks the claim generation below.
	out := workspaceRetryOutcome("assignment_timeout", h, p.ChunkStartupSuperseded(f.volumeID, gen))
	if identity, ok := p.(interface{ ChunkStartupIdentityRefused(string, uint64) bool }); ok && identity.ChunkStartupIdentityRefused(f.volumeID, gen) {
		out = workspaceExit{code: exitWorkspaceSuperseded, reason: "layout_identity_mismatch", detail: "VOLUME/HEAD disagrees with --layout-id; retry with the layout id from the master's volume record"}
	}
	// A HEAD written by a newer version is permanent for this binary: exit 78,
	// never the restartable 75 (a restart reads the same HEAD again). A master
	// final reason below (moved, deleted, revoked) still names the exit.
	if nv, ok := p.(interface{ ChunkStartupNewerVersion(string, uint64) bool }); ok && nv.ChunkStartupNewerVersion(f.volumeID, gen) {
		out = workspaceExit{code: exitWorkspaceSuperseded, reason: "head_newer_version", detail: "HEAD was written by a newer version: run a newer binary"}
	}
	// A stale local root is permanent for this root: a restart finds the
	// same directory and is refused again. Exit 78 superseded with its cure,
	// never the restartable 75. A missing local root is permanent too: the
	// process cannot tell an unmounted directory from lost data, and the
	// lost case needs a forced move (an operator decision a restart loop
	// must not hide). A master final reason below still names the exit.
	cure := ""
	if c, ok := p.(interface{ ChunkStartupCure(string, uint64) string }); ok {
		cure = c.ChunkStartupCure(f.volumeID, gen)
	}
	switch {
	case staleLocalRootCure(cure):
		out = workspaceExit{code: exitWorkspaceSuperseded, reason: "superseded"}
	case cure != "" && cure == layout.MissingLocalRootCure:
		out = workspaceExit{code: exitWorkspaceSuperseded, reason: "missing_local_root"}
	}
	if h != nil {
		// Typed MOVED/DELETED refusals exit 78 and a recorded revocation
		// (FINAL) exits 79 at once; both are permanent,
		// never a restart loop to the unit's start limit. It is the reason
		// that ended the wait, so it names the exit even when a newer
		// foreign line was also observed (superseded).
		if _, final := h.MasterWaitState(); final != "" {
			out = workspaceExit{code: exitWorkspaceSuperseded, reason: final, detail: h.MasterWaitDetail()}
			if final == "revoked" {
				out.code = exitWorkspaceRevoked
			}
		}
	}
	if cure != "" {
		out.detail = cure
	}
	out.facts.Generation = gen
	out.facts.Superseded = out.reason == "superseded"
	return p.ChooseChunkStartupExit(f.volumeID, gen, func() { e.chooseChunkStartup(out) })
}

// Both startup branches latch this outcome before cleanup. Only the process
// supervisor owns the diagnostic file and final line.
func durableStartupFailure(err error, fallbackReason string) workspaceExit {
	code, reason := durableOpenFatalExit(err)
	if reason == "storage_open_failed" {
		reason = fallbackReason
	}
	out := workspaceExit{code: code, reason: reason, detail: err.Error(), facts: holderExitFacts{Cause: boundedExitCause(err.Error())}}
	switch reason {
	case "startup_probe_timeout":
		out.detail = "check the filer is reachable and has free capacity (assign errors); the unit relaunches; a store that stays full can also stall the filer metadata - add capacity"
	case "remote_unavailable":
		out.detail = "restore filer connectivity, then relaunch"
	case "store_lost":
		out.detail = lostStoreDetail
	case "store_format_newer":
		out.detail = "the local store was written by a newer version: run a newer binary"
	case "wal_fault":
		out.detail = "a write or flush of the WAL failed and the fault is recorded: check the disk, then clear the WAL fault (operator guide: Clearing a WAL fault) or move the volume"
	case "wal_unclean":
		out.detail = "the previous process stopped with unflushed writes in this boot: clear the WAL fault (operator guide: Clearing a WAL fault), or reboot the host"
	case "fault_marker_dir_unwritable":
		out.detail = "the WAL fault marker directory cannot be created or cannot take a durable file: fix it (--fault-marker-dir, default /var/lib/sw-block/faults) and restart"
	case "lock_held_by_clear":
		out.detail = "an operator clear of a WAL fault holds the volume: the unit restarts once it is done"
	case "lock_held":
		out.detail = "another process holds the volume's lock: the unit restarts once it is released"
	}
	return out
}

// These two production boundaries select the reason before their resource
// owners close. Cleanup is supplied by runVolume; it cannot arbitrate the exit.
func (exits *processExit) providerStartupFailure(err error, cleanup func()) int {
	out := durableStartupFailure(err, "provider_open_failed")
	exits.result(out)
	cleanup()
	return exits.result(out)
}

func (exits *processExit) storageStartupFailure(err error, cleanup func()) int {
	out := durableStartupFailure(err, "storage_open_failed")
	exits.result(out)
	cleanup()
	return exits.result(out)
}
