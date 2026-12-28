package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

// chunkVolumeDelete: sw-block ops chunk volume-delete --volume v
// --chunk-filer host:port --master host:port --request-id r deletes a
// volume in the layout kernel's order. The blockmaster holds the delete's
// authority: ReserveVolumeDeletion commits the reservation (refused while
// an authority line is live; no grant for the volume after it; never given
// back), and CheckVolumeNoLiveLease runs between the HEAD read and the
// update that marks HEAD deleting. A refused delete leaves the volume
// reserved; rerun with the same --request-id once its cause is cleared. A
// rerun on a deleted volume sweeps any object that landed late.
func chunkVolumeDelete(args []string, stdout, realStderr io.Writer) int {
	// The command's whole stderr is best effort (diagWriter): its answer and
	// exit never wait on a slow or stuck stderr. close runs after the answer
	// is on stdout.
	stderr := newDiagWriter(realStderr)
	defer stderr.close()
	c := newBCommand("volume-delete", 120*time.Second, stdout, stderr)
	c.growing = true
	c.fs.Lookup("timeout").Usage = "bound for one delete sweep and the no-progress window; progress permits further sweeps"
	var vol volumeFlags
	var requestID string
	c.bindVolume(&vol, "volume", "volume")
	c.fs.StringVar(&requestID, "request-id", "", "this delete's operation id; a rerun with the same id resumes it")
	var ref chunkstore.VolumeRef
	return c.run(args, true, func() (err error) {
		if c.master == "" || requestID == "" || c.timeout <= 0 {
			return errors.New("--master and --request-id are required; --timeout must be positive")
		}
		ref, err = vol.ref("volume")
		return err
	}, func(ctx context.Context, cat *chunkstore.BCatalog) (any, error) {
		conn, err := link.DialMasterFromEnv(c.master)
		if err != nil {
			return nil, err
		}
		defer conn.Close()
		auth := &masterAuthority{lc: control.NewLifecycleServiceClient(conn), req: &control.MarkVolumeDeletingRequest{VolumeId: ref.Name, Token: requestID}}
		skipped, err := deleteVolumeWithProgress(ctx, cat, ref, auth, c.timeout, stderr)
		if err != nil {
			return nil, err
		}
		out := map[string]any{"volume": ref.Dir(), "state": "deleted"}
		if len(skipped) > 0 {
			// Roots HEAD names whose objects an earlier run already deleted
			// (after releasing every source): reported, not read.
			names := make([]string, 0, len(skipped))
			for _, rn := range skipped {
				names = append(names, rn.String())
			}
			out["already_deleted_roots"] = names
		}
		return out, nil
	})
}

// masterAuthority is the layout delete's authority, held by the
// blockmaster: both operations are its RPCs, nothing is decided here.
type masterAuthority struct {
	lc  control.LifecycleServiceClient
	req *control.MarkVolumeDeletingRequest
}

// RecordedSource names the restore source of the volume's master record,
// resolved to its layout id at the master. A plain volume, one the master
// does not know, and a source it no longer knows name none; so does a
// master without the lookup, leaving the delete to the references it finds.
func (m *masterAuthority) RecordedSource(ctx context.Context) (chunkstore.VolumeRef, bool, error) {
	rec, err := m.lc.GetVolume(ctx, &control.GetLifecycleVolumeRequest{VolumeId: m.req.GetVolumeId()})
	if c := status.Code(err); c == codes.NotFound || c == codes.Unimplemented {
		return chunkstore.VolumeRef{}, false, nil
	}
	if err != nil {
		return chunkstore.VolumeRef{}, false, fmt.Errorf("read volume %q at the master: %w", m.req.GetVolumeId(), err)
	}
	name := rec.GetSourceVolume()
	if name == "" {
		return chunkstore.VolumeRef{}, false, nil
	}
	id, err := lifecycleclient.ResolveVolume(ctx, m.lc, name)
	if status.Code(err) == codes.NotFound {
		return chunkstore.VolumeRef{}, false, nil
	}
	if err != nil {
		return chunkstore.VolumeRef{}, false, fmt.Errorf("resolve the restore source %q at the master: %w", name, err)
	}
	return chunkstore.VolumeRef{Name: name, ID: id}, true, nil
}

func (m *masterAuthority) Reserve(ctx context.Context) error {
	_, err := m.lc.ReserveVolumeDeletion(ctx, m.req)
	return authorityErr(err)
}

func (m *masterAuthority) NoLiveLease(ctx context.Context) error {
	_, err := m.lc.CheckVolumeNoLiveLease(ctx, m.req)
	return finalLeaseBarrierErr(err)
}

// authorityErr projects Reserve refusals before a reservation is committed.
// A serving holder requires stop first; only the master's verified clean-stop
// barrier detail permits a timed retry before the reservation commits.
// Anything else (unavailable, deadline, a lost response) leaves
// the outcome unknown and a rerun decides.
func authorityErr(err error) error {
	return leaseRefusal(err, false)
}

func deleteLeaseBarrierDetail(err error) bool {
	for _, detail := range status.Convert(err).Details() {
		if r, ok := detail.(*control.WorkspaceLeaseRefusal); ok && r.Kind == control.WorkspaceLeaseRefusal_BARRIER {
			return true
		}
	}
	return false
}

// finalLeaseBarrierErr projects the dated deletion barrier after the
// reservation. Reserve callers additionally require the clean-stop detail
// before allowing timed retry.
func finalLeaseBarrierErr(err error) error {
	return leaseRefusal(err, true)
}

// Translate the master's dated refusal and the admission step into facts.
// Retry policy and cure text belong to the shared registry.
func leaseRefusal(err error, committed bool) error {
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.FailedPrecondition:
		// The authority emits this exact horizon clause for its lease barrier.
		// Other refusals need their own cure, not an automatic timed retry.
		if _, rest, ok := strings.Cut(status.Convert(err).Message(), "workspace delete: live until "); ok {
			if stamp, reason, ok := strings.Cut(rest, ": "); ok && reason != "" {
				if until, parseErr := time.Parse(time.RFC3339Nano, stamp); parseErr == nil {
					kind := answer.LeaseBarrier(until.UTC().Format(time.RFC3339Nano))
					if !committed && !deleteLeaseBarrierDetail(err) {
						kind = answer.Guard("delete_live_holder")
					}
					policy, check := answer.Lookup(answer.Unsent, answer.ForContract(answer.Chunk, kind))
					if check != nil {
						return fmt.Errorf("%w: %v", chunkstore.ErrNotAdmitted, check)
					}
					return &chunkstore.CatalogError{Code: policy.Code, Message: policy.Cure, Retryable: policy.Retryable, Err: fmt.Errorf("%w: %v", chunkstore.ErrNotAdmitted, err)}
				}
			}
		}
		return fmt.Errorf("%w: %v", chunkstore.ErrNotAdmitted, err)
	case codes.InvalidArgument:
		return fmt.Errorf("%w: %v", chunkstore.ErrNotAdmitted, err)
	}
	return err
}

// deleteVolumeWithProgress repeats the existing resumable kernel operation.
// There is no new durable cursor: each sweep lists what remains. A confirmed
// removal extends the no-progress window; an expired sweep alone does not end
// a growing delete. Errors and progress use stderr, leaving stdout one answer;
// stderr must not block (the command passes its diagWriter).
func deleteVolumeWithProgress(ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, auth layout.DeleteAuthority, bound time.Duration, stderr io.Writer) ([]layout.RootName, error) {
	done := map[string]bool{}
	known := map[string]bool{}
	total := 0
	object := "listing or HEAD"
	lastProgress := time.Now()
	skippedSet := map[layout.RootName]bool{}
	var lastErr error
	stalled := func(err error) error {
		return &chunkstore.CatalogError{Code: codeUnavailableCLI, Retryable: true, Message: fmt.Sprintf("deleted %d of %d objects; no progress at %s; retry with the same --request-id", len(done), total, object), Err: err}
	}
	// stderr is the command's diagWriter: its writes never block, so a slow
	// stderr delays neither a sweep, the retry window nor the answer.
	// A sweep stuck inside the store says so while it waits (every quarter of
	// the bound, at most every 5 s): a stalled store is told apart from a slow
	// delete before the bound ends the command. mu guards the sweep's counters,
	// which the progress callback and the reporter share.
	var mu sync.Mutex
	stallEvery := min(5*time.Second, max(bound/4, 50*time.Millisecond))
	reportStalls := func(stop <-chan struct{}) {
		tk := time.NewTicker(stallEvery)
		defer tk.Stop()
		for {
			select {
			case <-stop:
				return
			case <-tk.C:
			}
			mu.Lock()
			idle, n, of, at := time.Since(lastProgress), len(done), total, object
			mu.Unlock()
			if idle >= stallEvery {
				fmt.Fprintf(stderr, "volume-delete: no progress for %s, waiting on %s (deleted %d of %d objects)\n", idle.Round(time.Millisecond), at, n, of)
			}
		}
	}
	for {
		if lastErr != nil && time.Since(lastProgress) >= bound {
			return nil, stalled(lastErr)
		}
		object = "listing or HEAD"
		batch, cancel := context.WithDeadline(ctx, minTime(time.Now().Add(bound), lastProgress.Add(bound)))
		stop, reported := make(chan struct{}), make(chan struct{})
		go func() { defer close(reported); reportStalls(stop) }()
		skipped, err := cat.DeleteVolume(batch, ref, auth, func(p layout.DeleteProgress) {
			mu.Lock()
			defer mu.Unlock()
			if p.Object == "" {
				present := make(map[string]bool, len(p.Objects))
				for _, rel := range p.Objects {
					known[rel] = true
					present[rel] = true
				}
				// A lost delete answer may have removed the object. Its absence
				// in the next complete listing is progress too.
				for rel := range known {
					if !present[rel] && !done[rel] {
						done[rel] = true
						lastProgress = time.Now()
					}
				}
				total = len(known)
			} else {
				object = p.Object
				if p.Done && !done[p.Object] {
					done[p.Object] = true
					lastProgress = time.Now()
				}
			}
		})
		cancel()
		close(stop)
		<-reported // prompt: the reporter never blocks on stderr
		fmt.Fprintf(stderr, "volume-delete: deleted %d of %d objects\n", len(done), total)
		for _, rn := range skipped {
			skippedSet[rn] = true
		}
		if err == nil {
			all := make([]layout.RootName, 0, len(skippedSet))
			for rn := range skippedSet {
				all = append(all, rn)
			}
			return all, nil
		}
		policy, _ := chunkAnswer(err)
		// This is reconciliation of the same full volume ID under the same
		// deletion reservation, never admission of a second operation.
		transient := policy.Retryable && (chunkTransportFailure(err) || errors.Is(err, context.DeadlineExceeded))
		if !transient {
			return nil, err
		}
		remaining := bound - time.Since(lastProgress)
		if remaining <= 0 || ctx.Err() != nil {
			return nil, stalled(err)
		}
		lastErr = err
		pause := min(100*time.Millisecond, remaining)
		timer := time.NewTimer(pause)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil, ctx.Err()
		case <-timer.C:
		}
	}
}
