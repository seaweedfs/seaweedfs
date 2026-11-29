package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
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
func chunkVolumeDelete(args []string, stdout, stderr io.Writer) int {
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

func (m *masterAuthority) Reserve(ctx context.Context) error {
	_, err := m.lc.ReserveVolumeDeletion(ctx, m.req)
	return authorityErr(err)
}

func (m *masterAuthority) NoLiveLease(ctx context.Context) error {
	_, err := m.lc.CheckVolumeNoLiveLease(ctx, m.req)
	return authorityErr(err)
}

// authorityErr: FailedPrecondition and InvalidArgument are definite
// refusals; anything else (unavailable, deadline, a lost response) leaves
// the outcome unknown and a rerun decides.
func authorityErr(err error) error {
	switch status.Code(err) {
	case codes.OK:
		return nil
	case codes.FailedPrecondition, codes.InvalidArgument:
		return fmt.Errorf("%w: %v", chunkstore.ErrNotAdmitted, err)
	}
	return err
}

// deleteVolumeWithProgress repeats the existing resumable kernel operation.
// There is no new durable cursor: each sweep lists what remains. A confirmed
// removal extends the no-progress window; an expired sweep alone does not end
// a growing delete. Errors and progress use stderr, leaving stdout one answer.
func deleteVolumeWithProgress(ctx context.Context, cat *chunkstore.BCatalog, ref chunkstore.VolumeRef, auth layout.DeleteAuthority, bound time.Duration, stderr io.Writer) ([]layout.RootName, error) {
	done := map[string]bool{}
	known := map[string]bool{}
	total := 0
	object := "listing or HEAD"
	lastProgress := time.Now()
	skippedSet := map[layout.RootName]bool{}
	var lastErr error
	stalled := func(err error) error {
		return &chunkstore.CatalogError{Code: "unavailable", Retryable: true, Message: fmt.Sprintf("deleted %d of %d objects; no progress at %s; retry with the same --request-id", len(done), total, object), Err: err}
	}
	for {
		if lastErr != nil && time.Since(lastProgress) >= bound {
			return nil, stalled(lastErr)
		}
		object = "listing or HEAD"
		batch, cancel := context.WithDeadline(ctx, minTime(time.Now().Add(bound), lastProgress.Add(bound)))
		skipped, err := cat.DeleteVolume(batch, ref, auth, func(p layout.DeleteProgress) {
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
		transient := errors.Is(err, context.DeadlineExceeded) || status.Code(err) == codes.DeadlineExceeded || status.Code(err) == codes.Unavailable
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
