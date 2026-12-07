package master

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/authority"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// VolumeDeleteAuthority binds the layout delete's two authority operations
// to its lifecycle volume and existing deletion token.
func (h *Host) VolumeDeleteAuthority(volume, token string) *volumeDeleteAuthority {
	return &volumeDeleteAuthority{host: h, volume: volume, token: token}
}

type volumeDeleteAuthority struct {
	host          *Host
	volume, token string
}

func (a *volumeDeleteAuthority) Reserve(ctx context.Context) error {
	h := a.host
	h.workspaceMu.Lock()
	defer h.workspaceMu.Unlock()
	return a.reserveLocked(ctx)
}

// reserveLocked keeps reservation and its answer classification in the same
// workspace critical section. Callers must hold host.workspaceMu.
func (a *volumeDeleteAuthority) reserveLocked(ctx context.Context) error {
	h := a.host
	if h.lifecycle == nil {
		return errors.New("workspace delete: lifecycle store unavailable")
	}
	// persist runs under the publisher's lock: each durable write's line,
	// with the epoch, is written once the reservation returns. Only a write
	// that changed the reservation is a step (after a master restart the same
	// delete persists its unchanged reservation again), or one confirming a
	// step whose earlier write ended unconfirmed.
	before, held := h.lifecycle.Deletions.Get(a.volume)
	var admitted, committed *lifecycle.DeletionReservation
	var admittedAt, committedAt time.Time
	defer func() {
		if admitted == nil && committed == nil {
			return
		}
		epoch := h.authorityEpoch(a.volume)
		if admitted != nil {
			h.logDeleteStep(deleteStepRecorded, a.volume, admitted.Tokens, epoch, admitted.State, admittedAt)
		}
		if committed != nil {
			h.logDeleteStep(deleteStepCommitted, a.volume, committed.Tokens, epoch, committed.State, committedAt)
		}
	}()
	persist := func() error {
		r, err := h.lifecycle.Deletions.Admit(a.volume, a.token)
		if err != nil {
			h.noteUnconfirmedDeleteStepLocked(deleteStepRecorded, a.volume, a.token)
			return err
		}
		if recorded, _ := newReservationSteps(before, held, r, a.token); h.confirmedDeleteStepLocked(deleteStepRecorded, a.volume, a.token, recorded) {
			admitted, admittedAt = &r, time.Now()
		}
		c, err := h.lifecycle.Deletions.Commit(a.volume, a.token)
		if err != nil {
			h.noteUnconfirmedDeleteStepLocked(deleteStepCommitted, a.volume, a.token)
			return err
		}
		if _, now := newReservationSteps(before, held, c, a.token); h.confirmedDeleteStepLocked(deleteStepCommitted, a.volume, a.token, now) {
			committed, committedAt = &c, time.Now()
		}
		return nil
	}
	// The delete without the holder's acknowledgement (a live lease does
	// not refuse the reservation, which stops every grant) is admitted only
	// in stage 1, while the master's record still awaits a replica store:
	// the primary serves nothing until every store is recorded. The record
	// is marked durably first, in the lock that ends the wait, and the mark
	// freezes it in stage 1, so the primary never starts serving. Past stage
	// 1 (also while creation has not been recorded as ended: the volume may
	// be serving) the live-lease refusal stays; a broken primary's lease
	// ends by itself, and the ordinary delete then applies.
	if h.attest != nil {
		marked, err := h.attest.markDeleteWithoutAck(a.volume, h.replicaSlotsFor(a.volume))
		if err != nil {
			return fmt.Errorf("workspace delete: record the delete without acknowledgement: %w", err)
		}
		if marked {
			return h.Publisher().ReserveNeverCreatedWorkspaceDeletion(ctx, a.volume, persist)
		}
	}
	return h.Publisher().ReserveWorkspaceDeletion(ctx, a.volume, persist)
}

func (a *volumeDeleteAuthority) NoLiveLease(ctx context.Context) error {
	if a.host.lifecycle == nil || !a.host.lifecycle.Deletions.CommittedSnapshot(a.volume) {
		return errors.New("workspace delete: committed reservation required")
	}
	return a.host.Publisher().NoLiveWorkspaceLease(ctx, a.volume)
}

// ReserveVolumeDeletion exposes the same committed reservation used by startup
// and every positive lease writer. It does not reuse abortable admission.
func (s *services) ReserveVolumeDeletion(ctx context.Context, req *control.MarkVolumeDeletingRequest) (*control.MarkVolumeDeletingResponse, error) {
	if req.GetVolumeId() == "" || req.GetToken() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and token are required")
	}
	s.host.workspaceMu.Lock()
	defer s.host.workspaceMu.Unlock()
	if err := s.host.VolumeDeleteAuthority(req.GetVolumeId(), req.GetToken()).reserveLocked(ctx); err != nil {
		if errors.Is(err, authority.ErrWorkspaceDeleteRefused) {
			line, ok := s.host.Publisher().VolumeAuthorityLine(req.GetVolumeId())
			if ok && line.Assigned && s.host.stoppedCleanly(req.GetVolumeId(), line) {
				// A verified clean stop has no serving holder to stop again.
				// The unchanged reservation guard still waits out the lease.
				return nil, deleteLeaseBarrierError(err)
			}
			return nil, status.Errorf(codes.FailedPrecondition, "reserve volume deletion: %v", err)
		}
		return nil, status.Errorf(codes.Unavailable, "reserve volume deletion: %v", err)
	}
	_, known := s.host.lifecycle.Volumes.GetVolume(req.GetVolumeId())
	return &control.MarkVolumeDeletingResponse{Known: known, State: lifecycle.ReservationCommitted}, nil
}

// CheckVolumeNoLiveLease reads the master's authoritative barrier at the
// delete's CAS boundary, including granted-but-unclaimed lines.
func (s *services) CheckVolumeNoLiveLease(ctx context.Context, req *control.MarkVolumeDeletingRequest) (*control.MarkVolumeDeletingResponse, error) {
	if req.GetVolumeId() == "" || req.GetToken() == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and token are required")
	}
	if err := s.host.VolumeDeleteAuthority(req.GetVolumeId(), req.GetToken()).NoLiveLease(ctx); err != nil {
		return nil, deleteLeaseBarrierError(err)
	}
	_, known := s.host.lifecycle.Volumes.GetVolume(req.GetVolumeId())
	return &control.MarkVolumeDeletingResponse{Known: known, State: lifecycle.ReservationCommitted}, nil
}

// Project the deletion's dated lease barrier without forced-move advice. The
// detail distinguishes a clean-stop Reserve refusal from a serving holder;
// it changes only the answer, never admission or persistence.
func deleteLeaseBarrierError(err error) error {
	text := err.Error()
	if _, rest, ok := strings.Cut(text, "workspace delete: live until "); ok {
		if stamp, _, ok := strings.Cut(rest, ": "); ok {
			if _, parseErr := time.Parse(time.RFC3339Nano, stamp); parseErr != nil {
				return workspaceError(err)
			}
			text = "workspace delete: live until " + stamp + ": lease expiry plus clock-skew margin has not elapsed"
			return leaseRefusal(text, control.WorkspaceLeaseRefusal_BARRIER, 0)
		}
	}
	return workspaceError(err)
}
