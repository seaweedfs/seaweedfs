package master

import (
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

// The steps of a volume delete that write one structured line each, after
// the step is durable (never before; a refused delete writes none, and so
// does a rerun that changes nothing):
//   - reservation_recorded: the deletion reservation admitted the delete's
//     request id;
//   - reservation_committed: the reservation is permanent (the delete's
//     committed answer);
//   - volume_retired: the master's metadata of the deleted volume is removed.
//
// Every line has the same fields: volume, request_id (the reservation's
// tokens), epoch (the volume's authority line once the step's write is done,
// 0 with none), state (the reservation's state after the step, or retired) and
// at (when the step's write completed, captured at that write).
const (
	deleteStepRecorded  = "reservation_recorded"
	deleteStepCommitted = "reservation_committed"
	deleteStepRetired   = "volume_retired"
)

func (h *Host) logDeleteStep(step, volume string, requestIDs []string, epoch uint64, state string, at time.Time) {
	h.log.Printf("blockmaster: delete step=%s volume=%q request_id=%q epoch=%d state=%s at=%s",
		step, volume, strings.Join(requestIDs, ","), epoch, state, at.UTC().Format(time.RFC3339Nano))
}

// newReservationSteps reports the delete steps one reservation write took,
// against the reservation before it (held: there was one): recorded when the
// write added token, committed when it moved the reservation to committed.
// The store persists a rerun's unchanged state too; such a write took neither.
func newReservationSteps(before lifecycle.DeletionReservation, held bool, after lifecycle.DeletionReservation, token string) (recorded, committed bool) {
	recorded = !(held && slices.Contains(before.Tokens, token)) && slices.Contains(after.Tokens, token)
	committed = !(held && before.State == lifecycle.ReservationCommitted) && after.State == lifecycle.ReservationCommitted
	return recorded, committed
}

func deleteStepKey(step, volume, token string) string { return step + "|" + volume + "|" + token }

// noteUnconfirmedDeleteStepLocked records a step whose reservation write
// failed: with an unknown outcome the store keeps the change in memory, so a
// later write of the same step reads as unchanged. Callers hold workspaceMu.
func (h *Host) noteUnconfirmedDeleteStepLocked(step, volume, token string) {
	if h.deleteStepsUnconfirmed == nil {
		h.deleteStepsUnconfirmed = map[string]bool{}
	}
	h.deleteStepsUnconfirmed[deleteStepKey(step, volume, token)] = true
}

// confirmedDeleteStepLocked reports whether a confirmed reservation write
// logs step: it changed the reservation (took), or an earlier write of the
// same step ended unconfirmed. Callers hold workspaceMu.
func (h *Host) confirmedDeleteStepLocked(step, volume, token string, took bool) bool {
	k := deleteStepKey(step, volume, token)
	unconfirmed := h.deleteStepsUnconfirmed[k]
	delete(h.deleteStepsUnconfirmed, k)
	return took || unconfirmed
}

// authorityEpoch is the epoch of the volume's authority line, 0 with none.
// It takes the publisher's lock: never call it under that lock (inside a
// reservation's persist callback). It is read after the reservation's write:
// from then on the publisher mints no epoch for the volume.
func (h *Host) authorityEpoch(volume string) uint64 {
	if line, ok := h.Publisher().VolumeAuthorityLine(volume); ok {
		return line.Epoch
	}
	return 0
}
