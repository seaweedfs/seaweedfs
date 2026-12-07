package master

import (
	"strings"
	"time"
)

// The steps of a volume delete that write one structured line each, after
// the step is durable (never before; a refused delete writes none):
//   - reservation_recorded: the deletion reservation admitted the delete's
//     request id;
//   - reservation_committed: the reservation is permanent (the delete's
//     committed answer);
//   - volume_retired: the master's metadata of the deleted volume is removed.
//
// Every line has the same fields: volume, request_id (the reservation's
// tokens), epoch (the volume's authority line when the step was decided, 0
// with none), state (the reservation's state after the step, or retired) and
// at (when the step was durable).
const (
	deleteStepRecorded  = "reservation_recorded"
	deleteStepCommitted = "reservation_committed"
	deleteStepRetired   = "volume_retired"
)

func (h *Host) logDeleteStep(step, volume string, requestIDs []string, epoch uint64, state string) {
	h.log.Printf("blockmaster: delete step=%s volume=%q request_id=%q epoch=%d state=%s at=%s",
		step, volume, strings.Join(requestIDs, ","), epoch, state, time.Now().UTC().Format(time.RFC3339Nano))
}

// authorityEpoch is the epoch of the volume's authority line, 0 with none.
// It takes the publisher's lock: never call it under that lock (inside a
// reservation's persist callback).
func (h *Host) authorityEpoch(volume string) uint64 {
	if line, ok := h.Publisher().VolumeAuthorityLine(volume); ok {
		return line.Epoch
	}
	return 0
}
