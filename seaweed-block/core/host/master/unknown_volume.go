package master

import (
	"cmp"
	"fmt"
)

// LeaveUnknownVolume reports whether the launcher has to leave the replicas of a
// volume as they are because this blockmaster has no record of the volume, and
// did not delete it. They are no leftover then. Blockmaster was started on an empty
// lifecycle store, or on an older copy of it, and the volume may be in use.
func (h *Host) LeaveUnknownVolume(volumeID string) bool {
	if stores := h.Lifecycle(); stores != nil {
		if _, recorded := stores.Volumes.GetVolume(volumeID); recorded {
			return false
		}
	}
	if _, logged := h.unknownVolumes.LoadOrStore(volumeID, true); !logged {
		h.log.Printf("blockmaster: volume=%q has replicas in Kubernetes and no record here: they stay as they are, and until this is settled the launcher starts no replica of any volume (logged once). If blockmaster was started on an empty or older --lifecycle-store, start it on the directory that has the volume. If the volume is gone for good, delete its Deployments", volumeID)
	}
	return true
}

// LeaveReplica says once why the launcher leaves the replica of a volume as it
// is that has a record here, and what to do. layoutID is that of the replica.
func (h *Host) LeaveReplica(namespace, deployment, volumeID, layoutID string) {
	why, cure := "no such place for the volume", "Else look first where the volume runs now, and only if this replica is not the one in use"
	if rec, _ := h.Lifecycle().Volumes.GetVolume(volumeID); rec.Spec.LayoutID != layoutID {
		why = fmt.Sprintf("another volume of that name: its layout id is %s, that of the replica %s", cmp.Or(rec.Spec.LayoutID, "none"), cmp.Or(layoutID, "none"))
		cure = "If the volume of the replica is gone for good"
	}
	line := fmt.Sprintf("blockmaster: volume=%q has the replica %s in Kubernetes, and here is %s: it stays as it is, and until this is settled the launcher starts no replica of any volume (logged once). If blockmaster was started on a wrong or older --lifecycle-store, start it on the directory that has the volume. %s: kubectl -n %s delete deployment %s",
		volumeID, deployment, why, cure, namespace, deployment)
	if _, logged := h.leftReplicas.LoadOrStore(line, true); !logged {
		h.log.Print(line)
	}
}
