package master

import (
	"cmp"
	"fmt"
)

// WhyItStays says why the launcher leaves a replica as it is that is not planned
// and not of a volume that this blockmaster deleted, and what to do. layoutID is
// that of the replica. If there is no record of its volume, it is no leftover:
// blockmaster was started on an empty lifecycle store, or on an older copy of it,
// and the volume may be in use.
func (h *Host) WhyItStays(namespace, deployment, volumeID, layoutID string) string {
	rec, recorded := h.Lifecycle().Volumes.GetVolume(volumeID)
	if volumeID != "" && !recorded {
		return fmt.Sprintf("blockmaster: volume=%q has replicas in Kubernetes and no record here: they stay as they are, and until this is settled the launcher starts no replica of any volume (logged once). If blockmaster was started on an empty or older --lifecycle-store, start it on the directory that has the volume. If the volume is gone for good, delete its Deployments", volumeID)
	}
	why, cure := "no such place for the volume", "If the volume is just being deleted, the replica can go by itself. Else look first where the volume runs now, and only if this replica is not the one in use"
	if rec.Spec.LayoutID != layoutID {
		why = fmt.Sprintf("another volume of that name: its layout id is %s, that of the replica %s", cmp.Or(rec.Spec.LayoutID, "none"), cmp.Or(layoutID, "none"))
		cure = "If the volume of the replica is gone for good"
	}
	return fmt.Sprintf("blockmaster: volume=%q has the replica %s in Kubernetes, and here is %s: it stays as it is, and until this is settled the launcher starts no replica of any volume (logged once). If blockmaster was started on a wrong or older --lifecycle-store, start it on the directory that has the volume. %s: kubectl -n %s delete deployment %s",
		volumeID, deployment, why, cure, namespace, deployment)
}

// LogWhatStays logs the lines of one launcher pass that the last pass did not
// have. So each is logged once, and again if what it is about was gone.
func (h *Host) LogWhatStays(lines []string) {
	now := map[string]bool{}
	for _, line := range lines {
		if !h.whatStays[line] && !now[line] {
			h.log.Print(line)
		}
		now[line] = true
	}
	h.whatStays = now
}
