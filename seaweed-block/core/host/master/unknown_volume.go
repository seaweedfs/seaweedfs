package master

// LeaveUnknownVolume reports whether the launcher has to leave the replicas of a
// volume as they are: this blockmaster has no record of the volume, and none of
// its deletion. They are no leftover then. Blockmaster was started on an empty
// lifecycle store, or on an older copy of it, and the volume may be in use.
func (h *Host) LeaveUnknownVolume(volumeID string) bool {
	if stores := h.Lifecycle(); stores != nil {
		if _, recorded := stores.Volumes.GetVolume(volumeID); recorded || h.VolumeDeleted(volumeID) {
			return false
		}
	}
	if _, logged := h.unknownVolumes.LoadOrStore(volumeID, true); !logged {
		h.log.Printf("blockmaster: volume=%q has replicas in Kubernetes and no record here: they stay as they are, and until this is settled the launcher starts no replica of any volume (logged once). If blockmaster was started on an empty or older --lifecycle-store, start it on the directory that has the volume. If the volume is gone for good, delete its Deployments", volumeID)
	}
	return true
}

// VolumeDeleted reports whether the deletion of a volume is on record, or was
// done since this blockmaster started and the volume not made again.
func (h *Host) VolumeDeleted(volumeID string) bool {
	stores := h.Lifecycle()
	if stores == nil {
		return false
	}
	_, recorded := stores.Volumes.GetVolume(volumeID)
	return stores.Deletions.Reserved(volumeID) || !recorded && stores.Volumes.Deleted(volumeID)
}
