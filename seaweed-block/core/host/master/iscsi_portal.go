package master

import "strings"

// ISCSITarget returns the address at which the primary of a volume takes iSCSI
// logins, as that primary reported it, for the target name of the volume: a
// prefix, a colon and the volume id (lifecycle.TargetName). The address is ""
// while the volume has no primary or its primary has not reported one lately.
// known is false for a name that no volume has.
func (h *Host) ISCSITarget(name string) (addr string, known bool) {
	volumeID := name[strings.LastIndexByte(name, ':')+1:]
	line, ok := h.Publisher().VolumeAuthorityLine(volumeID)
	if !ok || !line.Assigned {
		known = len(h.replicaSlotsFor(volumeID)) > 0
		if stores := h.Lifecycle(); stores != nil && !known {
			_, known = stores.Volumes.GetVolume(volumeID) // it has no nodes yet
		}
		return "", known
	}
	// Never the claim of another replica, nor of another server that has the
	// same replica id (INV-AUTH-HOLDER-IDENTITY-001).
	_, slot, _ := h.holderSlotFact(volumeID, line.ReplicaID, line.Epoch)
	known = true
	for _, f := range slot.Frontends {
		if f.Protocol != "iscsi" {
			continue
		}
		if f.IQN == name {
			return f.Addr, true
		}
		known = false // the volume has another name
	}
	return "", known
}
