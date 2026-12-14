package chunkstore

import "github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"

// SnapshotInfoFromHead is a snapshot request's answer from HEAD's record
// of the name: its root, cut position, dependents and retention facts (as
// recorded when it was named, so a replay after later cuts answers the
// same), and the HEAD that holds it.
func SnapshotInfoFromHead(volumeID, name string, h layout.Head) SnapshotInfo {
	s := h.Snapshots[name]
	if b := s.Meta.Operation; b != nil {
		h.Gen, h.Epoch = b.Generation, b.Epoch
		// Dependents are added after creation; they are not part of the original
		// create outcome replayed by an operation receipt.
		s.Dependents = nil
	}
	return SnapshotInfo{
		VolumeID: volumeID, Name: name, Root: s.Root.String(), Dependents: s.Dependents,
		HeadGen: h.Gen, HeadEpoch: h.Epoch, CutLSN: s.Position, State: SnapActive,
		Class: s.Meta.Class, CreatedNs: s.Meta.CreatedNs, ExpiresAtNs: s.Meta.ExpiresNs, Labels: s.Meta.Labels,
		ManifestBytes: s.ManifestBytes,
	}
}
