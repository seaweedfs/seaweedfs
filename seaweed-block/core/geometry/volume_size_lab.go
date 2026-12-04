//go:build swblock_lab_bigvol

package geometry

// newVolumeCap in a lab build is the format's own limit: the scale
// rehearsals create volumes above the release cap. Never a release build
// (CI refuses the tag in every image and release build).
const newVolumeCap uint64 = MaxVolumeBytes

// LabBigVolume is true in a lab build: the release create cap is lifted and
// the local headroom check at create only warns.
const LabBigVolume = true
