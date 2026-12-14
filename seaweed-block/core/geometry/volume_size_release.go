//go:build !swblock_lab_bigvol

package geometry

// newVolumeCap is the release cap on a new volume (MaxNewVolumeBytes).
const newVolumeCap uint64 = 1 << 40

// LabBigVolume is false in a release build: the 1 TiB create cap and the
// local headroom check at create both hold.
const LabBigVolume = false
