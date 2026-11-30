//go:build !swblock_lab_bigvol

package geometry

// newVolumeCap is the release cap on a new volume (MaxNewVolumeBytes).
const newVolumeCap uint64 = 256 << 30

// LabBigVolume is false in a release build: the 256 GiB create cap and the
// local headroom check at create both hold.
const LabBigVolume = false
