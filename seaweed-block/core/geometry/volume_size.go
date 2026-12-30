// Package geometry defines shared volume capacity limits at creation boundaries.
package geometry

import (
	"errors"
	"fmt"
)

// MaxVolumeBytes is the uint32-LBA limit with the supported 4-KiB IO unit.
// This byte cap assumes that IO unit: support for another block size must
// enforce min(MaxVolumeBytes, (2^32-1)*blockSize) at creation as well.
const MaxVolumeBytes uint64 = (16 << 40) - 4096

// MaxNewVolumeBytes is the largest volume this release creates (CreateVolume
// and a cluster spec's volumes). It is checked only where a volume is
// created, so a volume that already exists keeps opening under
// MaxVolumeBytes. A restore target takes its source's size.
//
// 1 TiB is 262,144 chunks of 4 MiB. A cut's commit checks its chunks
// before the HEAD update, under the cut's own time limit, and the bounded
// HEAD step does constant work whatever the chunk count (the fixed-limits
// table in docs/design/invariants.md); the 1 TiB gate rows measure it.
//
// A lab build (the swblock_lab_bigvol tag, volume_size_lab.go) raises it to
// MaxVolumeBytes for scale rehearsals; a release build never carries that tag.
const MaxNewVolumeBytes uint64 = newVolumeCap

// MaxLegacyFormatVolumeBytes is the largest new volume at cluster format
// level 0. A volume created there keeps the v1.0 store format, whose map
// checkpoint refuses a volume with a chunk layer above 256 GiB; a larger one
// needs format level 1 (the finalize), which creates the v1.1 format.
const MaxLegacyFormatVolumeBytes uint64 = 256 << 30

// ErrSizeRequiresFormatLevel1 refuses a new volume above
// MaxLegacyFormatVolumeBytes while the cluster's format level is 0.
var ErrSizeRequiresFormatLevel1 = errors.New("size_requires_format_level_1")

// ValidateNewVolumeSizeAtLevel is ValidateNewVolumeSize at the cluster's
// format level: below level 1 a new volume is also held to
// MaxLegacyFormatVolumeBytes (in any build), refused typed with the cure.
// There is no forced upgrade.
func ValidateNewVolumeSizeAtLevel(size uint64, level uint32) error {
	if err := ValidateNewVolumeSize(size); err != nil {
		return err
	}
	if level < 1 && size > MaxLegacyFormatVolumeBytes {
		return fmt.Errorf("%w: %d bytes exceeds the maximum of %d bytes at cluster format level 0; finalize the v1.1 format (sw-block cluster finalize-format) for volumes up to %d bytes", ErrSizeRequiresFormatLevel1, size, MaxLegacyFormatVolumeBytes, MaxNewVolumeBytes)
	}
	return nil
}

// ErrVolumeTooLarge refuses a new volume above MaxNewVolumeBytes.
var ErrVolumeTooLarge = errors.New("volume too large")

// ValidateNewVolumeSize refuses a new volume above MaxNewVolumeBytes; the
// error names the maximum.
func ValidateNewVolumeSize(size uint64) error {
	if size > MaxNewVolumeBytes {
		return fmt.Errorf("%w: %d bytes exceeds the maximum of %d bytes", ErrVolumeTooLarge, size, MaxNewVolumeBytes)
	}
	return ValidateVolumeSize(size)
}

// ValidateVolumeSize rejects an unsupported capacity before any allocation or
// durable create. Division also makes block geometry checks overflow-safe.
func ValidateVolumeSize(size uint64) error {
	if size > MaxVolumeBytes {
		return fmt.Errorf("volume size %d exceeds maximum %d bytes (16 TiB - 4 KiB; uint32 LBA)", size, MaxVolumeBytes)
	}
	return nil
}

// ValidateBlockGeometry checks the original values before narrowing or I/O.
func ValidateBlockGeometry(blocks, blockSize uint64) error {
	if blocks > uint64(^uint32(0)) {
		return fmt.Errorf("block count %d exceeds uint32", blocks)
	}
	if blockSize == 0 || blockSize > uint64(^uint32(0)) {
		return fmt.Errorf("invalid block size %d", blockSize)
	}
	// Division prevents an oversized product from wrapping before admission.
	if blocks > MaxVolumeBytes/blockSize {
		return fmt.Errorf("volume geometry %d x %d exceeds maximum %d bytes (16 TiB - 4 KiB; uint32 LBA)", blocks, blockSize, MaxVolumeBytes)
	}
	return nil
}
