//go:build !swblock_lab_bigvol

package geometry

import (
	"errors"
	"testing"
)

// In a release build a new volume of 1 TiB (262,144 chunks of 4 MiB) is
// created at format level 1; one block or one chunk more is refused, naming
// the maximum.
func TestANewVolumeOfOneTiBIsCreated(t *testing.T) {
	const oneTiB = uint64(1) << 40
	if err := ValidateNewVolumeSizeAtLevel(oneTiB, 1); err != nil {
		t.Fatalf("a new volume of 1 TiB at level 1 is refused: %v", err)
	}
	for _, over := range []uint64{4096, 4 << 20} {
		if err := ValidateNewVolumeSizeAtLevel(oneTiB+over, 1); !errors.Is(err, ErrVolumeTooLarge) {
			t.Fatalf("a new volume of 1 TiB + %d bytes: %v, want %v", over, err, ErrVolumeTooLarge)
		}
	}
}

// A build without the lab tag keeps the release cap: 1 TiB.
func TestReleaseBuildKeepsTheCreateCap(t *testing.T) {
	if LabBigVolume || MaxNewVolumeBytes != 1<<40 {
		t.Fatalf("release build: LabBigVolume %v, MaxNewVolumeBytes %d; want false and 1 TiB", LabBigVolume, MaxNewVolumeBytes)
	}
}
