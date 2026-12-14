package geometry

import (
	"errors"
	"strings"
	"testing"
)

// The size cap follows the cluster's format level: at level 0 a new volume
// is held to 256 GiB (a larger one is refused typed, naming the cure); at
// level 1 a volume above 256 GiB is admitted. Both hold in any build.
func TestANewVolumeAboveTheLegacyBoundNeedsFormatLevel1(t *testing.T) {
	const legacy = uint64(256) << 30
	if err := ValidateNewVolumeSizeAtLevel(legacy, 0); err != nil {
		t.Fatalf("256 GiB at level 0: %v, want admitted", err)
	}
	for _, over := range []uint64{4096, 4 << 20, legacy} {
		err := ValidateNewVolumeSizeAtLevel(legacy+over, 0)
		if !errors.Is(err, ErrSizeRequiresFormatLevel1) || !strings.Contains(err.Error(), "finalize-format") {
			t.Fatalf("256 GiB + %d at level 0: %v, want %v naming finalize-format", over, err, ErrSizeRequiresFormatLevel1)
		}
		if err := ValidateNewVolumeSizeAtLevel(legacy+over, 1); err != nil {
			t.Fatalf("256 GiB + %d at level 1: %v, want admitted", over, err)
		}
	}
}
