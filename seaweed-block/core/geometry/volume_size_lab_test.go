//go:build swblock_lab_bigvol

package geometry

import "testing"

// A lab build lifts the create cap to the format's limit, and no further.
func TestLabBuildLiftsTheCreateCap(t *testing.T) {
	if !LabBigVolume || MaxNewVolumeBytes != MaxVolumeBytes {
		t.Fatalf("lab build: LabBigVolume %v, MaxNewVolumeBytes %d; want true and %d", LabBigVolume, MaxNewVolumeBytes, MaxVolumeBytes)
	}
	if err := ValidateNewVolumeSize(64 << 40); err == nil {
		t.Fatal("64 TiB is above the format's limit and must stay refused")
	}
	if err := ValidateNewVolumeSize(10 << 40); err != nil {
		t.Fatalf("10 TiB in a lab build: %v", err)
	}
}
