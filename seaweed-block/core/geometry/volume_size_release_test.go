//go:build !swblock_lab_bigvol

package geometry

import "testing"

// A build without the lab tag keeps the release cap: 256 GiB.
func TestReleaseBuildKeepsTheCreateCap(t *testing.T) {
	if LabBigVolume || MaxNewVolumeBytes != 256<<30 {
		t.Fatalf("release build: LabBigVolume %v, MaxNewVolumeBytes %d; want false and 256 GiB", LabBigVolume, MaxNewVolumeBytes)
	}
}
