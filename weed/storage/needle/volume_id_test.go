package needle

import (
	"errors"
	"math"
	"strconv"
	"testing"
)

func TestNewVolumeId(t *testing.T) {
	if _, err := NewVolumeId("1"); err != nil {
		t.Error(err)
	}

	if _, err := NewVolumeId("a"); err != nil {
		t.Logf("a is not legal volume id, %v", err)
	}
}

func TestNewVolumeId_Bounds(t *testing.T) {
	valid := []struct {
		input string
		want  VolumeId
	}{
		{"0", 0},
		{"1", 1},
		{"4294967295", VolumeId(math.MaxUint32)},
	}
	for _, tc := range valid {
		got, err := NewVolumeId(tc.input)
		if err != nil {
			t.Errorf("NewVolumeId(%q) unexpected error: %v", tc.input, err)
			continue
		}
		if got != tc.want {
			t.Errorf("NewVolumeId(%q) = %d, want %d", tc.input, got, tc.want)
		}
	}

	overflow := []string{
		"4294967296",
		"4294967297",
		"18446744073709551615",
		"18446744073709551616",
	}
	for _, input := range overflow {
		got, err := NewVolumeId(input)
		if !errors.Is(err, strconv.ErrRange) {
			t.Errorf("NewVolumeId(%q) = (%d, %v), want strconv.ErrRange", input, got, err)
		}
		if got != 0 {
			t.Errorf("NewVolumeId(%q) returned volume id %d on error, want 0", input, got)
		}
	}

	invalid := []string{"-1", "a", ""}
	for _, input := range invalid {
		got, err := NewVolumeId(input)
		if err == nil {
			t.Errorf("NewVolumeId(%q) = (%d, nil), want error", input, got)
		}
		if got != 0 {
			t.Errorf("NewVolumeId(%q) returned volume id %d on error, want 0", input, got)
		}
	}
}

func TestVolumeId_String(t *testing.T) {
	if str := VolumeId(10).String(); str != "10" {
		t.Errorf("to string failed")
	}

	vid := VolumeId(11)
	if str := vid.String(); str != "11" {
		t.Errorf("to string failed")
	}

	pvid := &vid
	if str := pvid.String(); str != "11" {
		t.Errorf("to string failed")
	}
}

func TestVolumeId_Next(t *testing.T) {
	if vid := VolumeId(10).Next(); vid != VolumeId(11) {
		t.Errorf("get next volume id failed")
	}

	vid := VolumeId(11)
	if new := vid.Next(); new != 12 {
		t.Errorf("get next volume id failed")
	}

	pvid := &vid
	if new := pvid.Next(); new != 12 {
		t.Errorf("get next volume id failed")
	}
}
