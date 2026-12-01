package util

import (
	"errors"
	"testing"
)

func TestParseMinFreeSpaceRejectsNaN(t *testing.T) {
	value, err := ParseMinFreeSpace("NaN")
	if !errors.Is(err, ErrMinFreeSpaceBadValue) || value != nil {
		t.Fatalf("got %v, %v; want invalid percentage", value, err)
	}
	for _, input := range []string{"0", "42.5", "100"} {
		if _, err := ParseMinFreeSpace(input); err != nil {
			t.Errorf("valid percentage %q: %v", input, err)
		}
	}
}
