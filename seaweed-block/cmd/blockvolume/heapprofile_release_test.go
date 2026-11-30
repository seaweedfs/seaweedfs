//go:build !swblock_lab_bigvol

package main

import (
	"strings"
	"testing"
)

func TestHeapProfileFlagAbsentFromRelease(t *testing.T) {
	_, err := parseFlags([]string{"--heap-profile-dir", t.TempDir()})
	if err == nil || !strings.Contains(err.Error(), "flag provided but not defined") {
		t.Fatalf("release accepted lab flag: %v", err)
	}
}
