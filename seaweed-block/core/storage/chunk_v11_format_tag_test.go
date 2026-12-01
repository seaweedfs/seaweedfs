package storage

import (
	"testing"

	"github.com/seaweedfs/seaweed-block/core/geometry"
	"github.com/seaweedfs/seaweed-block/internal/buildinfo"
)

// The draft v1.1 format follows its own tag (swblock_v11_format) alone: the
// lab cap tag (swblock_lab_bigvol) does not turn it on, and a build that runs
// it names itself in its revision (the image refusal keys on that). CI runs
// this with no tag, with each tag alone and with both.
func TestV11FormatFollowsItsOwnTagAlone(t *testing.T) {
	if chunkV11FormatBuild != buildinfo.V11FormatDraft {
		t.Fatalf("v1.1 format %v, but the build's format tag says %v (cap tag %v)", chunkV11FormatBuild, buildinfo.V11FormatDraft, geometry.LabBigVolume)
	}
}
