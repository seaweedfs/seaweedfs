package repl_util

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestSkipRemoteOnly(t *testing.T) {
	remote := func(extended map[string][]byte) *filer_pb.Entry {
		return &filer_pb.Entry{RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4}, Extended: extended}
	}
	tests := []struct {
		name     string
		entry    *filer_pb.Entry
		wantSkip bool
		wantErr  bool
	}{
		{name: "remote-only", entry: remote(nil), wantSkip: true},
		{name: "remote-only SSE-S3", entry: remote(map[string][]byte{s3_constants.SeaweedFSSSES3Key: {0x01}}), wantSkip: true},
		{name: "remote-only SSE-C", entry: remote(map[string][]byte{s3_constants.SeaweedFSSSEIV: {0x01}}), wantErr: true},
		{name: "remote-only conflicting SSE", entry: remote(map[string][]byte{
			s3_constants.SeaweedFSSSES3Key: {0x01},
			s3_constants.SeaweedFSSSEIV:    {0x01},
		}), wantErr: true},
		{name: "cached", entry: &filer_pb.Entry{
			RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4},
			Chunks:      []*filer_pb.FileChunk{{FileId: "1,aa", Size: 4}},
		}},
		{name: "inline", entry: &filer_pb.Entry{RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4}, Content: []byte("data")}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			skip, err := SkipRemoteOnly("file", tt.entry)
			if skip != tt.wantSkip || (err != nil) != tt.wantErr {
				t.Fatalf("got skip=%v err=%v, want skip=%v err=%v", skip, err, tt.wantSkip, tt.wantErr)
			}
		})
	}
}
