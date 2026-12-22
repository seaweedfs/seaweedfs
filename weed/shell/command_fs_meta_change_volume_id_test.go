package shell

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type changeVolumeIdTestFiler struct {
	*fsDuTestFilerServer
	// updates of these names fail
	refused map[string]bool

	updatesLock sync.Mutex
	updated     []string
}

func (s *changeVolumeIdTestFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if s.refused[req.Entry.Name] {
		return nil, status.Error(codes.Unavailable, "store unavailable")
	}
	s.updatesLock.Lock()
	defer s.updatesLock.Unlock()
	s.updated = append(s.updated, req.Entry.Name)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func TestFsMetaChangeVolumeIdReportsFailures(t *testing.T) {
	mappingFile := func(content string) string {
		name := filepath.Join(t.TempDir(), "mapping")
		if err := os.WriteFile(name, []byte(content), 0644); err != nil {
			t.Fatal(err)
		}
		return "-mapping=" + name
	}

	for _, tt := range []struct {
		name    string
		args    []string
		refused string
		wantErr string // "" for success
		updated []string
	}{
		{name: "applied", args: []string{mappingFile("1 => 11\n2 => 12\n")}, updated: []string{"a", "b"}},
		{name: "missing mapping file", args: []string{"-mapping=" + filepath.Join(t.TempDir(), "none")}, wantErr: "failed to open file"},
		{name: "bad line in the mapping file", args: []string{mappingFile("1 => 11\n2 => 12x\n")}, wantErr: `parsing "12x"`},
		{name: "volume id above 32 bits", args: []string{mappingFile("4294967297 => 11\n")}, wantErr: `parsing "4294967297"`},
		{name: "zero volume id in the mapping file", args: []string{mappingFile("1 => 11\n2 => 0\n")}, wantErr: "can not be zero"},
		{name: "flags", args: []string{"-fromVolumeId=1", "-toVolumeId=11"}, updated: []string{"a"}},
		{name: "from volume id above 32 bits", args: []string{"-fromVolumeId=4294967297", "-toVolumeId=11"}, wantErr: "above 4294967295"},
		{name: "to volume id above 32 bits", args: []string{"-fromVolumeId=1", "-toVolumeId=4294967307"}, wantErr: "above 4294967295"},
		{name: "refused update", args: []string{mappingFile("1 => 11\n2 => 12\n")}, refused: "a", wantErr: "failed to update 1 entries", updated: []string{"b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filer := &changeVolumeIdTestFiler{fsDuTestFilerServer: newFsDuTestFilerServer(), refused: map[string]bool{tt.refused: true}}
			for i, name := range []string{"a", "b"} {
				filer.addDir("/d")
				filer.addEntry("/d", &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{},
					Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: uint32(i + 1), FileKey: 1}}}})
			}

			err := (&commandFsMetaChangeVolumeId{}).Do(append(tt.args, "-apply"), newFsDuTestCommandEnv(t, filer), io.Discard)
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Errorf("error %v, want %q", err, tt.wantErr)
			}
			slices.Sort(filer.updated)
			if !slices.Equal(filer.updated, tt.updated) {
				t.Errorf("updated %v, want %v", filer.updated, tt.updated)
			}
		})
	}
}
