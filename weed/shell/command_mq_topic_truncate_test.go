package shell

import (
	"context"
	"slices"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type topicTruncateTestFiler struct {
	*fsDuTestFilerServer
	// deletes of these names are refused
	refused map[string]bool
	deleted []string
}

func (s *topicTruncateTestFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if s.refused[req.Name] {
		return &filer_pb.DeleteEntryResponse{Error: "store unavailable"}, nil
	}
	s.deleted = append(s.deleted, req.Name)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func TestMqTopicTruncateFailsWhenAFileIsLeft(t *testing.T) {
	const version = "/topics/ns/t/v2025-01-02-03-04-05/"

	for _, tt := range []struct {
		name    string
		refused string
		failing string
		wantErr string // "" for success
		deleted []string
	}{
		{name: "cleared", deleted: []string{"a", "b", "c"}},
		{name: "a delete is refused", refused: "a", wantErr: "1 of 2 partitions not cleared, deleted 2 files", deleted: []string{"b", "c"}},
		{name: "a partition cannot be listed", failing: version + "0630-1260", wantErr: "1 of 2 partitions not cleared, deleted 2 files", deleted: []string{"a", "b"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			filer := &topicTruncateTestFiler{fsDuTestFilerServer: newFsDuTestFilerServer(), refused: map[string]bool{tt.refused: true}}
			filer.addDir("/topics/ns/t")
			filer.addEntry("/topics/ns/t", &filer_pb.Entry{Name: "topic.conf", Attributes: &filer_pb.FuseAttributes{}, Content: []byte("{}")})
			filer.addFile(version + "0000-0630/a")
			filer.addFile(version + "0000-0630/b")
			filer.addFile(version + "0630-1260/c")
			if tt.failing != "" {
				filer.failing[tt.failing] = true
			}

			var out strings.Builder
			err := (&commandMqTopicTruncate{}).Do([]string{"-namespace=ns", "-topic=t"}, newFsDuTestCommandEnv(t, filer), &out)
			if tt.wantErr == "" && err != nil || tt.wantErr != "" && (err == nil || !strings.Contains(err.Error(), tt.wantErr)) {
				t.Errorf("error %v, want %q\n%s", err, tt.wantErr, out.String())
			}
			if success := strings.Contains(out.String(), "Successfully truncated"); success != (tt.wantErr == "") {
				t.Errorf("reports success: %v\n%s", success, out.String())
			}
			slices.Sort(filer.deleted)
			if !slices.Equal(filer.deleted, tt.deleted) {
				t.Errorf("deleted %v, want %v", filer.deleted, tt.deleted)
			}
		})
	}
}
