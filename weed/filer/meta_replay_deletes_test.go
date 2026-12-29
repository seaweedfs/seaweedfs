package filer

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func replayEvent(dir, oldName, newName string, isDir bool, tsNs int64) *filer_pb.SubscribeMetadataResponse {
	message := &filer_pb.EventNotification{}
	if oldName != "" {
		message.OldEntry = &filer_pb.Entry{Name: oldName, IsDirectory: isDir}
	}
	if newName != "" {
		message.NewEntry = &filer_pb.Entry{Name: newName, IsDirectory: isDir}
		message.NewParentPath = dir
	}
	return &filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: message, TsNs: tsNs}
}

// The logs of two peers are read side by side, so what one peer wrote can come
// after the delete or the rename that another made of it.
func TestReplayOfChangeOlderThanPeersDelete(t *testing.T) {
	base := time.Now().Add(-time.Minute).UnixNano()
	for _, tt := range []struct {
		name         string
		events       []*filer_pb.SubscribeMetadataResponse
		gone, stored []util.FullPath
	}{
		{"create after delete", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "", false, base+2),
			replayEvent("/d", "", "k", false, base+1),
		}, []util.FullPath{"/d/k"}, nil},
		{"update after delete", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "", false, base+2),
			replayEvent("/d", "k", "k", false, base+1),
		}, []util.FullPath{"/d/k"}, nil},
		{"create after rename", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "m", false, base+2),
			replayEvent("/d", "", "k", false, base+1),
		}, []util.FullPath{"/d/k"}, []util.FullPath{"/d/m"}},
		{"create after delete of the directory", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/", "d", "", true, base+2),
			replayEvent("/", "", "d", true, base),
			replayEvent("/d/e", "", "k", false, base+1),
			replayEvent("/", "", "dd", false, base+1),
		}, []util.FullPath{"/d", "/d/e/k"}, []util.FullPath{"/dd"}},
		{"created again", []*filer_pb.SubscribeMetadataResponse{
			replayEvent("/d", "k", "", false, base+2),
			replayEvent("/d", "", "k", false, base+3),
		}, nil, []util.FullPath{"/d/k"}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			f := newReplayTestFiler(newStubFilerStore())
			for _, event := range tt.events {
				if err := f.Replay(event); err != nil {
					t.Fatalf("replay: %v", err)
				}
			}
			for _, p := range tt.gone {
				if _, err := f.Store.FindEntry(context.Background(), p); !errors.Is(err, filer_pb.ErrNotFound) {
					t.Errorf("%s is back: %v", p, err)
				}
			}
			for _, p := range tt.stored {
				if _, err := f.Store.FindEntry(context.Background(), p); err != nil {
					t.Errorf("%s is missing: %v", p, err)
				}
			}
		})
	}
}

func TestReplayedDeletesAreBounded(t *testing.T) {
	var d replayedDeletes
	base := time.Now().UnixNano()
	d.add("/old", false, base, 0)
	d.add("/dir", true, base, 0)
	d.prunedAt = time.Time{}
	d.add("/new", false, base+int64(replayedDeletesSlack), base+int64(replayedDeletesSlack))
	if d.after("/old", base-1) || d.after("/dir/x", base-1) || !d.after("/new", base) {
		t.Fatalf("kept %v and %v, want only /new", d.files, d.dirs)
	}
	for i := 0; i < replayedDeletesLimit+10; i++ {
		d.add(util.FullPath(fmt.Sprintf("/f%d", i)), false, base, 0)
	}
	if n := len(d.files) + len(d.dirs); n != replayedDeletesLimit {
		t.Fatalf("%d deletes recorded, want %d", n, replayedDeletesLimit)
	}
}
