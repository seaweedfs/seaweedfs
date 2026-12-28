package filersink

import (
	"bytes"
	"context"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
)

func sinkBetween(from, to string) *FilerSink {
	return &FilerSink{filerSource: &source.FilerSource{Dir: from}, dir: to}
}

func TestTargetLinkId(t *testing.T) {
	id := filer.NewHardLinkId()
	if got := sinkBetween("/data", "/data/").targetLinkId(id); !bytes.Equal(got, id) {
		t.Errorf("at the same path: %x, want %x", got, id)
	}
	there := sinkBetween("/data", "/copy").targetLinkId(id)
	if bytes.Equal(there, id) || !filer.IsHardLinkId(there) {
		t.Errorf("in another directory: %x for %x", there, id)
	}
	if other := sinkBetween("/data", "/copy2").targetLinkId(id); bytes.Equal(other, there) {
		t.Errorf("two copies share %x", other)
	}
	if back := sinkBetween("/copy", "/data").targetLinkId(there); !bytes.Equal(back, id) {
		t.Errorf("synced back: %x, want %x", back, id)
	}
	on := sinkBetween("/copy", "/third").targetLinkId(there)
	if back := sinkBetween("/third", "/data").targetLinkId(on); !bytes.Equal(back, id) {
		t.Errorf("around three clusters: %x, want %x", back, id)
	}
	dated := sinkBetween("/data", "/data")
	dated.isIncremental = true
	if got := dated.targetLinkId(id); got != nil {
		t.Errorf("dated copies share %x", got)
	}
}

func TestTargetAttributes(t *testing.T) {
	file := func(inode uint64) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Inode: inode, Crtime: 1600000000}}
	}
	shown := func(dir string) uint64 { return filer.FromPbEntry(dir, file(0)).ShownInode() }
	for _, tc := range []struct {
		name            string
		to              string
		existing, entry *filer_pb.Entry
		want            uint64
	}{
		{"new file", "/data", nil, file(7), 7},
		{"new file without a number", "/data", nil, file(0), shown("/data")},
		{"new file elsewhere", "/copy", nil, file(7), 0},
		{"new file without a number elsewhere", "/copy", nil, file(0), 0},
		{"stored file", "/copy", file(8), file(7), 8},
		{"stored file without a number", "/copy", file(0), file(7), shown("/copy")},
	} {
		if got := sinkBetween("/data", tc.to).targetAttributes(tc.to+"/f", tc.existing, tc.entry).Inode; got != tc.want {
			t.Errorf("%s: inode %d, want %d", tc.name, got, tc.want)
		}
		if tc.entry.Attributes.Inode == tc.want && tc.name == "new file without a number" {
			t.Errorf("%s: the event was changed", tc.name)
		}
	}
}

type linkSourceServer struct {
	sourceFilerServer
	entry  *filer_pb.Entry // what the name holds
	record []byte
}

func (s *linkSourceServer) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if s.entry == nil {
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: s.entry}, nil
}

func (s *linkSourceServer) KvGet(context.Context, *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {
	return &filer_pb.KvGetResponse{Value: s.record}, nil
}

// A write under a name that is gone or reused is judged by the linked file: a
// failed transfer must not be dropped while the file has it under other names.
func TestSourceVersionOfLinkedFile(t *testing.T) {
	linkId := filer.NewHardLinkId()
	version := func(mtime int64, chunk string) *filer_pb.Entry {
		entry := srcEntry(mtime, chunk)
		entry.Name, entry.HardLinkId = "f", linkId
		return entry
	}
	record := func(entry *filer_pb.Entry) []byte {
		value, err := filer.FromPbEntry("/src", entry).EncodeAttributesAndChunks()
		if err != nil {
			t.Fatal(err)
		}
		return value
	}
	stamped := func(entry *filer_pb.Entry, commitTsNs int64) *filer_pb.Entry {
		entry.CommitTsNs = commitTsNs
		return entry
	}
	replayed, other := stamped(version(5, "3,0a01"), 2), stamped(srcEntry(9, "3,0b02"), 3)
	for _, tc := range []struct {
		name                    string
		entry                   *filer_pb.Entry
		record                  []byte
		movedOn, hasLive, reuse bool
	}{
		{"the name holds the file", replayed, nil, false, false, false},
		{"name gone, file unchanged", nil, record(replayed), false, false, true},
		{"name reused, file unchanged", other, record(replayed), false, false, true},
		{"name gone, file written again", nil, record(stamped(version(7, "3,0c03"), 3)), true, false, true},
		{"file gone", other, nil, true, false, true},
		{"the source has yet to update the name", stamped(srcEntry(1, "3,0b02"), 1), record(replayed), false, false, false},
		{"the source has yet to update the file", nil, record(stamped(version(3, "3,0d04"), 1)), false, false, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs := &FilerSink{filerSource: startSourceFilerServer(t, &linkSourceServer{entry: tc.entry, record: tc.record}), dir: "/dst"}
			live, movedOn, reused := fs.sourceVersion("/dst/f", replayed)
			if movedOn != tc.movedOn || (live != nil) != tc.hasLive || reused != tc.reuse {
				t.Errorf("live %v, moved on %v, name reused %v", live, movedOn, reused)
			}
			if live != nil && (len(live.Chunks) != 1 || !bytes.Equal(live.HardLinkId, linkId)) {
				t.Errorf("live version %v", live)
			}
		})
	}
}
