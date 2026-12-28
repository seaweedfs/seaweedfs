package filersink

import (
	"bytes"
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
