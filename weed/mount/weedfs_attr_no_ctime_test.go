package mount

import (
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// An entry that was stored without a ctime comes with 0 or with the Unix time
// of the zero time. Neither is shown, and neither counts as an old change.
func TestEntryWithoutCtimeShowsMtime(t *testing.T) {
	wfs := newTestWFS()
	const mtime, mtimeNs = 1_700_000_000, 123_456_789
	for _, none := range []int64{0, time.Time{}.Unix()} {
		entry := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: mtime, MtimeNs: mtimeNs, Ctime: none, FileMode: 0o644}}
		var byPb, byFiler fuse.Attr
		wfs.setAttrByPbEntry(&byPb, 9, entry, true)
		wfs.setAttrByFilerEntry(&byFiler, 9, filer.FromPbEntry("/d", entry))
		for name, out := range map[string]fuse.Attr{"entry": byPb, "listing": byFiler} {
			if out.Ctime != mtime || out.Ctimensec != mtimeNs {
				t.Errorf("ctime %d: the %s shows %d.%09d, want the mtime", none, name, int64(out.Ctime), out.Ctimensec)
			}
		}
		if changedBefore(entry, time.Unix(mtime-1, 0)) || !changedBefore(entry, time.Unix(mtime+1, 0)) {
			t.Errorf("ctime %d: the entry must count as changed at its mtime", none)
		}
	}
}
