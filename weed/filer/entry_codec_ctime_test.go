package filer

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// An entry without a ctime, as an upload over HTTP makes it, goes to the store
// and to the clients without one, and takes its mtime where it is read. So does
// one stored with the Unix time of the zero time, as it was done before.
func TestEntryCodec_NoCtimeFallsBackToMtime(t *testing.T) {
	mtime := time.Unix(1_700_000_000, 123_456_789)
	entry := &Entry{FullPath: "/bucket/object", Attr: Attr{Mtime: mtime}}
	sent := &filer_pb.FuseAttributes{Ctime: 1, CtimeNs: 1}
	EntryAttributeToExistingPb(entry, sent)
	for _, attr := range []*filer_pb.FuseAttributes{EntryAttributeToPb(entry), sent} {
		if attr.Ctime != 0 || attr.CtimeNs != 0 {
			t.Errorf("ctime sent as %d.%09d, want none", attr.Ctime, attr.CtimeNs)
		}
	}
	for _, none := range []int64{0, time.Time{}.Unix()} {
		read := PbToEntryAttribute(&filer_pb.FuseAttributes{Mtime: mtime.Unix(), MtimeNs: int32(mtime.Nanosecond()), Ctime: none})
		if !read.Ctime.Equal(mtime) {
			t.Errorf("ctime %d read as %v, want the mtime %v", none, read.Ctime, mtime)
		}
	}

	blob, err := entry.EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	stored := &Entry{FullPath: entry.FullPath}
	if err := stored.DecodeAttributesAndChunks(blob); err != nil {
		t.Fatal(err)
	}
	if !stored.Ctime.Equal(mtime) {
		t.Errorf("ctime read back as %v, want the mtime %v", stored.Ctime, mtime)
	}
}
