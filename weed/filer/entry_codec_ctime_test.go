package filer

import (
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// An entry without a ctime, as an upload over HTTP makes it, goes to the store
// and to the clients without one: they take its mtime. So does one stored with
// the Unix time of the zero time.
func TestEntryCodec_NoCtimeFallsBackToMtime(t *testing.T) {
	mtime := time.Unix(1_700_000_000, 123_456_789)
	entry := &Entry{FullPath: "/bucket/object", Attr: Attr{Mtime: mtime}}
	storedBefore := &Entry{Attr: PbToEntryAttribute(&filer_pb.FuseAttributes{
		Mtime: mtime.Unix(), MtimeNs: int32(mtime.Nanosecond()), Ctime: time.Time{}.Unix(),
	})}
	for _, e := range []*Entry{entry, storedBefore} {
		sent := &filer_pb.FuseAttributes{Ctime: 1, CtimeNs: 1}
		EntryAttributeToExistingPb(e, sent)
		for _, attr := range []*filer_pb.FuseAttributes{EntryAttributeToPb(e), sent} {
			if attr.Ctime != 0 || attr.CtimeNs != 0 {
				t.Errorf("ctime sent as %d.%09d, want none", attr.Ctime, attr.CtimeNs)
			}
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
