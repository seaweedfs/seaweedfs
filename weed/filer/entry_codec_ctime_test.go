package filer

import (
	"context"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// An entry that was stored without a ctime is passed on as it is stored, so
// that a filer that is not upgraded yet finds it equal to what it reads itself.
// Whoever shows its times shows the mtime.
func TestEntryCodec_StoredWithoutCtime(t *testing.T) {
	mtime := time.Unix(1_700_000_000, 123_456_789)
	stored := &filer_pb.FuseAttributes{Mtime: mtime.Unix(), MtimeNs: int32(mtime.Nanosecond()), Ctime: time.Time{}.Unix()}
	blob, err := proto.Marshal(&filer_pb.Entry{Attributes: stored})
	if err != nil {
		t.Fatal(err)
	}
	entry := &Entry{FullPath: "/bucket/object"}
	if err := entry.DecodeAttributesAndChunks(blob); err != nil {
		t.Fatal(err)
	}

	sent := &filer_pb.FuseAttributes{Ctime: 1, CtimeNs: 1}
	EntryAttributeToExistingPb(entry, sent)
	for _, attr := range []*filer_pb.FuseAttributes{EntryAttributeToPb(entry), sent} {
		if attr.Ctime != stored.Ctime || attr.CtimeNs != 0 {
			t.Errorf("ctime sent as %d.%09d, want it as stored, %d", attr.Ctime, attr.CtimeNs, stored.Ctime)
		}
		if sec, nsec := CtimeOf(attr); !time.Unix(sec, int64(nsec)).Equal(mtime) {
			t.Errorf("ctime to show is %d.%09d, want the mtime %v", sec, nsec, mtime)
		}
	}
	if got := entry.CtimeOrMtime(); !got.Equal(mtime) {
		t.Errorf("ctime to show is %v, want the mtime %v", got, mtime)
	}
}

// No ctime at all, as a client leaves it out, is read as the mtime.
func TestEntryCodec_NoCtimeFallsBackToMtime(t *testing.T) {
	mtime := time.Unix(1_700_000_000, 123_456_789)
	attr := &filer_pb.FuseAttributes{Mtime: mtime.Unix(), MtimeNs: int32(mtime.Nanosecond())}
	if got := PbToEntryAttribute(attr).Ctime; !got.Equal(mtime) {
		t.Errorf("ctime read as %v, want the mtime %v", got, mtime)
	}
	if sec, nsec := CtimeOf(attr); !time.Unix(sec, int64(nsec)).Equal(mtime) {
		t.Errorf("ctime to show is %d.%09d, want the mtime %v", sec, nsec, mtime)
	}
	if sec, nsec := CtimeOf(&filer_pb.FuseAttributes{Mtime: 5, Ctime: 7, CtimeNs: 8}); sec != 7 || nsec != 8 {
		t.Errorf("ctime to show is %d.%09d, want the entry's own, 7.000000008", sec, nsec)
	}
}

// An upload over HTTP, and the directories the filer makes for it, come without
// a ctime. Every write gives them one.
func TestStoredEntryHasCtime(t *testing.T) {
	mtime, ctime := time.Unix(1_700_000_000, 123_456_789), time.Unix(1_700_000_005, 0)
	ctx := context.Background()
	for name, write := range map[string]func(*FilerStoreWrapper, *Entry) error{
		"insert":       func(fsw *FilerStoreWrapper, e *Entry) error { return fsw.InsertEntry(ctx, e) },
		"known absent": func(fsw *FilerStoreWrapper, e *Entry) error { return fsw.InsertEntryKnownAbsent(ctx, e) },
		"update":       func(fsw *FilerStoreWrapper, e *Entry) error { return fsw.UpdateEntry(ctx, e) },
	} {
		for _, c := range []struct{ has, want time.Time }{{time.Time{}, mtime}, {time.Unix(time.Time{}.Unix(), 0), mtime}, {ctime, ctime}} {
			fsw := NewFilerStoreWrapper(newStubFilerStore())
			fsw.countsLinks = true
			entry := &Entry{FullPath: util.FullPath("/buckets/b/object"), Attr: Attr{Mtime: mtime, Ctime: c.has, Mode: 0o644}}
			if err := write(fsw, entry); err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if !entry.Ctime.Equal(c.want) {
				t.Errorf("%s of an entry with the ctime %v: the entry for the event has %v, want %v", name, c.has, entry.Ctime, c.want)
			}
			found, err := fsw.FindEntry(ctx, entry.FullPath)
			if err != nil {
				t.Fatalf("%s: %v", name, err)
			}
			if !found.Ctime.Equal(c.want) {
				t.Errorf("%s of an entry with the ctime %v: stored with %v, want %v", name, c.has, found.Ctime, c.want)
			}
		}
	}
}

// A mount's metadata cache keeps the entry as the filer sent it, without a
// ctime, so the entry it sends back for a change is the one the filer stores.
func TestCachedEntryKeepsNoCtime(t *testing.T) {
	ctx := context.Background()
	fsw := NewFilerStoreWrapper(newStubFilerStore())
	sent := &filer_pb.Entry{Name: "object", Attributes: &filer_pb.FuseAttributes{Mtime: 1_700_000_000, Ctime: time.Time{}.Unix(), FileMode: 0o644}}
	if err := fsw.InsertEntry(ctx, FromPbEntry("/buckets/b", sent)); err != nil {
		t.Fatal(err)
	}
	found, err := fsw.FindEntry(ctx, "/buckets/b/object")
	if err != nil {
		t.Fatal(err)
	}
	if got := found.ToProtoEntry().Attributes.Ctime; got != sent.Attributes.Ctime {
		t.Errorf("cached with the ctime %d, want %d as sent", got, sent.Attributes.Ctime)
	}
}
