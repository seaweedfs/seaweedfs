package filersink

import (
	"bytes"
	"context"
	"errors"
	"net/http"
	"slices"
	"strconv"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const day = int64(24 * time.Hour / time.Second)

// The source's chunk, the destination's copy of it, and the chunk the source
// stores the same bytes under again, as a restore from another copy does.
const (
	sourceChunk   = "5,01"
	copiedChunk   = "7,01"
	restoredChunk = "9,02"
	versionETag   = "etag-of-v_1"
)

// lockedVersion is a version file of an object under an S3 object lock, as the
// S3 API stores it: one chunk, the retention in the extended attributes.
// sourceFileId is empty for the source's entry and names the source chunk for
// the destination's copy.
func lockedVersion(fileId, sourceFileId, mode string, retainUntil int64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "v_1",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1000, FileSize: 341, Mime: "application/octet-stream"},
		Chunks: []*filer_pb.FileChunk{{
			FileId: fileId, SourceFileId: sourceFileId, Size: 341, ETag: versionETag,
		}},
		Extended: map[string][]byte{
			s3_constants.ExtVersionIdKey:          []byte("1"),
			s3_constants.ExtObjectLockModeKey:     []byte(mode),
			s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(retainUntil, 10)),
		},
	}
}

// inlineVersion is a small object stored in the entry itself, without chunks.
func inlineVersion(content string, mtime int64) *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "v_1",
		Attributes: &filer_pb.FuseAttributes{Mtime: mtime, FileSize: uint64(len(content))},
		Content:    []byte(content),
	}
}

// metadataSink is a sink into a destination that holds existing. Its source
// counts volume lookups, which any copy of chunk data starts with, and answers
// entry lookups with live.
func metadataSink(t *testing.T, existing, live *filer_pb.Entry) (*FilerSink, *recordingFilerServer, *atomic.Int32) {
	t.Helper()
	return metadataSinkWithSource(t, existing, &sourceFilerServer{entry: live})
}

func metadataSinkWithSource(t *testing.T, existing *filer_pb.Entry, src *sourceFilerServer) (*FilerSink, *recordingFilerServer, *atomic.Int32) {
	t.Helper()
	volumeLookups := &atomic.Int32{}
	src.volumeLookups = volumeLookups
	dst, dstAddr := startRecordingFiler(t, existing)
	fs := &FilerSink{
		filerSource:    startSourceFilerServer(t, src),
		dir:            "/buckets/b",
		grpcAddress:    dstAddr,
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		executor:       util.NewLimitedConcurrentExecutor(1),
		linkLocks:      util.NewLockTable[string](),
	}
	fs.SetUploader(operation.NewUploaderWithHttpClient(http.DefaultClient))
	return fs, dst, volumeLookups
}

func retention(e *filer_pb.Entry) (string, int64) {
	until, _ := strconv.ParseInt(string(e.GetExtended()[s3_constants.ExtRetentionUntilDateKey]), 10, 64)
	return string(e.GetExtended()[s3_constants.ExtObjectLockModeKey]), until
}

func TestKeepStrongerObjectLock(t *testing.T) {
	now := time.Unix(1_000_000_000, 0)
	at := func(days int64) string { return strconv.FormatInt(now.Unix()+days*day, 10) }
	lock := func(kv ...string) map[string][]byte {
		m := map[string][]byte{"Content-Type": []byte("x")}
		for i := 0; i+1 < len(kv); i += 2 {
			m[kv[i]] = []byte(kv[i+1])
		}
		return m
	}
	const (
		mode  = s3_constants.ExtObjectLockModeKey
		until = s3_constants.ExtRetentionUntilDateKey
		hold  = s3_constants.ExtLegalHoldKey
		gov   = s3_constants.RetentionModeGovernance
		comp  = s3_constants.RetentionModeCompliance
	)
	tests := []struct {
		name                string
		source, destination map[string][]byte
		wantMode, wantUntil string
		wantHold            string
	}{
		{"source extends the retention", lock(mode, gov, until, at(8)), lock(mode, gov, until, at(7)), gov, at(8), ""},
		{"source shortens the retention", lock(mode, gov, until, at(6)), lock(mode, gov, until, at(7)), gov, at(7), ""},
		{"source raises the mode", lock(mode, comp, until, at(7)), lock(mode, gov, until, at(7)), comp, at(7), ""},
		{"compliance to day 7 and governance to day 8", lock(mode, gov, until, at(8)), lock(mode, comp, until, at(7)), comp, at(8), ""},
		{"expired compliance does not raise a new retention", lock(mode, gov, until, at(8)), lock(mode, comp, until, at(-1)), gov, at(8), ""},
		{"expired source compliance does not raise a running retention", lock(mode, comp, until, at(-1)), lock(mode, gov, until, at(8)), gov, at(8), ""},
		{"source drops the lock", lock(), lock(mode, gov, until, at(7)), gov, at(7), ""},
		{"empty source mode keeps a running mode", lock(mode, "", until, at(8)), lock(mode, gov, until, at(7)), gov, at(7), ""},
		{"invalid source mode keeps a running compliance", lock(mode, "compliance", until, at(6)), lock(mode, comp, until, at(7)), comp, at(7), ""},
		{"empty source mode keeps an expired mode", lock(mode, "", until, at(8)), lock(mode, gov, until, at(-1)), gov, at(-1), ""},
		{"invalid destination mode gives way", lock(mode, gov, until, at(8)), lock(mode, "bogus", until, at(7)), gov, at(8), ""},
		// a date without a valid mode protects nothing and never joins the other side's mode
		{"later date with an empty mode", lock(mode, "", until, at(30)), lock(mode, gov, until, at(7)), gov, at(7), ""},
		{"later date with an invalid mode", lock(mode, "bogus", until, at(30)), lock(mode, comp, until, at(7)), comp, at(7), ""},
		{"later date without a mode", lock(until, at(30)), lock(mode, gov, until, at(7)), gov, at(7), ""},
		{"destination's later date without a valid mode", lock(mode, gov, until, at(7)), lock(mode, "", until, at(30)), gov, at(7), ""},
		{"mode and date from different sides", lock(mode, "bogus", until, at(30)), lock(mode, gov), gov, "", ""},
		{"source sets a legal hold", lock(hold, s3_constants.LegalHoldOn), lock(), "", "", s3_constants.LegalHoldOn},
		{"source lifts a legal hold", lock(hold, s3_constants.LegalHoldOff), lock(hold, s3_constants.LegalHoldOn), "", "", s3_constants.LegalHoldOn},
		{"destination date unreadable", lock(mode, gov, until, at(8)), lock(mode, gov, until, "soon"), gov, at(8), ""},
		{"source date unreadable", lock(mode, gov, until, "soon"), lock(mode, gov, until, at(7)), gov, at(7), ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.destination["Content-Type"] = []byte("destination")
			got := keepStrongerObjectLock(tt.source, tt.destination, now)
			if string(got[mode]) != tt.wantMode || string(got[until]) != tt.wantUntil || string(got[hold]) != tt.wantHold {
				t.Fatalf("got mode %q until %q hold %q, want %q %q %q",
					got[mode], got[until], got[hold], tt.wantMode, tt.wantUntil, tt.wantHold)
			}
			if string(got["Content-Type"]) != "x" {
				t.Fatalf("an attribute other than the lock must be the source's, got %q", got["Content-Type"])
			}
		})
	}
	if got := keepStrongerObjectLock(nil, nil, now); got != nil {
		t.Fatalf("no attributes on either side must stay nil, got %v", got)
	}
}

func TestCopiedChunks(t *testing.T) {
	const etag = "etag-of-chunk"
	chunk := func(fileId, sourceFileId string, size uint64, etag string) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{FileId: fileId, SourceFileId: sourceFileId, Size: size, ETag: etag}
	}
	tests := []struct {
		name                string
		existing, in        *filer_pb.FileChunk
		wantOk, wantRebound bool
		wantSource          string
	}{
		{"copy of the chunk", chunk("7,01", "5,01", 4, etag), chunk("5,01", "", 4, etag), true, false, "5,01"},
		{"copy of the chunk without an ETag", chunk("7,01", "5,01", 4, ""), chunk("5,01", "", 4, ""), true, false, "5,01"},
		{"same bytes stored again", chunk("7,01", "5,01", 4, etag), chunk("9,02", "", 4, etag), true, true, "9,02"},
		{"stored again, naming the copy as its source", chunk("7,01", "5,01", 4, etag), chunk("9,02", "7,01", 4, etag), true, true, "9,02"},
		{"own chunk the source copied", chunk("7,01", "", 4, ""), chunk("5,01", "7,01", 4, ""), true, false, ""},
		{"own chunk with the same bytes keeps no source", chunk("7,01", "", 4, etag), chunk("9,02", "", 4, etag), true, false, ""},
		{"other bytes", chunk("7,01", "5,01", 4, etag), chunk("9,02", "", 4, "other"), false, false, ""},
		{"no ETag to compare", chunk("7,01", "5,01", 4, ""), chunk("9,02", "", 4, ""), false, false, ""},
		{"other size", chunk("7,01", "5,01", 4, etag), chunk("9,02", "", 3, etag), false, false, ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			chunks, rebound, ok := copiedChunks([]*filer_pb.FileChunk{tt.existing}, []*filer_pb.FileChunk{tt.in})
			if ok != tt.wantOk || rebound != tt.wantRebound {
				t.Fatalf("ok %v rebound %v, want %v %v", ok, rebound, tt.wantOk, tt.wantRebound)
			}
			if !ok {
				return
			}
			if chunks[0].GetFileIdString() != tt.existing.GetFileIdString() {
				t.Fatalf("the destination's chunk must stay, got %s", chunks[0].GetFileIdString())
			}
			if got := chunks[0].GetSourceFileIdString(); got != tt.wantSource {
				t.Fatalf("source file id %q, want %q", got, tt.wantSource)
			}
		})
	}

	for name, storedOtherwise := range map[string]func(*filer_pb.FileChunk){
		"cipher key":   func(c *filer_pb.FileChunk) { c.CipherKey = []byte("key") },
		"compression":  func(c *filer_pb.FileChunk) { c.IsCompressed = true },
		"SSE type":     func(c *filer_pb.FileChunk) { c.SseType = filer_pb.SSEType_SSE_S3 },
		"SSE metadata": func(c *filer_pb.FileChunk) { c.SseMetadata = []byte("meta") },
	} {
		stored := chunk("9,02", "", 4, etag)
		storedOtherwise(stored)
		if _, _, ok := copiedChunks([]*filer_pb.FileChunk{chunk("7,01", "5,01", 4, etag)}, []*filer_pb.FileChunk{stored}); ok {
			t.Fatalf("a chunk stored with another %s must not count as the same bytes", name)
		}
	}
	restored := chunk("9,02", "", 4, etag)
	restored.ModifiedTsNs = 20
	copied := chunk("7,01", "5,01", 4, etag)
	copied.ModifiedTsNs = 10
	if chunks, rebound, ok := copiedChunks([]*filer_pb.FileChunk{copied}, []*filer_pb.FileChunk{restored}); !ok || !rebound || chunks[0].ModifiedTsNs != 20 || copied.ModifiedTsNs != 10 {
		t.Fatalf("a chunk stored again must take its ModifiedTsNs, which orders overlapping chunks: %v", chunks)
	}

	manifest := chunk("5,01", "", 4, etag)
	manifest.IsChunkManifest = true
	if _, _, ok := copiedChunks([]*filer_pb.FileChunk{chunk("7,01", "5,01", 4, etag)}, []*filer_pb.FileChunk{manifest}); ok {
		t.Fatal("a chunk manifest must not count as the copy of a data chunk")
	}
	if _, _, ok := copiedChunks([]*filer_pb.FileChunk{chunk("7,01", "5,01", 4, etag)}, nil); ok {
		t.Fatal("a different chunk count must not count as the same content")
	}
}

// Only a destination that holds the incoming content, and is not newer, has
// its metadata brought up to date; everything else takes the copy path.
func TestCatchUpMetadataNeedsSameContent(t *testing.T) {
	remote := func(etag string) *filer_pb.Entry {
		e := inlineVersion("", 1000)
		e.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud", RemoteETag: etag, RemoteSize: 4}
		return e
	}
	newer := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, 2000)
	newer.Attributes.Mtime++
	tests := []struct {
		name               string
		existing, incoming *filer_pb.Entry
	}{
		{"a directory and a file", &filer_pb.Entry{Name: "v_1", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1000}}, inlineVersion("", 1000)},
		{"other inline content", inlineVersion("old", 1000), inlineVersion("new", 1000)},
		{"another remote object", remote("a"), remote("b")},
		{"a newer destination", newer, lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, 3000)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.incoming.Extended = map[string][]byte{"Content-Type": []byte("changed")}
			if _, holds := catchUpMetadata(tt.existing, tt.incoming, 0, time.Unix(1000, 0)); holds {
				t.Fatal("the destination does not hold the incoming content")
			}
		})
	}
}

// When the copy has no WORM stamp yet it takes the source's; a later one
// replaces an earlier one, and none is ever cleared.
func TestCatchUpMetadataWormStamp(t *testing.T) {
	for _, tt := range []struct{ existing, incoming, want int64 }{
		{0, 7, 7}, {5, 7, 7}, {7, 5, 7}, {7, 0, 7},
	} {
		existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, 2000)
		existing.WormEnforcedAtTsNs = tt.existing
		incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, 2000)
		incoming.WormEnforcedAtTsNs = tt.incoming
		updated, holds := catchUpMetadata(existing, incoming, 0, time.Unix(1000, 0))
		if !holds {
			t.Fatalf("%+v: the destination holds the content", tt)
		}
		got := tt.existing
		if updated != nil {
			got = updated.WormEnforcedAtTsNs
		}
		if got != tt.want {
			t.Fatalf("%+v: WORM stamp %d, want %d", tt, got, tt.want)
		}
	}
}

// The copy keeps its own TTL, the one its storage rule gave it or none: the
// TTL counts from the copy's creation, so a source TTL could expire it at once.
func TestCatchUpMetadataKeepsStorageRuleTtl(t *testing.T) {
	for _, tt := range []struct{ existing, incoming, want int32 }{
		{3600, 0, 3600}, {3600, 60, 3600}, {0, 60, 0}, {0, 0, 0},
	} {
		existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, 2000)
		existing.Attributes.TtlSec = tt.existing
		incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, 3000)
		incoming.Attributes.TtlSec = tt.incoming
		updated, holds := catchUpMetadata(existing, incoming, 0, time.Unix(1000, 0))
		if !holds || updated == nil {
			t.Fatalf("%+v: the later retention must be taken", tt)
		}
		if got := updated.GetAttributes().GetTtlSec(); got != tt.want {
			t.Fatalf("%+v: TTL %d, want %d", tt, got, tt.want)
		}
	}
}

// A retention the application extends right after the upload changes only the
// source entry's metadata. The destination keeps its chunks and must take the
// later date and the WORM stamp, without copying any data.
func TestCreateEntryTakesExtendedRetention(t *testing.T) {
	now := time.Now().Unix()
	wormTsNs := time.Now().UnixNano()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+8*day)
	incoming.WormEnforcedAtTsNs = wormTsNs
	fs, dst, volumeLookups := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.creates.Load() != 0 || dst.updates.Load() != 1 || volumeLookups.Load() != 0 {
		t.Fatalf("want one metadata update and no copy: creates %d updates %d volume lookups %d",
			dst.creates.Load(), dst.updates.Load(), volumeLookups.Load())
	}
	updated := dst.lastUpdate.Load()
	if mode, until := retention(updated); mode != s3_constants.RetentionModeGovernance || until != now+8*day {
		t.Fatalf("retention %s until %d, want GOVERNANCE until %d", mode, until, now+8*day)
	}
	if updated.WormEnforcedAtTsNs != wormTsNs {
		t.Fatalf("WORM stamp %d, want the source's %d", updated.WormEnforcedAtTsNs, wormTsNs)
	}
	if c := updated.GetChunks(); len(c) != 1 || c[0].GetFileIdString() != copiedChunk || c[0].GetSourceFileIdString() != sourceChunk {
		t.Fatalf("the destination's chunk must stay as it is, got %v", c)
	}
	// a write to the destination since the lookup must fail the update
	clauses := dst.lastCondition.Load().GetClauses()
	if len(clauses) != 1 || clauses[0].GetKind() != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(clauses[0].GetExpectedEntry(), existing) {
		t.Fatalf("the update must expect the entry it was decided on, got %v", clauses)
	}
}

// The update carries the event's signatures. In a two-way sync the other
// direction skips an event that carries its own signature; without them the
// update would be sent back to the source.
func TestCreateEntryMetadataUpdateCarriesSignatures(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+8*day)
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, []int32{11, 12}); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.updates.Load() != 1 {
		t.Fatalf("want one metadata update, got %d", dst.updates.Load())
	}
	if got := dst.lastSignatures.Load(); got == nil || !slices.Equal(*got, []int32{11, 12}) {
		t.Fatalf("the update must carry the event's signatures, got %v", got)
	}
}

// A shorter retention, a lifted legal hold and a missing WORM stamp on the
// source must not weaken the copy: nothing else changed, so nothing is
// written.
func TestCreateEntryKeepsStrongerLock(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeCompliance, now+8*day)
	existing.Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOn)
	existing.WormEnforcedAtTsNs = 42
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+7*day)
	incoming.Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOff)
	fs, dst, volumeLookups := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.creates.Load() != 0 || dst.updates.Load() != 0 || volumeLookups.Load() != 0 {
		t.Fatalf("the destination must be left as it is: creates %d updates %d volume lookups %d",
			dst.creates.Load(), dst.updates.Load(), volumeLookups.Load())
	}
}

// A versioned PUT sets the latest version pointer on the .versions directory
// after creating it. The copy must take the pointer, or listings and lifecycle
// rules on the copy see no current version.
func TestCreateEntryTakesLatestVersionPointer(t *testing.T) {
	existing := &filer_pb.Entry{
		Name:        "o.versions",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1000, FileMode: 0o40755},
	}
	incoming := &filer_pb.Entry{
		Name:        "o.versions",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1000, FileMode: 0o40755},
		Extended: map[string][]byte{
			s3_constants.ExtLatestVersionIdKey:       []byte("1"),
			s3_constants.ExtLatestVersionFileNameKey: []byte("v_1"),
			s3_constants.ExtLatestVersionSizeKey:     []byte("341"),
		},
	}
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.creates.Load() != 0 || dst.updates.Load() != 1 {
		t.Fatalf("want one metadata update: creates %d updates %d", dst.creates.Load(), dst.updates.Load())
	}
	updated := dst.lastUpdate.Load()
	if !updated.IsDirectory || string(updated.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]) != "v_1" ||
		string(updated.GetExtended()[s3_constants.ExtLatestVersionIdKey]) != "1" {
		t.Fatalf("the directory must take the pointer, got %+v", updated)
	}
}

// Tags and other attributes follow the source, a removed tag included.
func TestCreateEntryTakesTags(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	existing.Extended[s3_constants.AmzObjectTaggingPrefix+"a"] = []byte("1")
	existing.Extended[s3_constants.AmzObjectTaggingPrefix+"b"] = []byte("2")
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+7*day)
	incoming.Extended[s3_constants.AmzObjectTaggingPrefix+"a"] = []byte("3")
	incoming.Attributes.Mime = "text/plain"
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.updates.Load() != 1 {
		t.Fatalf("want one metadata update, got %d", dst.updates.Load())
	}
	updated := dst.lastUpdate.Load()
	ext := updated.GetExtended()
	if string(ext[s3_constants.AmzObjectTaggingPrefix+"a"]) != "3" || ext[s3_constants.AmzObjectTaggingPrefix+"b"] != nil {
		t.Fatalf("tags must be the source's, got %v", ext)
	}
	if updated.GetAttributes().GetMime() != "text/plain" {
		t.Fatalf("content type %q, want the source's", updated.GetAttributes().GetMime())
	}
}

// The lock-required mark belongs to the destination's own writers: the copy's
// mark stays, and the source's is not added.
func TestCatchUpMetadataKeepsLockMark(t *testing.T) {
	for _, tt := range []struct{ existing, incoming, want string }{
		{"dst", "", "dst"}, {"dst", "src", "dst"}, {"", "src", ""},
	} {
		existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, 2000)
		incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, 3000)
		if tt.existing != "" {
			existing.Extended[filer_pb.ExtLockRequiredKey] = []byte(tt.existing)
		}
		if tt.incoming != "" {
			incoming.Extended[filer_pb.ExtLockRequiredKey] = []byte(tt.incoming)
		}
		updated, holds := catchUpMetadata(existing, incoming, 0, time.Unix(1000, 0))
		if !holds || updated == nil {
			t.Fatalf("%+v: the later retention must be taken", tt)
		}
		mark, found := updated.GetExtended()[filer_pb.ExtLockRequiredKey]
		if string(mark) != tt.want || found != (tt.want != "") {
			t.Fatalf("%+v: lock mark %q (found %v), want %q", tt, mark, found, tt.want)
		}
	}
}

// A copy whose remote rename is pending is left as it is: its marker steers
// reads to the old remote key until the remote copy lands.
func TestCatchUpMetadataLeavesPendingRemoteRename(t *testing.T) {
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, 3000)
	existing.Extended[filer.ExtRemoteRenameSourceKey] = []byte("/buckets/b/old")
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, 2000)
	incoming.Attributes.Mime = "text/plain"
	updated, holds := catchUpMetadata(existing, incoming, 0, time.Unix(1000, 0))
	if !holds || updated != nil {
		t.Fatalf("the copy must be left as it is: holds %v updated %v", holds, updated)
	}

	// it still takes a stronger lock, keeping its marker and other metadata
	incoming.Extended[s3_constants.ExtLegalHoldKey] = []byte(s3_constants.LegalHoldOn)
	updated, holds = catchUpMetadata(existing, incoming, 0, time.Unix(1000, 0))
	if !holds || updated == nil || string(updated.GetExtended()[s3_constants.ExtLegalHoldKey]) != s3_constants.LegalHoldOn {
		t.Fatalf("the copy must take the legal hold: holds %v updated %v", holds, updated)
	}
	if string(updated.GetExtended()[filer.ExtRemoteRenameSourceKey]) != "/buckets/b/old" || updated.GetAttributes().GetMime() == "text/plain" {
		t.Fatalf("the copy must keep its marker and its other metadata, got %v", updated)
	}
	delete(incoming.Extended, s3_constants.ExtLegalHoldKey)

	// and a copy without a marker does not take the source's
	delete(existing.Extended, filer.ExtRemoteRenameSourceKey)
	incoming.Extended[filer.ExtRemoteRenameSourceKey] = []byte("/buckets/b/old")
	updated, holds = catchUpMetadata(existing, incoming, 0, time.Unix(1000, 0))
	if !holds || updated == nil {
		t.Fatal("the new content type must be taken")
	}
	if _, found := updated.GetExtended()[filer.ExtRemoteRenameSourceKey]; found {
		t.Fatal("the copy must not take the source's remote rename marker")
	}
}

// A replayed event's legal hold that the source released since still reaches
// the copy, as it would have had the sink run in time: the live version brings
// the rest of the metadata, and a copy with a pending remote rename only the lock.
// Another live version with the same bytes, as filer.backup -s3.flattenVersions
// writes over the key, does not take the event's hold. A copy whose live source
// holds other content keeps the event's hold until that content arrives.
func TestCreateEntryKeepsEventLockOverLiveVersion(t *testing.T) {
	now := time.Now().Unix()
	tagged := func(fileId, sourceFileId, tag, hold string, commitTsNs int64) *filer_pb.Entry {
		e := lockedVersion(fileId, sourceFileId, s3_constants.RetentionModeGovernance, now+7*day)
		e.Extended[s3_constants.AmzObjectTaggingPrefix+"t"] = []byte(tag)
		if hold != "" {
			e.Extended[s3_constants.ExtLegalHoldKey] = []byte(hold)
		}
		e.CommitTsNs = commitTsNs
		return e
	}
	sameVersion := func(e *filer_pb.Entry) *filer_pb.Entry { return e }
	otherVersion := func(e *filer_pb.Entry) *filer_pb.Entry {
		e.Extended[s3_constants.ExtVersionIdKey] = []byte("2")
		return e
	}
	otherContent := func(e *filer_pb.Entry) *filer_pb.Entry {
		e.Attributes.Mtime++
		e.Chunks[0].FileId, e.Chunks[0].ETag = "5,02", "other"
		return e
	}
	for _, tt := range []struct {
		name                        string
		pending                     bool
		live                        func(*filer_pb.Entry) *filer_pb.Entry
		wantHold, wantTag, wantVers string
	}{
		{"the live version", false, sameVersion, s3_constants.LegalHoldOn, "3", "1"},
		{"the live version, remote rename pending", true, sameVersion, s3_constants.LegalHoldOn, "1", "1"},
		{"another version with the same bytes", false, otherVersion, s3_constants.LegalHoldOff, "3", "2"},
		{"another version with the same bytes, remote rename pending", true, otherVersion, s3_constants.LegalHoldOn, "1", "1"},
		// the live version's own event brings the other content
		{"other live content", false, otherContent, s3_constants.LegalHoldOn, "1", "1"},
		{"other live content, remote rename pending", true, otherContent, s3_constants.LegalHoldOn, "1", "1"},
		{"another version with other content", false, func(e *filer_pb.Entry) *filer_pb.Entry { return otherContent(otherVersion(e)) },
			s3_constants.LegalHoldOn, "1", "1"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			existing := tagged(copiedChunk, sourceChunk, "1", "", 0)
			if tt.pending {
				existing.Extended[filer.ExtRemoteRenameSourceKey] = []byte("/buckets/b/old")
			}
			replayed := tagged(sourceChunk, "", "2", s3_constants.LegalHoldOn, 100)
			live := tt.live(tagged(sourceChunk, "", "3", s3_constants.LegalHoldOff, 200))
			fs, dst, _ := metadataSinkWithSource(t, existing, &sourceFilerServer{entry: live})
			if err := fs.CreateEntry("/buckets/b/o", replayed, nil); err != nil {
				t.Fatalf("CreateEntry: %v", err)
			}
			updated := dst.lastUpdate.Load()
			if dst.creates.Load() != 0 || dst.updates.Load() != 1 || updated == nil {
				t.Fatalf("want one metadata update: creates %d updates %d", dst.creates.Load(), dst.updates.Load())
			}
			if hold := string(updated.GetExtended()[s3_constants.ExtLegalHoldKey]); hold != tt.wantHold {
				t.Fatalf("legal hold %q, want %q", hold, tt.wantHold)
			}
			if tag := string(updated.GetExtended()[s3_constants.AmzObjectTaggingPrefix+"t"]); tag != tt.wantTag {
				t.Fatalf("tag %q, want %q", tag, tt.wantTag)
			}
			if version := string(updated.GetExtended()[s3_constants.ExtVersionIdKey]); version != tt.wantVers {
				t.Fatalf("version %q, want %q", version, tt.wantVers)
			}
			if c := updated.GetChunks(); len(c) != 1 || c[0].GetFileIdString() != copiedChunk {
				t.Fatalf("the copy must keep its chunk, got %v", c)
			}
			if marker := string(updated.GetExtended()[filer.ExtRemoteRenameSourceKey]); (marker != "") != tt.pending {
				t.Fatalf("remote rename marker %q", marker)
			}
		})
	}
}

// A refused metadata update is retried: a filer whose ring view differs from
// the forwarder's refuses with PermissionDenied for a while, and a concurrent
// write fails the condition. Neither copies the content.
func TestCreateEntryRetriesRefusedMetadataUpdate(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+8*day)
	for _, tt := range []struct {
		code    codes.Code
		wantErr bool
	}{
		{codes.PermissionDenied, true},
		{codes.FailedPrecondition, true},
	} {
		fs, dst, _ := metadataSink(t, existing, incoming)
		dst.updateCode.Store(uint32(tt.code))
		err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil)
		if (err != nil) != tt.wantErr {
			t.Fatalf("%v: CreateEntry error %v, want error %v", tt.code, err, tt.wantErr)
		}
		if dst.updates.Load() != 1 || dst.creates.Load() != 0 {
			t.Fatalf("%v: want one refused update and no copy: creates %d updates %d", tt.code, dst.creates.Load(), dst.updates.Load())
		}
	}
}

// A chunk the source stored again under a new file id, with the same bytes, as
// a restore from another copy does: the copy keeps its chunk, which now names
// the new file id as its source, and nothing is copied.
func TestCreateEntryRebindsChunkStoredAgain(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	incoming := lockedVersion(restoredChunk, "", s3_constants.RetentionModeGovernance, now+7*day)
	fs, dst, volumeLookups := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.creates.Load() != 0 || dst.updates.Load() != 1 || volumeLookups.Load() != 0 {
		t.Fatalf("want one metadata update and no copy: creates %d updates %d volume lookups %d",
			dst.creates.Load(), dst.updates.Load(), volumeLookups.Load())
	}
	c := dst.lastUpdate.Load().GetChunks()
	if len(c) != 1 || c[0].GetFileIdString() != copiedChunk || c[0].GetSourceFileIdString() != restoredChunk {
		t.Fatalf("the copy must keep its chunk and name the new source chunk, got %v", c)
	}
}

// A replayed event can be older than what the destination already took. The
// update must then write the source's current version, so that tags, the
// version pointer and the chunk's source file id are not rolled back.
func TestCreateEntryWritesCurrentSourceVersion(t *testing.T) {
	now := time.Now().Unix()
	tagged := func(fileId, sourceFileId, tag string, commitTsNs int64) *filer_pb.Entry {
		e := lockedVersion(fileId, sourceFileId, s3_constants.RetentionModeGovernance, now+7*day)
		e.Extended[s3_constants.AmzObjectTaggingPrefix+"t"] = []byte(tag)
		e.CommitTsNs = commitTsNs
		return e
	}
	pointer := func(latest string, commitTsNs int64) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name: "o.versions", IsDirectory: true, CommitTsNs: commitTsNs,
			Attributes: &filer_pb.FuseAttributes{Mtime: 1000, FileMode: 0o40755},
			Extended:   map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte(latest)},
		}
	}
	withoutETag := func(e *filer_pb.Entry) *filer_pb.Entry {
		e.Chunks[0].ETag = ""
		return e
	}
	otherContent := func(e *filer_pb.Entry) *filer_pb.Entry {
		e.Attributes.Mtime++
		e.Chunks[0].ETag = "other"
		return e
	}
	notFound := func(dir, name string) (*filer_pb.Entry, error) { return nil, filer_pb.ErrNotFound }
	tests := []struct {
		name                     string
		key                      string
		existing, replayed, live *filer_pb.Entry
		lookupFn                 func(dir, name string) (*filer_pb.Entry, error)
		wantUpdate               bool
		wantTag, wantSource      string
	}{
		{"older event, the destination holds the current version", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, restoredChunk, "2", 0), tagged(sourceChunk, "", "1", 100), tagged(restoredChunk, "", "2", 200),
			nil, false, "", ""},
		{"older event, the source changed again", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, restoredChunk, "2", 0), tagged(sourceChunk, "", "1", 100), tagged(restoredChunk, "", "3", 300),
			nil, true, "3", restoredChunk},
		// the source restored its chunk from the destination's copy: the copy
		// keeps its chunk and names the new source chunk, which names the copy
		{"older event, the source stored its chunk again from the copy", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, sourceChunk, "1", 0), tagged(sourceChunk, "", "2", 100), tagged(restoredChunk, copiedChunk, "2", 200),
			nil, true, "2", restoredChunk},
		{"the same without an ETag to compare", "/buckets/b/o.versions/v_1",
			withoutETag(tagged(copiedChunk, sourceChunk, "1", 0)), withoutETag(tagged(sourceChunk, "", "2", 100)),
			withoutETag(tagged(restoredChunk, copiedChunk, "2", 200)),
			nil, true, "2", sourceChunk},
		{"older event without commit stamps, chunk stored again since", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, restoredChunk, "2", 0), tagged(sourceChunk, "", "2", 0), tagged(restoredChunk, "", "2", 0),
			nil, false, "", ""},
		{"the source's answer lags the event", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, sourceChunk, "1", 0), tagged(sourceChunk, "", "2", 200), tagged(sourceChunk, "", "1", 100),
			nil, true, "2", sourceChunk},
		{"older latest version pointer", "/buckets/b/o.versions",
			pointer("v_2", 0), pointer("v_1", 100), pointer("v_2", 200),
			nil, false, "", ""},
		{"older event, the source wrote other content since", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, sourceChunk, "1", 0), tagged(sourceChunk, "", "2", 100), otherContent(tagged("5,02", "", "3", 300)),
			nil, false, "", ""},
		{"the source deleted the entry", "/buckets/b/o.versions/v_1",
			tagged(copiedChunk, sourceChunk, "2", 0), tagged(sourceChunk, "", "1", 100), nil,
			notFound, false, "", ""},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, dst, volumeLookups := metadataSinkWithSource(t, tt.existing, &sourceFilerServer{entry: tt.live, lookupFn: tt.lookupFn})
			if err := fs.CreateEntry(tt.key, tt.replayed, nil); err != nil {
				t.Fatalf("CreateEntry: %v", err)
			}
			if dst.creates.Load() != 0 || volumeLookups.Load() != 0 {
				t.Fatalf("nothing may be copied: creates %d volume lookups %d", dst.creates.Load(), volumeLookups.Load())
			}
			if !tt.wantUpdate {
				if dst.updates.Load() != 0 {
					t.Fatalf("the destination must be left as it is, got %+v", dst.lastUpdate.Load())
				}
				return
			}
			updated := dst.lastUpdate.Load()
			if dst.updates.Load() != 1 || updated == nil {
				t.Fatalf("want one metadata update, got %d", dst.updates.Load())
			}
			if tag := string(updated.GetExtended()[s3_constants.AmzObjectTaggingPrefix+"t"]); tag != tt.wantTag {
				t.Fatalf("tag %q, want %q", tag, tt.wantTag)
			}
			if c := updated.GetChunks(); len(c) != 1 || c[0].GetFileIdString() != copiedChunk || c[0].GetSourceFileIdString() != tt.wantSource {
				t.Fatalf("chunk %v, want %s naming %s", c, copiedChunk, tt.wantSource)
			}
		})
	}
}

// When the source deleted the entry before the event is replayed, or cannot be
// read, the event still tells the entry's lock: the copy takes the stronger
// lock and the later WORM stamp, and keeps its other metadata and its chunks,
// which an older event would roll back. A source that cannot be read retries
// the event for the rest.
func TestCreateEntryUnreadableSourceKeepsStrongerLock(t *testing.T) {
	now := time.Now().Unix()
	const gov, comp = s3_constants.RetentionModeGovernance, s3_constants.RetentionModeCompliance
	locked := func(fileId, sourceFileId, mode string, days int64, hold string, worm int64, tag string) *filer_pb.Entry {
		e := lockedVersion(fileId, sourceFileId, mode, now+days*day)
		if hold != "" {
			e.Extended[s3_constants.ExtLegalHoldKey] = []byte(hold)
		}
		e.Extended[s3_constants.AmzObjectTaggingPrefix+"t"] = []byte(tag)
		e.WormEnforcedAtTsNs = worm
		return e
	}
	answers := []struct {
		name    string
		err     error
		retried bool
	}{
		{"deleted", filer_pb.ErrNotFound, false},
		{"failed lookup", errors.New("source unavailable"), true},
		{"not-found text on another status", status.Error(codes.Unavailable, filer_pb.ErrNotFound.Error()), true},
	}
	for _, tt := range []struct {
		name               string
		existing, replayed *filer_pb.Entry
		wantUpdate         bool
		wantMode           string
		wantDays           int64
		wantHold           string
		wantWorm           int64
	}{
		{"longer retention", locked(copiedChunk, sourceChunk, gov, 7, "", 5, "b"), locked(restoredChunk, "", gov, 30, "", 5, "r"),
			true, gov, 30, "", 5},
		{"longer governance over a shorter compliance", locked(copiedChunk, sourceChunk, comp, 7, "", 5, "b"), locked(restoredChunk, "", gov, 30, "", 5, "r"),
			true, comp, 30, "", 5},
		{"legal hold and a later WORM stamp", locked(copiedChunk, sourceChunk, gov, 30, "", 5, "b"), locked(restoredChunk, "", gov, 7, s3_constants.LegalHoldOn, 9, "r"),
			true, gov, 30, s3_constants.LegalHoldOn, 9},
		{"weaker lock", locked(copiedChunk, sourceChunk, comp, 30, s3_constants.LegalHoldOn, 9, "b"), locked(restoredChunk, "", gov, 7, s3_constants.LegalHoldOff, 5, "r"),
			false, "", 0, "", 0},
		{"longer governance over an expired compliance", locked(copiedChunk, sourceChunk, comp, -1, "", 5, "b"), locked(restoredChunk, "", gov, 30, "", 5, "r"),
			true, gov, 30, "", 5},
	} {
		for _, answer := range answers {
			lookupFn := func(dir, name string) (*filer_pb.Entry, error) { return nil, answer.err }
			t.Run(tt.name+", "+answer.name, func(t *testing.T) {
				fs, dst, volumeLookups := metadataSinkWithSource(t, tt.existing, &sourceFilerServer{lookupFn: lookupFn})
				if err := fs.CreateEntry("/buckets/b/o.versions/v_1", tt.replayed, nil); (err != nil) != answer.retried {
					t.Fatalf("CreateEntry error %v, want retried %v", err, answer.retried)
				}
				if dst.creates.Load() != 0 || volumeLookups.Load() != 0 {
					t.Fatalf("nothing may be copied: creates %d volume lookups %d", dst.creates.Load(), volumeLookups.Load())
				}
				if !tt.wantUpdate {
					if dst.updates.Load() != 0 {
						t.Fatalf("the copy's lock is the stronger one, nothing to write: %+v", dst.lastUpdate.Load())
					}
					return
				}
				updated := dst.lastUpdate.Load()
				if dst.updates.Load() != 1 || updated == nil {
					t.Fatalf("want one update of the lock, got %d", dst.updates.Load())
				}
				if mode, until := retention(updated); mode != tt.wantMode || until != now+tt.wantDays*day {
					t.Fatalf("retention %s until %d, want %s until %d", mode, until, tt.wantMode, now+tt.wantDays*day)
				}
				if hold := string(updated.GetExtended()[s3_constants.ExtLegalHoldKey]); hold != tt.wantHold {
					t.Fatalf("legal hold %q, want %q", hold, tt.wantHold)
				}
				if updated.WormEnforcedAtTsNs != tt.wantWorm {
					t.Fatalf("WORM stamp %d, want %d", updated.WormEnforcedAtTsNs, tt.wantWorm)
				}
				if tag := string(updated.GetExtended()[s3_constants.AmzObjectTaggingPrefix+"t"]); tag != "b" {
					t.Fatalf("tag %q, want the copy's own b", tag)
				}
				if c := updated.GetChunks(); len(c) != 1 || c[0].GetFileIdString() != copiedChunk || c[0].GetSourceFileIdString() != sourceChunk {
					t.Fatalf("the copy's chunk must stay as it is, got %v", c)
				}
			})
		}
	}
}

// A resolved-latest write of content the destination holds still brings a
// later WORM stamp of the same version, through a metadata update that expects
// the destination entry it was decided on.
func TestCreateEntryLatestTakesLaterWormStamp(t *testing.T) {
	existing := inlineVersion("same", 1000)
	incoming := inlineVersion("same", 1000)
	incoming.WormEnforcedAtTsNs = 77
	fs, dst, _ := metadataSink(t, existing, incoming)
	if err := fs.CreateEntryLatest("/buckets/b/o", incoming, nil); err != nil {
		t.Fatalf("CreateEntryLatest: %v", err)
	}
	updated := dst.lastUpdate.Load()
	if dst.creates.Load() != 0 || dst.updates.Load() != 1 || updated.GetWormEnforcedAtTsNs() != 77 || string(updated.GetContent()) != "same" {
		t.Fatalf("want the later WORM stamp written alone: creates %d updates %d entry %+v", dst.creates.Load(), dst.updates.Load(), updated)
	}
	clauses := dst.lastCondition.Load().GetClauses()
	if len(clauses) != 1 || clauses[0].GetKind() != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(clauses[0].GetExpectedEntry(), existing) {
		t.Fatalf("the update must expect the looked-up entry, got %v", clauses)
	}
	existing.WormEnforcedAtTsNs = 77
	fs, dst, _ = metadataSink(t, existing, incoming)
	if err := fs.CreateEntryLatest("/buckets/b/o", incoming, nil); err != nil {
		t.Fatalf("CreateEntryLatest: %v", err)
	}
	if dst.creates.Load() != 0 || dst.updates.Load() != 0 {
		t.Fatalf("the destination holds the stamp already, nothing to write: creates %d updates %d", dst.creates.Load(), dst.updates.Load())
	}
}

// filer.backup -s3.flattenVersions writes another version over the key. That
// version comes with its own lock and WORM stamp: a legal hold or a mode of
// the version it replaces must not stay on the new content. New content of an
// unversioned key, or of the null version, is another object too. Over the
// same version, the stronger lock and the later stamp stay.
func TestCreateEntryLatestLockOfAnotherVersion(t *testing.T) {
	now := time.Now().Unix()
	version := func(content, versionId, mode string, days int64, hold string, worm, mtime int64) *filer_pb.Entry {
		e := inlineVersion(content, mtime)
		e.Extended = map[string][]byte{
			s3_constants.ExtObjectLockModeKey:     []byte(mode),
			s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(now+days*day, 10)),
		}
		if versionId != "" {
			e.Extended[s3_constants.ExtVersionIdKey] = []byte(versionId)
		}
		if hold != "" {
			e.Extended[s3_constants.ExtLegalHoldKey] = []byte(hold)
		}
		e.WormEnforcedAtTsNs = worm
		return e
	}
	for _, tt := range []struct {
		name                             string
		existingVersion, incomingVersion string
		wantMode, wantHold               string
		wantDays, wantWorm               int64
	}{
		{"another version", "1", "2", s3_constants.RetentionModeGovernance, "", 7, 40},
		{"the same version", "1", "1", s3_constants.RetentionModeCompliance, s3_constants.LegalHoldOn, 30, 50},
		{"an unversioned key", "", "", s3_constants.RetentionModeGovernance, "", 7, 40},
		{"the null version", "null", "null", s3_constants.RetentionModeGovernance, "", 7, 40},
	} {
		t.Run(tt.name, func(t *testing.T) {
			existing := version("old", tt.existingVersion, s3_constants.RetentionModeCompliance, 30, s3_constants.LegalHoldOn, 50, 1000)
			incoming := version("new", tt.incomingVersion, s3_constants.RetentionModeGovernance, 7, "", 40, 900)
			fs, dst, _ := metadataSink(t, existing, incoming)
			if err := fs.CreateEntryLatest("/buckets/b/o", incoming, nil); err != nil {
				t.Fatalf("CreateEntryLatest: %v", err)
			}
			created := dst.lastCreate.Load()
			if dst.creates.Load() != 1 || created == nil || string(created.Content) != "new" {
				t.Fatalf("want the resolved version written: creates %d entry %+v", dst.creates.Load(), created)
			}
			if mode, until := retention(created); mode != tt.wantMode || until != now+tt.wantDays*day {
				t.Fatalf("retention %s until %d, want %s until %d", mode, until, tt.wantMode, now+tt.wantDays*day)
			}
			if hold := string(created.GetExtended()[s3_constants.ExtLegalHoldKey]); hold != tt.wantHold {
				t.Fatalf("legal hold %q, want %q", hold, tt.wantHold)
			}
			if created.WormEnforcedAtTsNs != tt.wantWorm {
				t.Fatalf("WORM stamp %d, want %d", created.WormEnforcedAtTsNs, tt.wantWorm)
			}
		})
	}
}

// New content is copied as before: the chunk is fetched, and no metadata-only
// update stands in for it.
func TestCreateEntryCopiesChangedContent(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	incoming := lockedVersion("5,02", "", s3_constants.RetentionModeGovernance, now+7*day)
	incoming.Attributes.Mtime++
	incoming.Chunks[0].ETag = "other"
	fs, dst, volumeLookups := metadataSink(t, existing, incoming)

	// the source cannot serve the chunk; the point is that the copy is tried
	prevGrace := sourceRecoveryGrace
	sourceRecoveryGrace = 200 * time.Millisecond
	t.Cleanup(func() { sourceRecoveryGrace = prevGrace })

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err == nil {
		t.Fatal("copying a chunk the source cannot serve must fail")
	}
	if volumeLookups.Load() == 0 {
		t.Fatal("new content must be copied")
	}
	if dst.updates.Load() != 0 || dst.creates.Load() != 0 {
		t.Fatalf("nothing may be written without the data: creates %d updates %d", dst.creates.Load(), dst.updates.Load())
	}
}

// Inline content and a remote object are content too: other bytes there are
// written in full, not as a metadata update over the old ones.
func TestCreateEntryCopiesOtherInlineContent(t *testing.T) {
	remote := func(etag string) *filer_pb.Entry {
		e := inlineVersion("", 1000)
		e.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "cloud", RemoteETag: etag, RemoteSize: 4}
		return e
	}
	for _, tt := range []struct {
		name               string
		existing, incoming *filer_pb.Entry
	}{
		{"inline content", inlineVersion("old", 1000), inlineVersion("new", 1001)},
		{"remote object", remote("a"), func() *filer_pb.Entry { e := remote("b"); e.Attributes.Mtime++; return e }()},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs, dst, _ := metadataSink(t, tt.existing, tt.incoming)
			if err := fs.CreateEntry("/buckets/b/o.versions/v_1", tt.incoming, nil); err != nil {
				t.Fatalf("CreateEntry: %v", err)
			}
			created := dst.lastCreate.Load()
			if dst.updates.Load() != 0 || dst.creates.Load() != 1 || created == nil {
				t.Fatalf("want the entry written in full: creates %d updates %d", dst.creates.Load(), dst.updates.Load())
			}
			if string(created.Content) != string(tt.incoming.Content) || created.GetRemoteEntry().GetRemoteETag() != tt.incoming.GetRemoteEntry().GetRemoteETag() {
				t.Fatalf("the source's content must be written, got %+v", created)
			}
		})
	}
}

// A write of other bytes over the same object version never weakens its lock
// either: a shorter retention, GOVERNANCE for COMPLIANCE, a lifted legal hold
// and an earlier WORM stamp on the source leave the copy's lock as it was.
func TestCreateEntryCopyKeepsStrongerLock(t *testing.T) {
	now := time.Now().Unix()
	existing := inlineVersion("old", 1000)
	existing.Extended = map[string][]byte{
		s3_constants.ExtVersionIdKey:          []byte("1"),
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeCompliance),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(now+8*day, 10)),
		s3_constants.ExtLegalHoldKey:          []byte(s3_constants.LegalHoldOn),
	}
	existing.WormEnforcedAtTsNs = 50
	incoming := inlineVersion("new", 1001)
	incoming.Extended = map[string][]byte{
		s3_constants.ExtVersionIdKey:          []byte("1"),
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeGovernance),
		s3_constants.ExtRetentionUntilDateKey: []byte(strconv.FormatInt(now+7*day, 10)),
		s3_constants.ExtLegalHoldKey:          []byte(s3_constants.LegalHoldOff),
	}
	incoming.WormEnforcedAtTsNs = 40
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	created := dst.lastCreate.Load()
	if dst.creates.Load() != 1 || created == nil || string(created.Content) != "new" {
		t.Fatalf("want the new content written: creates %d entry %+v", dst.creates.Load(), created)
	}
	if mode, until := retention(created); mode != s3_constants.RetentionModeCompliance || until != now+8*day {
		t.Fatalf("retention %s until %d, want COMPLIANCE until %d", mode, until, now+8*day)
	}
	if hold := string(created.GetExtended()[s3_constants.ExtLegalHoldKey]); hold != s3_constants.LegalHoldOn {
		t.Fatalf("legal hold %q, want ON", hold)
	}
	if created.WormEnforcedAtTsNs != 50 {
		t.Fatalf("WORM stamp %d, want the copy's 50", created.WormEnforcedAtTsNs)
	}
}

// A written entry carries the later WORM stamp: the source's for a new entry,
// and never an earlier one than the entry of the same version it replaces.
func TestCreateEntryCopyWormStamp(t *testing.T) {
	for _, tt := range []struct {
		name                       string
		existing                   *filer_pb.Entry
		incomingWorm, existingWorm int64
		want                       int64
	}{
		{"new entry", nil, 9, 0, 9},
		{"the copy's stamp is later", inlineVersion("old", 1000), 40, 50, 50},
		{"the source's stamp is later", inlineVersion("old", 1000), 50, 40, 50},
	} {
		t.Run(tt.name, func(t *testing.T) {
			version := map[string][]byte{s3_constants.ExtVersionIdKey: []byte("1")}
			if tt.existing != nil {
				tt.existing.WormEnforcedAtTsNs = tt.existingWorm
				tt.existing.Extended = version
			}
			incoming := inlineVersion("new", 1001)
			incoming.WormEnforcedAtTsNs = tt.incomingWorm
			incoming.Extended = version
			fs, dst, _ := metadataSink(t, tt.existing, incoming)
			if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
				t.Fatalf("CreateEntry: %v", err)
			}
			if created := dst.lastCreate.Load(); created == nil || created.WormEnforcedAtTsNs != tt.want {
				t.Fatalf("WORM stamp of %+v, want %d", created, tt.want)
			}
		})
	}
}

// A destination with a newer mtime holds a later version; an older event must
// not roll its metadata back.
func TestCreateEntryKeepsNewerDestination(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	existing.Attributes.Mtime++
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+8*day)
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.updates.Load() != 0 || dst.creates.Load() != 0 {
		t.Fatalf("a newer destination must be kept: creates %d updates %d", dst.creates.Load(), dst.updates.Load())
	}
}

// With deletes replicated, filer.sync updates in place through UpdateEntry and
// the copy mirrors the source: a retention shortened with a governance bypass
// is shortened on the copy too, since the source's delete would remove the copy
// whatever its lock. The WORM stamp is carried over and never cleared.
func TestUpdateEntryMirrorsLockAndKeepsWormStamp(t *testing.T) {
	now := time.Now().Unix()
	for _, tt := range []struct {
		name                       string
		existingWorm, incomingWorm int64
		wantWorm                   int64
	}{
		{"source stamp carried over", 0, 9, 9},
		{"destination stamp kept", 9, 0, 9},
	} {
		t.Run(tt.name, func(t *testing.T) {
			existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+8*day)
			existing.WormEnforcedAtTsNs = tt.existingWorm
			oldEntry := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+8*day)
			incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+6*day)
			incoming.WormEnforcedAtTsNs = tt.incomingWorm
			fs, dst, volumeLookups := metadataSink(t, existing, incoming)

			if _, err := fs.UpdateEntry("/buckets/b/o.versions/v_1", oldEntry, "/buckets/b/o.versions", incoming, true, nil); err != nil {
				t.Fatalf("UpdateEntry: %v", err)
			}
			if dst.updates.Load() != 1 || volumeLookups.Load() != 0 {
				t.Fatalf("want one update and no copy: updates %d volume lookups %d", dst.updates.Load(), volumeLookups.Load())
			}
			updated := dst.lastUpdate.Load()
			if _, until := retention(updated); until != now+6*day {
				t.Fatalf("retain until %d, want the source's %d", until, now+6*day)
			}
			if updated.WormEnforcedAtTsNs != tt.wantWorm {
				t.Fatalf("WORM stamp %d, want %d", updated.WormEnforcedAtTsNs, tt.wantWorm)
			}
		})
	}
}

// KvGet answers that the destination holds no hard-linked file yet.
func (s *recordingFilerServer) KvGet(context.Context, *filer_pb.KvGetRequest) (*filer_pb.KvGetResponse, error) {
	return &filer_pb.KvGetResponse{}, nil
}

// A name of a file the target linked on its own is another file than the
// source's: catching up its metadata would change all its names.
func TestCreateEntryLeavesTargetLinkedFile(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	existing.HardLinkId, existing.HardLinkCounter = filer.NewHardLinkId(), 2
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+7*day)
	incoming.Extended[s3_constants.AmzObjectTaggingPrefix+"a"] = []byte("3")
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if dst.updates.Load() != 0 || dst.creates.Load() != 0 {
		t.Fatalf("the linked file was written: %d updates, %d creates", dst.updates.Load(), dst.creates.Load())
	}
}

// A copy that the source has linked since becomes a name of the linked file,
// which a metadata update of the copy alone would never make it.
func TestCreateEntryLinksCopyOfLinkedFile(t *testing.T) {
	now := time.Now().Unix()
	existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
	incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+7*day)
	incoming.Extended[s3_constants.AmzObjectTaggingPrefix+"a"] = []byte("3")
	incoming.HardLinkId, incoming.HardLinkCounter = filer.NewHardLinkId(), 2
	fs, dst, _ := metadataSink(t, existing, incoming)

	if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
		t.Fatalf("CreateEntry: %v", err)
	}
	if got, want := dst.lastUpdate.Load().GetHardLinkId(), fs.targetLinkId(incoming.HardLinkId); !bytes.Equal(got, want) {
		t.Fatalf("copy written with link %x, want %x", got, want)
	}
}

// A metadata update keeps the inode number the copy shows on the target.
func TestCreateEntryMetadataUpdateKeepsInode(t *testing.T) {
	now := time.Now().Unix()
	for _, stored := range []uint64{0, 8} {
		existing := lockedVersion(copiedChunk, sourceChunk, s3_constants.RetentionModeGovernance, now+7*day)
		existing.Attributes.Inode, existing.Attributes.Crtime = stored, 1600000000
		incoming := lockedVersion(sourceChunk, "", s3_constants.RetentionModeGovernance, now+7*day)
		incoming.Attributes.Inode = 12345
		incoming.Extended[s3_constants.AmzObjectTaggingPrefix+"a"] = []byte("3")
		fs, dst, _ := metadataSink(t, existing, incoming)

		if err := fs.CreateEntry("/buckets/b/o.versions/v_1", incoming, nil); err != nil {
			t.Fatalf("CreateEntry: %v", err)
		}
		want := filer.FromPbEntry("/buckets/b/o.versions", existing).ShownInode()
		if got := dst.lastUpdate.Load().GetAttributes().GetInode(); got != want {
			t.Errorf("stored inode %d: updated to %d, want %d", stored, got, want)
		}
	}
}

// The target filer makes a missing parent folder with the current time, and the
// source's folder keeps its older mtime when its mode or attributes change.
func TestUpdateEntryReachesFolderTheTargetMadeAsParent(t *testing.T) {
	folder := func(mtime, crtime int64, mode uint32) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, Crtime: crtime, FileMode: mode}}
	}
	old, changed := folder(100, 90, 0o755), folder(100, 90, 0o700)
	changed.Extended = map[string][]byte{"xattr-user.a": []byte("b")}
	chmodded := folder(200, 200, 0o750)
	chmodded.Attributes.Ctime = 300
	sameSecond := folder(200, 200, 0o750)
	sameSecond.Attributes.MtimeNs, sameSecond.Attributes.Ctime, sameSecond.Attributes.CtimeNs = 100, 200, 900

	for name, tc := range map[string]struct {
		existing *filer_pb.Entry
		updates  int32
	}{
		"made as a parent":      {folder(200, 200, 0o755), 1},
		"changed on the target": {folder(300, 200, 0o755), 0},
		"chmod on the target":   {chmodded, 0},
		"chmod right after":     {sameSecond, 0},
		"made with mode 750":    {folder(200, 200, 0o750), 0},
	} {
		t.Run(name, func(t *testing.T) {
			dst, dstAddr := startRecordingFiler(t, tc.existing)
			fs := &FilerSink{
				filerSource:    startSourceFilerWithEntry(t, changed, ""),
				dir:            "/dst",
				grpcAddress:    dstAddr,
				grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
				executor:       util.NewLimitedConcurrentExecutor(1),
			}
			if _, err := fs.UpdateEntry("/dst/d", old, "/dst", changed, false, nil); err != nil {
				t.Fatal(err)
			}
			if got := dst.updates.Load(); got != tc.updates {
				t.Fatalf("%d updates, want %d", got, tc.updates)
			}
			if got := dst.lastUpdate.Load(); got != nil && (got.Attributes.FileMode != 0o700 || len(got.Extended) != 1) {
				t.Fatalf("the folder got mode %o and %d attributes", got.Attributes.FileMode, len(got.Extended))
			}
		})
	}
}

// A chmod on the target between the look at such a folder and its update stays.
func TestUpdateEntryKeepsFolderChangedMeanwhile(t *testing.T) {
	folder := func(mtime int64, mode uint32) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, Crtime: mtime, FileMode: mode}}
	}
	chmodded := folder(200, 0o750)
	chmodded.Attributes.Ctime = 300
	old, changed := folder(100, 0o755), folder(100, 0o700)

	var target *moveCluster
	target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) {
		target.put("/dst", chmodded) // the sink asks the source in between
		return changed, nil
	})
	target.put("/dst", folder(200, 0o755))
	_, err := fs.UpdateEntry("/dst/d", old, "/dst", changed, false, nil)
	require.Error(t, err, "the event has to come again")
	require.Equal(t, uint32(0o750), target.at("/dst/d").Attributes.FileMode)
	_, err = fs.UpdateEntry("/dst/d", old, "/dst", changed, false, nil)
	require.NoError(t, err)
	require.Equal(t, uint32(0o750), target.at("/dst/d").Attributes.FileMode)
}

// While the source cannot be asked, an event does not replace such a folder: it can be
// an old one, and the folder one that was synced since.
func TestUpdateEntryKeepsNewerFolderWhileTheSourceIsUnreachable(t *testing.T) {
	folder := func(mtime int64, mode uint32) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, Crtime: mtime, FileMode: mode}}
	}
	old, changed := folder(100, 0o755), folder(100, 0o700)
	target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) {
		return nil, status.Error(codes.Internal, "the store is down")
	})
	target.put("/dst", folder(200, 0o755))
	_, err := fs.UpdateEntry("/dst/d", old, "/dst", changed, false, nil)
	require.Error(t, err, "the event has to come again")
	require.Equal(t, uint32(0o755), target.at("/dst/d").Attributes.FileMode)
}

// Such a folder gets what the source has now, not what an older event says, also when
// the source cannot be asked a second time.
func TestUpdateEntryBringsFolderToTheCurrentSourceVersion(t *testing.T) {
	folder := func(mtime, commitTsNs int64, mode uint32) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "d", IsDirectory: true, CommitTsNs: commitTsNs, Attributes: &filer_pb.FuseAttributes{Mtime: mtime, Crtime: mtime, FileMode: mode}}
	}
	old, replayed := folder(100, 1000, 0o755), folder(100, 2000, 0o700)
	file := folder(100, 3000, 0o644)
	file.IsDirectory = false

	for name, tc := range map[string]struct {
		live *filer_pb.Entry
		mode uint32
	}{
		"chmod since":          {folder(100, 3000, 0o750), 0o750},
		"removed since":        {nil, 0o755},
		"replaced by a file":   {file, 0o755},
		"the event is current": {replayed, 0o700},
	} {
		t.Run(name, func(t *testing.T) {
			lookups := 0
			target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) {
				if lookups++; lookups > 1 {
					return nil, status.Error(codes.Internal, "the store is down")
				}
				if tc.live == nil {
					return nil, filer_pb.ErrNotFound
				}
				return tc.live, nil
			})
			target.put("/dst", folder(200, 0, 0o755))
			_, err := fs.UpdateEntry("/dst/d", old, "/dst", replayed, false, nil)
			require.NoError(t, err)
			require.Equal(t, tc.mode, target.at("/dst/d").Attributes.FileMode)
			require.True(t, target.at("/dst/d").IsDirectory)
		})
	}
}

// A folder can hold data, as the object of a key that ends in a slash. The target
// keeps a newer one that does, and one without data gets all that the source has.
func TestUpdateEntryOfFolderWithData(t *testing.T) {
	folder := func(mtime, commitTsNs int64, mode uint32, ids string) *filer_pb.Entry {
		entry := sourceFile("d", mtime, 0, ids)
		entry.IsDirectory, entry.CommitTsNs = true, commitTsNs
		entry.Attributes.Crtime, entry.Attributes.FileMode = mtime, mode
		return entry
	}
	inline := folder(200, 0, 0o755, "")
	inline.Content = []byte("target")

	for name, tc := range map[string]struct {
		existing *filer_pb.Entry
		mode     uint32
		sources  []string
	}{
		"own chunks":  {folder(200, 0, 0o755, "x"), 0o755, []string{""}},
		"own content": {inline, 0o755, nil},
		"no data":     {folder(200, 0, 0o755, ""), 0o750, []string{moveChunk("a", 0).FileId, moveChunk("b", 1).FileId}},
	} {
		t.Run(name, func(t *testing.T) {
			old, replayed, live := folder(100, 1000, 0o755, "a"), folder(100, 2000, 0o700, "a"), folder(100, 3000, 0o750, "ab")
			target, fs := newMoveCluster(t, func(dir, name string) (*filer_pb.Entry, error) { return live, nil })
			target.put("/dst", tc.existing)
			_, err := fs.UpdateEntry("/dst/d", old, "/dst", replayed, false, nil)
			require.NoError(t, err)

			got := target.at("/dst/d")
			var sources []string
			for _, chunk := range got.Chunks {
				sources = append(sources, chunk.SourceFileId)
			}
			require.Equal(t, tc.mode, got.Attributes.FileMode)
			require.Equal(t, tc.sources, sources)
			require.Equal(t, tc.existing.Content, got.Content)
		})
	}
}
