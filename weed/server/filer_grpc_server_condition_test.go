package weed_server

import (
	"context"
	"fmt"
	"os"
	"strconv"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func entryWithETag(etag string, mtime time.Time) *filer.Entry {
	return &filer.Entry{
		FullPath: "/test/obj",
		Attr:     filer.Attr{Mtime: mtime},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte(etag)},
	}
}

// one wraps a single clause into a condition.
func one(c *filer_pb.WriteCondition_Clause) *filer_pb.WriteCondition {
	return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{c}}
}

func TestWriteConditionSatisfied(t *testing.T) {
	base := time.Unix(1700000000, 0)
	present := entryWithETag("abc", base)
	plainDir := &filer.Entry{FullPath: "/test/obj", Attr: filer.Attr{Mode: os.ModeDir | 0755}}
	objectDir := &filer.Entry{FullPath: "/test/obj", Attr: filer.Attr{Mode: os.ModeDir | 0755, Mime: "text/plain"}}

	numbered := &filer.Entry{FullPath: "/test/obj", Attr: filer.Attr{Inode: 7}, Extended: map[string][]byte{"k": nil}}
	cases := []struct {
		name string
		cond *filer_pb.WriteCondition
		cur  *filer.Entry
		want bool
	}{
		{"empty-absent", &filer_pb.WriteCondition{}, nil, true},
		{"ifinode-same", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_INODE, Inode: 7}), numbered, true},
		{"ifinode-other", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_INODE, Inode: 8}), numbered, false},
		{"ifinode-unnumbered", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_INODE, Inode: 7}), present, false},
		{"ifinode-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_INODE}), nil, false},
		{"extexists-hit", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_EXISTS, ExtKey: "k"}), numbered, true},
		{"extexists-miss", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_EXISTS, ExtKey: "x"}), numbered, false},
		{"extexists-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_EXISTS, ExtKey: "k"}), nil, false},
		{"extnotexists-hit", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS, ExtKey: "k"}), numbered, false},
		{"extnotexists-miss", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS, ExtKey: "x"}), numbered, true},
		{"extnotexists-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS, ExtKey: "k"}), nil, true},
		{"ifnotexists-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}), nil, true},
		{"ifnotexists-present", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}), present, false},
		{"ifexists-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXISTS}), nil, false},
		{"ifexists-present", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXISTS}), present, true},
		{"ifexists-plain-dir", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXISTS}), plainDir, true},
		{"ifobjectexists-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_OBJECT_EXISTS}), nil, false},
		{"ifobjectexists-present", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_OBJECT_EXISTS}), present, true},
		{"ifobjectexists-plain-dir", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_OBJECT_EXISTS}), plainDir, false},
		{"ifobjectexists-object-dir", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_OBJECT_EXISTS}), objectDir, true},
		{"etagmatch-hit", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"abc"`}}), present, true},
		{"etagmatch-miss", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"zzz"`}}), present, false},
		{"etagmatch-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"abc"`}}), nil, false},
		{"etagnotmatch-hit", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: []string{`"abc"`}}), present, false},
		{"etagnotmatch-miss", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: []string{`"zzz"`}}), present, true},
		{"etagnotmatch-absent", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: []string{`"abc"`}}), nil, true},
		{"unmodsince-ok", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: base.Unix()}), present, true},
		{"unmodsince-fail", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: base.Unix() - 1}), present, false},
		{"modsince-ok", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_MODIFIED_SINCE, UnixTime: base.Unix() - 1}), present, true},
		{"modsince-fail", one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_MODIFIED_SINCE, UnixTime: base.Unix()}), present, false},
	}
	for _, tc := range cases {
		if got := writeConditionSatisfied(tc.cond, tc.cur); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

func TestWriteConditionClauses(t *testing.T) {
	base := time.Unix(1700000000, 0)
	present := entryWithETag("abc", base)

	matchAny := func(etags ...string) *filer_pb.WriteCondition {
		return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: etags},
		}}
	}
	noneOf := func(etags ...string) *filer_pb.WriteCondition {
		return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: etags},
		}}
	}

	cases := []struct {
		name string
		cond *filer_pb.WriteCondition
		cur  *filer.Entry
		want bool
	}{
		{"set-match-hit", matchAny(`"x"`, `"abc"`, `"y"`), present, true},
		{"set-match-miss", matchAny(`"x"`, `"y"`), present, false},
		{"set-none-clean", noneOf(`"x"`, `"y"`), present, true},
		{"set-none-hit", noneOf(`"abc"`, `"y"`), present, false},
		// A weak request ETag never matches under strong comparison.
		{"weak-strong-fails", matchAny(`W/"abc"`), present, false},
		// allow_weak compares ignoring the W/ marker.
		{"weak-allowed", &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`W/"abc"`}, AllowWeak: true},
		}}, present, true},
		// Compound clauses are ANDed.
		{"compound-ok", &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"abc"`}},
			{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: base.Unix()},
		}}, present, true},
		{"compound-second-fails", &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{`"abc"`}},
			{Kind: filer_pb.WriteCondition_IF_UNMODIFIED_SINCE, UnixTime: base.Unix() - 1},
		}}, present, false},
	}
	for _, tc := range cases {
		if got := writeConditionSatisfied(tc.cond, tc.cur); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

// The generic IF_EXTENDED_* guards express object-lock without S3 knowledge in
// the filer: a legal hold (IF_EXTENDED_NOT_EQUAL) and a retention deadline
// (IF_EXTENDED_TIME_ELAPSED).
func TestWriteConditionObjectLockGuards(t *testing.T) {
	now := time.Now()
	withExt := func(ext map[string]string) *filer.Entry {
		e := &filer.Entry{FullPath: "/test/obj", Attr: filer.Attr{Mtime: now}, Extended: map[string][]byte{}}
		for k, v := range ext {
			e.Extended[k] = []byte(v)
		}
		return e
	}
	legalHold := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "lock-hold", ExtValue: "ON"},
	}}
	retention := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED, ExtKey: "retain-until"},
	}}
	// Governance bypass: the retention guard is gated to COMPLIANCE mode, so a
	// governance-mode (or unmoded) entry is deletable while compliance stays
	// protected.
	gatedRetention := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED, ExtKey: "retain-until", GateKey: "lock-mode", GateValue: "COMPLIANCE"},
	}}
	future := strconv.FormatInt(now.Add(time.Hour).Unix(), 10)
	past := strconv.FormatInt(now.Add(-time.Hour).Unix(), 10)

	cases := []struct {
		name string
		cond *filer_pb.WriteCondition
		cur  *filer.Entry
		want bool
	}{
		{"hold-on-blocks", legalHold, withExt(map[string]string{"lock-hold": "ON"}), false},
		{"hold-off-allows", legalHold, withExt(map[string]string{"lock-hold": "OFF"}), true},
		{"hold-absent-allows", legalHold, withExt(nil), true},
		{"hold-on-new-object", legalHold, nil, true}, // nothing to protect yet
		{"retain-future-blocks", retention, withExt(map[string]string{"retain-until": future}), false},
		{"retain-past-allows", retention, withExt(map[string]string{"retain-until": past}), true},
		{"retain-absent-allows", retention, withExt(nil), true},
		{"retain-malformed-blocks", retention, withExt(map[string]string{"retain-until": "soon"}), false},
		// Governance bypass (gated to COMPLIANCE): compliance still blocks, but
		// governance and unmoded entries become deletable despite future retention.
		{"bypass-compliance-blocks", gatedRetention, withExt(map[string]string{"retain-until": future, "lock-mode": "COMPLIANCE"}), false},
		{"bypass-governance-allows", gatedRetention, withExt(map[string]string{"retain-until": future, "lock-mode": "GOVERNANCE"}), true},
		{"bypass-no-mode-allows", gatedRetention, withExt(map[string]string{"retain-until": future}), true},
		// Composed WORM guard: legal hold AND retention, both clear -> allowed.
		{"worm-both-clear", &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "lock-hold", ExtValue: "ON"},
			{Kind: filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED, ExtKey: "retain-until"},
		}}, withExt(map[string]string{"lock-hold": "OFF", "retain-until": past}), true},
		// Either guard tripping blocks the whole WORM condition.
		{"worm-hold-trips", &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "lock-hold", ExtValue: "ON"},
			{Kind: filer_pb.WriteCondition_IF_EXTENDED_TIME_ELAPSED, ExtKey: "retain-until"},
		}}, withExt(map[string]string{"lock-hold": "ON", "retain-until": past}), false},
	}
	for _, tc := range cases {
		if got := writeConditionSatisfied(tc.cond, tc.cur); got != tc.want {
			t.Errorf("%s: got %v want %v", tc.name, got, tc.want)
		}
	}
}

// An unrecognized clause kind (e.g. from a newer client) fails closed, so a
// guard can't be silently bypassed by an older filer. NONE stays a no-op.
func TestWriteConditionUnknownKindFailsClosed(t *testing.T) {
	present := entryWithETag("abc", time.Now())
	unknown := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_Kind(9999)},
	}}
	if writeConditionSatisfied(unknown, present) {
		t.Error("unknown clause kind must not be satisfied (fail closed) for an existing entry")
	}
	if writeConditionSatisfied(unknown, nil) {
		t.Error("unknown clause kind must not be satisfied (fail closed) for an absent entry")
	}
	none := &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
		{Kind: filer_pb.WriteCondition_NONE},
	}}
	if !writeConditionSatisfied(none, present) {
		t.Error("a NONE clause must be satisfied (no-op)")
	}
}

// IF_ENTRY_EQUAL compares the expected entry after the same normalization
// FindEntry applied to the stored one: a raw event entry whose FileSize is
// still zero must match a stored entry grown to its chunk extent.
func TestIfEntryEqualNormalizesExpected(t *testing.T) {
	raw := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{Mtime: 42},
		Chunks: []*filer_pb.FileChunk{
			{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 1, Cookie: 2}, Size: 100},
		},
	}
	stored := filer.FromPbEntry("/d", raw)
	if stored.FileSize != 100 {
		t.Fatalf("stored FileSize = %d, want chunk extent 100", stored.FileSize)
	}
	cond := one(&filer_pb.WriteCondition_Clause{
		Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
		ExpectedEntry: raw,
	})
	if !writeConditionSatisfied(cond, stored) {
		t.Error("raw expected entry must equal its normalized stored form")
	}
	raw.Attributes.Mtime = 43
	if writeConditionSatisfied(cond, stored) {
		t.Error("changed expected entry must not equal the stored entry")
	}
}

// A store that keeps the entry as given (JSON-backed stores) returns FileSize
// zero beside chunks; an expected entry read from it must still match it.
func TestIfEntryEqualUnnormalizedStored(t *testing.T) {
	stored := &filer.Entry{
		FullPath: "/d/f",
		Attr:     filer.Attr{Mtime: time.Unix(42, 0)},
		Chunks: []*filer_pb.FileChunk{
			{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 1, Cookie: 2}, Size: 4},
		},
	}
	cond := one(&filer_pb.WriteCondition_Clause{
		Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
		ExpectedEntry: stored.ToProtoEntry(),
	})
	if !writeConditionSatisfied(cond, stored) {
		t.Error("an entry read from the store must equal the stored entry")
	}
	if stored.FileSize != 0 {
		t.Fatalf("the check changed the stored entry's FileSize to %d", stored.FileSize)
	}
}

// A stamp built from the metadata-log event carries chunks in serialized
// form (file_id moved into fid), while the stored entry came through
// FindEntry which restores file_id. The comparison must still match.
func TestIfEntryEqualSerializedExpected(t *testing.T) {
	serialized := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{Mtime: 42},
		Chunks: []*filer_pb.FileChunk{
			{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 1, Cookie: 2}, Size: 100},
		},
	}
	storedProto := proto.Clone(serialized).(*filer_pb.Entry)
	filer_pb.AfterEntryDeserialization(storedProto.Chunks)
	stored := filer.FromPbEntry("/d", storedProto)

	cond := one(&filer_pb.WriteCondition_Clause{
		Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
		ExpectedEntry: serialized,
	})
	if !writeConditionSatisfied(cond, stored) {
		t.Error("serialized expected entry must equal the deserialized stored entry")
	}
}

// While filers of two versions serve one store, an entry read through one from
// before commit stamps comes without its stamp. Reading it again there never
// brings the stamp, so the condition must hold without it.
func TestIfEntryEqualWithoutCommitStamp(t *testing.T) {
	entry := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{Mtime: 42},
		Chunks: []*filer_pb.FileChunk{
			{Fid: &filer_pb.FileId{VolumeId: 3, FileKey: 1, Cookie: 2}, Size: 100},
		},
		CommitTsNs: 7,
	}
	stored := filer.FromPbEntry("/d", entry)
	for _, tc := range []struct {
		name   string
		change func(expected *filer_pb.Entry)
		want   bool
	}{
		{"its own stamp", func(expected *filer_pb.Entry) {}, true},
		{"no stamp", func(expected *filer_pb.Entry) { expected.CommitTsNs = 0 }, true},
		{"another stamp", func(expected *filer_pb.Entry) { expected.CommitTsNs = 8 }, false},
		{"no stamp, another mtime", func(expected *filer_pb.Entry) {
			expected.CommitTsNs, expected.Attributes.Mtime = 0, 43
		}, false},
		{"no stamp, another chunk", func(expected *filer_pb.Entry) {
			expected.CommitTsNs, expected.Chunks[0].Fid.FileKey = 0, 9
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			expected := proto.Clone(entry).(*filer_pb.Entry)
			tc.change(expected)
			cond := one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: expected})
			if got := writeConditionSatisfied(cond, stored); got != tc.want {
				t.Errorf("satisfied = %v, want %v", got, tc.want)
			}
			if stored.CommitTsNs != 7 {
				t.Fatalf("the check changed the stored entry's stamp to %d", stored.CommitTsNs)
			}
		})
	}
}

// storedEntryETag prefers the stored Seaweed ETag attribute and falls back to
// the Md5-derived ETag, matching the S3 gateway.
func TestStoredEntryETag(t *testing.T) {
	withExt := entryWithETag("explicit", time.Unix(0, 0))
	if got := storedEntryETag(withExt); got != "explicit" {
		t.Errorf("extended etag: got %q", got)
	}
	md5Only := &filer.Entry{Attr: filer.Attr{Md5: []byte{0xab, 0xcd}}}
	if got := storedEntryETag(md5Only); got != "abcd" {
		t.Errorf("md5 fallback: got %q", got)
	}
	remoteOnly := &filer.Entry{
		Attr:   filer.Attr{FileSize: 10},
		Remote: &filer_pb.RemoteEntry{RemoteETag: `"remote-etag"`, RemoteSize: 10},
	}
	if got := storedEntryETag(remoteOnly); got != "remote-etag" {
		t.Errorf("remote etag: got %q", got)
	}
	remoteCut := &filer.Entry{
		Attr:   filer.Attr{FileSize: 10},
		Remote: &filer_pb.RemoteEntry{RemoteETag: `"remote-etag"`, RemoteSize: 10},
	}
	remoteCut.Extended = map[string][]byte{filer_pb.ExtRemoteCutKey: []byte(`"remote-etag":0:10`)}
	if !filer_pb.IsRemoteCut(remoteCut.Extended, remoteCut.Remote) {
		t.Fatal("test entry does not carry the cut mark")
	}
	if got := storedEntryETag(remoteCut); got == "remote-etag" {
		t.Errorf("cut and grown back: got the remote etag %q", got)
	}
	remoteStale := &filer.Entry{
		Attr:   filer.Attr{FileSize: 10, Md5: []byte{0xab}},
		Remote: &filer_pb.RemoteEntry{RemoteETag: `"remote-etag"`, RemoteSize: 99},
	}
	if got := storedEntryETag(remoteStale); got != "ab" {
		t.Errorf("stale remote size falls to md5: got %q", got)
	}
	if got := storedEntryETag(&filer.Entry{}); got != util.Md5String(nil) {
		t.Errorf("empty entry: got %q", got)
	}
	inline := &filer.Entry{Attr: filer.Attr{FileSize: 5}, Content: []byte("hello")}
	if got := storedEntryETag(inline); got != util.Md5String([]byte("hello")) {
		t.Errorf("inline content: got %q", got)
	}
	if got := storedEntryETag(&filer.Entry{Attr: filer.Attr{FileSize: 4096}}); got != "" {
		t.Errorf("hole only: got %q", got)
	}
}

// A mount writes an empty file with no MD5 and no chunks; If-Match with the
// ETag the gateway answers for it (the MD5 of nothing) must hold.
func TestETagMatchOnEntryWithoutChunks(t *testing.T) {
	empty := &filer.Entry{FullPath: "/buckets/b/empty"}
	emptyETag := `"` + util.Md5String(nil) + `"`
	match := one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{emptyETag}})
	if !writeConditionSatisfied(match, empty) {
		t.Error("If-Match with the MD5 of nothing must hold for an empty file")
	}
	noneMatch := one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_NOT_MATCH, Etags: []string{emptyETag}})
	if writeConditionSatisfied(noneMatch, empty) {
		t.Error("If-None-Match with the MD5 of nothing must fail for an empty file")
	}
}

// The CreateEntry handler enforces the precondition atomically: a matching
// If-Match overwrites, a non-matching one returns PRECONDITION_FAILED.
func TestCreateEntryConditionEnforced(t *testing.T) {
	store := newRenameTestStore()
	store.entries["/test/obj"] = &filer.Entry{
		FullPath: "/test/obj",
		Attr:     filer.Attr{Inode: 1, Mtime: time.Unix(1700000000, 0)},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
	}
	f := newRenameTestFiler(t, store)
	f.DirBucketsPath = "/buckets"
	fs := &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}

	req := func(etag string) *filer_pb.CreateEntryRequest {
		return &filer_pb.CreateEntryRequest{
			Directory:                "/test",
			SkipCheckParentDirectory: true,
			Entry: &filer_pb.Entry{
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1700000001, FileMode: 0644, Inode: 2},
			},
			Condition: one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{etag}}),
		}
	}

	resp, err := fs.CreateEntry(context.Background(), req(`"zzz"`))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.ErrorCode != filer_pb.FilerError_PRECONDITION_FAILED {
		t.Fatalf("mismatched etag: want PRECONDITION_FAILED, got %v (%q)", resp.ErrorCode, resp.Error)
	}

	resp, err = fs.CreateEntry(context.Background(), req(`"abc"`))
	if err != nil {
		t.Fatalf("unexpected err: %v", err)
	}
	if resp.Error != "" {
		t.Fatalf("matching etag should overwrite, got error %q", resp.Error)
	}
}

// One create reads the path once, whether the caller brought the entry it
// fetched or CreateEntry looked it up itself: existing saves the create's
// lookup, and the write no longer reads the path a second time for the
// hard link the name leaves behind. Either read coming back makes its
// run count two.
func TestCreateEntryReadsThePathOnce(t *testing.T) {
	existing := &filer.Entry{
		FullPath: "/test/obj",
		Attr:     filer.Attr{Inode: 1, Mtime: time.Unix(1700000000, 0), Crtime: time.Unix(1700000000, 0)},
		Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
	}
	newEntry := func() *filer.Entry {
		return &filer.Entry{
			FullPath: "/test/obj",
			Attr:     filer.Attr{Inode: 1, Mtime: time.Unix(1700000001, 0)},
		}
	}

	store := newRenameTestStore()
	store.entries["/test/obj"] = existing.ShallowClone()
	f := newRenameTestFiler(t, store)
	if err := f.CreateEntry(context.Background(), newEntry(), existing, false, false, nil, true, f.MaxFilenameLength); err != nil {
		t.Fatalf("create with existing: %v", err)
	}
	withExisting := store.findEntryCallCount("/test/obj")

	store2 := newRenameTestStore()
	store2.entries["/test/obj"] = existing.ShallowClone()
	f2 := newRenameTestFiler(t, store2)
	if err := f2.CreateEntry(context.Background(), newEntry(), nil, false, false, nil, true, f2.MaxFilenameLength); err != nil {
		t.Fatalf("create with nil: %v", err)
	}
	withNil := store2.findEntryCallCount("/test/obj")

	if withExisting != 1 || withNil != 1 {
		t.Fatalf("one create should read the path once: existing=%d nil=%d", withExisting, withNil)
	}

	// And the create has to use what it was given, not just count one read: a
	// create that ignored it would look the path up and keep the stored crtime.
	store3 := newRenameTestStore()
	stored := existing.ShallowClone()
	stored.Attr.Crtime = time.Unix(1600000000, 0)
	store3.entries["/test/obj"] = stored
	f3 := newRenameTestFiler(t, store3)
	if err := f3.CreateEntry(context.Background(), newEntry(), existing, false, false, nil, true, f3.MaxFilenameLength); err != nil {
		t.Fatalf("create over an entry with another crtime: %v", err)
	}
	got, err := store3.FindEntry(context.Background(), "/test/obj")
	if err != nil {
		t.Fatalf("read back: %v", err)
	}
	if !got.Attr.Crtime.Equal(existing.Attr.Crtime) {
		t.Fatalf("the create did not use the entry it was given: crtime %v, want %v", got.Attr.Crtime, existing.Attr.Crtime)
	}
}

// A new file is looked up once before it is stored: under its condition, or to see what
// it replaces, or in the store transaction that creates it. A folder is looked up once
// more when its lock is held.
func TestNewFileIsLookedUpOnce(t *testing.T) {
	ifAbsent := one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS})
	unlessHeld := one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "hold", ExtValue: "on"})
	for _, tc := range []struct {
		name         string
		folder, excl bool
		condition    *filer_pb.WriteCondition
		object       bool // by an ObjectTransaction, as of the S3 gateway
		want         int  // lookups with a store that takes every commit
		transacted   bool // with one that refuses conflicts, the create is a transaction
		wantRefusing int  // the lookups before it, or without one
	}{
		{name: "no condition", want: 1, wantRefusing: 1},
		{name: "if it is not there", condition: ifAbsent, want: 1, transacted: true},
		{name: "exclusive", excl: true, want: 1, transacted: true},
		{name: "another condition", condition: unlessHeld, want: 1, transacted: true, wantRefusing: 1},
		{name: "folder", folder: true, want: 2, wantRefusing: 2},
		{name: "object", object: true, condition: unlessHeld, want: 1, wantRefusing: 1},
	} {
		for _, refusing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, store refuses conflicts: %v", tc.name, refusing), func(t *testing.T) {
				swapNotificationQueue(t, &captureQueue{})
				store := newVersionedTxnStore()
				outside, inside := 0, 0
				store.refuseFind = func(ctx context.Context, p util.FullPath) error {
					if p == "/ckpt/new" && txnWrites(ctx) != nil {
						inside++
					} else if p == "/ckpt/new" {
						outside++
					}
					return nil
				}
				var shared filer.FilerStore = store
				if !refusing {
					shared = struct{ filer.FilerStore }{store} // does not say what it refuses
				}
				fs := &FilerServer{filer: newRenameTestFiler(t, shared), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
				entry := &filer_pb.Entry{Name: "new", IsDirectory: tc.folder, Attributes: &filer_pb.FuseAttributes{Mtime: 1700000001, FileMode: 0644}}
				if tc.folder {
					entry.Attributes.FileMode = uint32(os.ModeDir) | 0755
				}

				if tc.object {
					resp, err := fs.ObjectTransaction(context.Background(), &filer_pb.ObjectTransactionRequest{LockKey: "/ckpt/new", Mutations: []*filer_pb.ObjectMutation{{
						Type: filer_pb.ObjectMutation_PUT, Directory: "/ckpt", Entry: entry, Condition: tc.condition,
					}}})
					if err != nil || resp.Error != "" {
						t.Fatalf("put: %v %v", err, resp)
					}
				} else if resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: "/ckpt", Entry: entry, OExcl: tc.excl, Condition: tc.condition}); err != nil || resp.Error != "" {
					t.Fatalf("create: %v %v", err, resp)
				}

				want := tc.want
				if refusing {
					want = tc.wantRefusing
				}
				if outside != want || (inside > 0) != (refusing && tc.transacted) {
					t.Errorf("%d lookups, and %d in a transaction; want %d, in a transaction: %v", outside, inside, want, refusing && tc.transacted)
				}
				if got, err := store.renameTestStore.FindEntry(context.Background(), "/ckpt/new"); err != nil || got.IsDirectory() != tc.folder {
					t.Errorf("stored is %v (%v)", got, err)
				}
			})
		}
	}
}

// A create that an entry at its path has refused is told so in the same way on every
// store, whether it is looked up before its transaction or not.
func TestCreateOverAnEntryIsRefusedInTheSameWay(t *testing.T) {
	ifAbsent := one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS})
	for _, tc := range []struct {
		name      string
		excl      bool
		condition *filer_pb.WriteCondition
		writeOnce bool // what is there
		want      filer_pb.FilerError
	}{
		{name: "if it is not there", condition: ifAbsent, want: filer_pb.FilerError_PRECONDITION_FAILED},
		{name: "exclusive", excl: true, want: filer_pb.FilerError_ENTRY_ALREADY_EXISTS},
		{name: "exclusive, if it is not there", excl: true, condition: ifAbsent, want: filer_pb.FilerError_PRECONDITION_FAILED},
		{name: "if it is not there, over a write-once file", condition: ifAbsent, writeOnce: true, want: filer_pb.FilerError_PRECONDITION_FAILED},
		{name: "exclusive, over a write-once file", excl: true, writeOnce: true, want: filer_pb.FilerError_READ_ONLY},
	} {
		for _, refusing := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s, store refuses conflicts: %v", tc.name, refusing), func(t *testing.T) {
				swapNotificationQueue(t, &captureQueue{})
				store := newVersionedTxnStore()
				there := fileEntryWithChunk("/ckpt/f", 101, storedChunk)
				if tc.writeOnce {
					there.Mode, there.WORMEnforcedAtTsNs = 0444, time.Now().UnixNano()
				}
				store.entries["/ckpt/f"] = there
				var shared filer.FilerStore = store
				if !refusing {
					shared = struct{ filer.FilerStore }{store}
				}
				fs := &FilerServer{filer: newRenameTestFiler(t, shared), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
				if err := fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/ckpt/", Worm: proto.Bool(tc.writeOnce)}); err != nil {
					t.Fatal(err)
				}

				resp, err := fs.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
					Directory: "/ckpt", OExcl: tc.excl, Condition: tc.condition,
					Entry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 1700000001, FileMode: 0644}},
				})

				if err != nil || resp.ErrorCode != tc.want {
					t.Errorf("create: %v %v %q, want %v", err, resp.GetErrorCode(), resp.GetError(), tc.want)
				}
				checkChunk(t, store.txnRenameStore, "/ckpt/f", storedChunk)
				checkDeletions(t, fs.filer)
			})
		}
	}
}

// The UpdateEntry handler enforces the precondition under the per-path lock: a
// matching If-Match applies the update, a non-matching one fails with
// FailedPrecondition and leaves the stored entry untouched.
func TestUpdateEntryConditionEnforced(t *testing.T) {
	newServer := func() (*FilerServer, *renameTestStore) {
		store := newRenameTestStore()
		store.entries["/test/obj"] = &filer.Entry{
			FullPath: "/test/obj",
			Attr:     filer.Attr{Inode: 1, Mtime: time.Unix(1700000000, 0), Mode: 0644},
			Extended: map[string][]byte{s3_constants.ExtETagKey: []byte("abc")},
		}
		f := newRenameTestFiler(t, store)
		return &FilerServer{filer: f, option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}, store
	}

	req := func(etag string) *filer_pb.UpdateEntryRequest {
		return &filer_pb.UpdateEntryRequest{
			Directory: "/test",
			Entry: &filer_pb.Entry{
				Name:       "obj",
				Attributes: &filer_pb.FuseAttributes{Mtime: 1700000005, FileMode: 0644, Inode: 1},
			},
			Condition: one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ETAG_MATCH, Etags: []string{etag}}),
		}
	}

	fs, store := newServer()
	if _, err := fs.UpdateEntry(context.Background(), req(`"zzz"`)); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("mismatched etag: want FailedPrecondition, got %v", err)
	}
	if got := store.entries["/test/obj"].Attr.Mtime.Unix(); got != 1700000000 {
		t.Fatalf("rejected update must not be applied, mtime %d", got)
	}

	fs, store = newServer()
	if _, err := fs.UpdateEntry(context.Background(), req(`"abc"`)); err != nil {
		t.Fatalf("matching etag should update: %v", err)
	}
	if got := store.entries["/test/obj"].Attr.Mtime.Unix(); got != 1700000005 {
		t.Fatalf("update not applied, mtime %d", got)
	}
}

func TestDeleteCutoff(t *testing.T) {
	base := time.Unix(1700000000, 500_000_000)

	// nanoseconds take precedence when set
	if got := deleteCutoff(1, base.UnixNano()); !got.Equal(base) {
		t.Fatalf("ns guard should win, got %v", got)
	}
	// no guard stays disabled
	if got := deleteCutoff(0, 0); !got.IsZero() {
		t.Fatalf("no guard must stay zero, got %v", got)
	}
	// a whole-second guard covers its full second: entry.Mtime.Unix() > sec
	// is entry.Mtime after the last nanosecond of that second
	cutoff := deleteCutoff(base.Unix(), 0)
	if want := time.Unix(0, (base.Unix()+1)*1_000_000_000-1); !cutoff.Equal(want) {
		t.Fatalf("seconds guard = %v, want %v", cutoff, want)
	}
	if base.After(cutoff) {
		t.Fatal("entry inside the guard second must not be treated as newer")
	}
	// a seconds guard beyond the nanosecond range keeps its date: an entry
	// in the guarded second is deleted and only a newer one is skipped
	farSec := time.Date(3000, 1, 1, 0, 0, 0, 0, time.UTC).Unix()
	farCutoff := deleteCutoff(farSec, 0)
	if want := time.Unix(farSec, 999_999_999); !farCutoff.Equal(want) {
		t.Fatalf("huge seconds guard = %v, want %v", farCutoff, want)
	}
	if time.Unix(farSec, 0).After(farCutoff) {
		t.Fatal("entry in the guarded far-future second must not be treated as newer")
	}
	if !time.Unix(farSec+1, 0).After(farCutoff) {
		t.Fatal("entry past the guarded far-future second must be treated as newer")
	}
}

func TestDeleteEntryKeepsAnEntryModifiedAfterTheCutoff(t *testing.T) {
	listed := time.Unix(1700000000, 500)
	for _, tc := range []struct {
		name  string
		req   *filer_pb.DeleteEntryRequest
		mtime time.Time
		kept  bool
	}{
		{"ns cutoff, unchanged", &filer_pb.DeleteEntryRequest{IfNotModifiedAfterNs: listed.UnixNano()}, listed, false},
		{"ns cutoff, modified since", &filer_pb.DeleteEntryRequest{IfNotModifiedAfterNs: listed.UnixNano()}, listed.Add(time.Nanosecond), true},
		{"seconds cutoff, same second", &filer_pb.DeleteEntryRequest{IfNotModifiedAfter: listed.Unix()}, listed.Add(time.Millisecond), false},
		{"seconds cutoff, modified since", &filer_pb.DeleteEntryRequest{IfNotModifiedAfter: listed.Unix()}, listed.Add(time.Second), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			store := newRenameTestStore()
			store.entries["/test/obj"] = &filer.Entry{
				FullPath: "/test/obj",
				Attr:     filer.Attr{Inode: 1, Mtime: tc.mtime, Mode: 0644},
			}
			fs := &FilerServer{filer: newRenameTestFiler(t, store), option: &FilerOption{}, entryLockTable: util.NewLockTable[util.FullPath]()}
			tc.req.Directory, tc.req.Name = "/test", "obj"
			resp, err := fs.DeleteEntry(context.Background(), tc.req)
			if err != nil || resp.Error != "" {
				t.Fatalf("DeleteEntry: %v %q", err, resp.GetError())
			}
			if _, kept := store.entries["/test/obj"]; kept != tc.kept {
				t.Fatalf("kept = %v, want %v", kept, tc.kept)
			}
		})
	}
}

// An entry without a ctime matches a snapshot of it from any filer: one that
// sent the stored year-1 value, 0, or the mtime in its place.
func TestEntryEqualWithoutCtime(t *testing.T) {
	attr := func(ctime int64, ctimeNs int32) *filer_pb.FuseAttributes {
		return &filer_pb.FuseAttributes{Mtime: 1_700_000_000, MtimeNs: 5, Ctime: ctime, CtimeNs: ctimeNs, FileMode: 0o644}
	}
	current := filer.FromPbEntry("/d", &filer_pb.Entry{Name: "f", Attributes: attr(time.Time{}.Unix(), 0)})
	for _, sent := range []*filer_pb.FuseAttributes{attr(time.Time{}.Unix(), 0), attr(0, 0), attr(1_700_000_000, 5)} {
		clause := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: &filer_pb.Entry{Name: "f", Attributes: sent}}
		if !clauseSatisfied(clause, current) {
			t.Errorf("a snapshot with the ctime %d does not match the entry without one", sent.Ctime)
		}
	}
	clause := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: &filer_pb.Entry{Name: "f", Attributes: attr(1_700_000_001, 0)}}
	if clauseSatisfied(clause, current) {
		t.Error("a snapshot with a later ctime matches the entry without one")
	}
}

// A client tells a file that was replaced from an attribute that is not as
// expected by which condition failed.
func TestPatchExtendedOfTheSameInode(t *testing.T) {
	ctx := context.Background()
	path := util.FullPath("/d/f")
	fs, _ := newTxnTestServer(t, map[string]*filer.Entry{
		string(path): {FullPath: path, Attr: filer.Attr{Mode: 0o644, Inode: 7}, Extended: map[string][]byte{"has": []byte("old")}},
	})
	for _, tc := range []struct {
		name   string
		inode  uint64
		kind   filer_pb.WriteCondition_Kind
		key    string
		code   filer_pb.FilerError
		failed *int32
	}{
		{"another file", 8, filer_pb.WriteCondition_IF_EXTENDED_EXISTS, "has", filer_pb.FilerError_PRECONDITION_FAILED, nil},
		{"create a present one", 7, filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS, "has", filer_pb.FilerError_PRECONDITION_FAILED, proto.Int32(0)},
		{"replace an absent one", 7, filer_pb.WriteCondition_IF_EXTENDED_EXISTS, "new", filer_pb.FilerError_PRECONDITION_FAILED, proto.Int32(0)},
		{"create", 7, filer_pb.WriteCondition_IF_EXTENDED_NOT_EXISTS, "new", filer_pb.FilerError_OK, nil},
		{"replace", 7, filer_pb.WriteCondition_IF_EXTENDED_EXISTS, "has", filer_pb.FilerError_OK, nil},
	} {
		resp, err := fs.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:   string(path),
			Condition: one(&filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_INODE, Inode: tc.inode}),
			Mutations: []*filer_pb.ObjectMutation{{
				Type: filer_pb.ObjectMutation_PATCH_EXTENDED, Directory: "/d", Name: "f",
				SetExtended: map[string][]byte{tc.key: []byte(tc.name)},
				Condition:   one(&filer_pb.WriteCondition_Clause{Kind: tc.kind, ExtKey: tc.key}),
			}},
		})
		require.NoError(t, err, tc.name)
		require.Equal(t, tc.code, resp.ErrorCode, "%s: %s", tc.name, resp.Error)
		require.Equal(t, tc.failed, resp.FailedMutation, tc.name)
		entry, err := fs.filer.FindEntry(ctx, path)
		require.NoError(t, err)
		require.Equal(t, tc.code == filer_pb.FilerError_OK, string(entry.Extended[tc.key]) == tc.name, tc.name)
	}
}
