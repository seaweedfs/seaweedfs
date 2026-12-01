package authority

import (
	"bytes"
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"sort"
	"strings"
	"testing"
	"time"
)

// The v1.0.0 files of the master's authority store: the durable authority
// lines and the forced-move lost ranges. testdata/golden-v1.0.0 was written
// by goldenAuthority on the v1.0.0 tag checkout (see the README there) and is
// never regenerated on main. A master upgraded first reads these files.

const goldenAuthorityDir = "testdata/golden-v1.0.0"

const goldenFixMessage = "the authority store's file format changed from v1.0.0. Fix it by restoring the store, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

var goldenRecords = []DurableRecord{
	{VolumeID: "v1", ReplicaID: "r1", Epoch: 3, EndpointVersion: 2, DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002", WriteSeq: 7, Incarnation: "inc-1"},
	{VolumeID: "v2", ReplicaID: "r1", Epoch: 1, EndpointVersion: 1, DataAddr: "10.0.0.2:7001", CtrlAddr: "10.0.0.2:7002", WriteSeq: 1},
}

var goldenRanges = []WorkspaceLostRange{
	{RequestID: "move-1", NewEpoch: 3, OldReplicaID: "r1", OldEpoch: 2, LostAfterLSN: 40, LostUntilNS: 1795800000000000000},
}

// goldenAuthority writes the store's files under dir through its own API.
func goldenAuthority(t *testing.T, dir string) {
	t.Helper()
	s, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	for _, r := range goldenRecords {
		if err := s.Put(r); err != nil {
			t.Fatalf("put %s: %v", r.VolumeID, err)
		}
	}
	if err := s.PutWorkspaceLostRanges("v1", goldenRanges); err != nil {
		t.Fatal(err)
	}
	if err := s.Close(); err != nil {
		t.Fatal(err)
	}
	goldenWorkspace(t, filepath.Join(dir, "workspace"))
}

// goldenWorkspaceT0 is the fixed clock the workspace lines are written at.
var goldenWorkspaceT0 = time.Unix(1795800000, 0)

const goldenWorkspaceSkew = 250 * time.Millisecond

// goldenWorkspacePublisher is a publisher over store at the fixed clock now,
// with the golden lease length and the stored clock-skew margin.
func goldenWorkspacePublisher(store AuthorityStore, now *time.Time) *Publisher {
	return NewPublisher(nil, WithStore(store), WithWorkspaceLeaseConfig(grantTTL, func() time.Time { return *now }), WithWorkspaceMaxClockSkew(goldenWorkspaceSkew))
}

func goldenAck(volume string) (WorkspaceRevokeAck, WorkspaceHead) {
	return WorkspaceRevokeAck{ReplicaID: "r", Epoch: 1, HeadGen: predecessorHead.Gen, Holder: predecessorHead.Holder, RemoteLSN: predecessorHead.RemoteLSN},
		WorkspaceHead{Detached: true, Epoch: 1, Holder: predecessorHead.Holder, RemoteLSN: predecessorHead.RemoteLSN}
}

func goldenCleanMove(volume string) WorkspaceMoveRequest {
	return WorkspaceMoveRequest{RequestID: "clean-" + volume, VolumeID: volume, ExpectedReplicaID: "r", TargetReplicaID: "r", ExpectedHost: "old-node", TargetHost: "new-node", ExpectedEpoch: 1, TargetDataAddr: "nd", TargetCtrlAddr: "nc", Kind: "clean"}
}

func goldenForcedMove(volume string) WorkspaceMoveRequest {
	return WorkspaceMoveRequest{RequestID: "forced-" + volume, VolumeID: volume, ExpectedReplicaID: "r", TargetReplicaID: "r", ExpectedHost: "new-node", TargetHost: "third-node", ExpectedEpoch: 2, TargetDataAddr: "td", TargetCtrlAddr: "tc", Kind: "forced", Force: true}
}

// goldenWorkspace writes three workspace lines through the publisher, as a
// v1.0.0 master does: wl with a live lease; wa revoked with its ACK and not
// moved; wm moved clean and then forced (two move records).
func goldenWorkspace(t *testing.T, dir string) {
	t.Helper()
	ctx := context.Background()
	store, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := goldenWorkspaceT0
	p := goldenWorkspacePublisher(store, &now)
	for _, v := range []string{"wl", "wa", "wm"} {
		if err := p.apply(AssignmentAsk{VolumeID: v, ReplicaID: "r", DataAddr: "d", CtrlAddr: "c", Intent: IntentBind}); err != nil {
			t.Fatalf("bind %s: %v", v, err)
		}
		if _, err := p.RenewWorkspaceLease(ctx, v, "r", 1); err != nil {
			t.Fatalf("renew %s: %v", v, err)
		}
	}
	for _, v := range []string{"wa", "wm"} {
		if err := p.BeginWorkspaceRevocation(ctx, v, "r", 1); err != nil {
			t.Fatalf("revoke %s: %v", v, err)
		}
		ack, head := goldenAck(v)
		if err := p.AckWorkspaceRevocation(ctx, v, ack, head); err != nil {
			t.Fatalf("ack %s: %v", v, err)
		}
	}
	now = now.Add(100 * time.Millisecond)
	if r, err := p.MoveWorkspace(ctx, goldenCleanMove("wm"), predecessorHead); err != nil || !r.Issued {
		t.Fatalf("clean move of wm: %+v %v", r, err)
	}
	// The master restarts half a lease after the issue, so the forced move's
	// barrier is the same instant on v1.0.0 (the persisted issue+1.5*TTL) and
	// today (the restart floor, restart+TTL): wm's lost range is the same file.
	now = now.Add(grantTTL / 2)
	p = goldenWorkspacePublisher(store, &now)
	now = now.Add(grantTTL + goldenWorkspaceSkew)
	if r, err := p.MoveWorkspace(ctx, goldenForcedMove("wm"), predecessorHead); err != nil || !r.Issued {
		t.Fatalf("forced move of wm: %+v %v", r, err)
	}
}

// TestWriteGoldenV100Authority writes the fixtures when SW_GOLDEN_WRITE names
// a directory. It is run once, on the v1.0.0 tag checkout; on main it is a
// no-op.
func TestWriteGoldenV100Authority(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixtures")
	}
	goldenAuthority(t, dir)
}

func goldenAuthorityFiles(t *testing.T, root string) map[string][]byte {
	t.Helper()
	out := map[string][]byte{}
	err := filepath.WalkDir(root, func(p string, d os.DirEntry, err error) error {
		if err != nil || d.IsDir() || strings.HasPrefix(d.Name(), ".") || d.Name() == "README.md" {
			return err
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(root, p)
		out[filepath.ToSlash(rel)] = bytes.ReplaceAll(b, []byte("\r\n"), []byte("\n"))
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// goldenAuthorityAtV100 is each fixture file's git blob hash as written on
// the v1.0.0 tag checkout.
var goldenAuthorityAtV100 = map[string]string{
	"workspace/wa.v3auth.json":    "954efb2d8afda475ac856c4dc907d7b58cb719eb",
	"workspace/wl.v3auth.json":    "79dc6696143165fef5b749b9ba81757ba50056b1",
	"workspace/wm.lostrange.json": "a4f9f6a612eba987297def1f40eea5b92214575d",
	"workspace/wm.v3auth.json":    "c9adcceb41095cf4e5d06f12a442ec4f5fbbc725",
	"v1.lostrange.json":           "cb4200c2742a7c784d4eb2d1beed61a212053608",
	"v1.v3auth.json":              "88642d0ed99d19635e1ff3d2bd2082ecc319643e",
	"v2.v3auth.json":              "fb7a6a3cd8d2c81c955fc130566f6ae93c677c91",
}

func TestAuthorityGoldenFilesAreTheV100Files(t *testing.T) {
	files := goldenAuthorityFiles(t, goldenAuthorityDir)
	for name, b := range files {
		want, ok := goldenAuthorityAtV100[name]
		h := sha1.New()
		fmt.Fprintf(h, "blob %d\x00", len(b))
		h.Write(b)
		switch got := hex.EncodeToString(h.Sum(nil)); {
		case !ok:
			t.Errorf("%s: not a v1.0.0 fixture", name)
		case got != want:
			t.Errorf("%s: blob %s, written on v1.0.0 as %s: %s", name, got, want, goldenFixMessage)
		}
	}
	for name := range goldenAuthorityAtV100 {
		if _, ok := files[name]; !ok {
			t.Errorf("%s: a v1.0.0 fixture is missing", name)
		}
	}
}

// Today's store writes the v1.0.0 files for the same records.
func TestAuthorityStoreWritesTheV100Files(t *testing.T) {
	dir := t.TempDir()
	goldenAuthority(t, dir)
	got, want := goldenAuthorityFiles(t, dir), goldenAuthorityFiles(t, goldenAuthorityDir)
	// The one change since v1.0.0, by the format path: an authority record's
	// envelope version is 2 (a v1.0.x master refuses it; the body and its
	// checksum are unchanged, and today's master still reads version 1).
	for n, b := range want {
		if strings.HasSuffix(n, ".v3auth.json") {
			if !bytes.HasPrefix(b, []byte(`{"v":1,`)) {
				t.Fatalf("%s: the v1.0.0 fixture does not start with envelope version 1", n)
			}
			want[n] = append([]byte(`{"v":2,`), b[len(`{"v":1,`):]...)
		}
	}
	var names []string
	for n := range want {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if !bytes.Equal(got[n], want[n]) {
			t.Errorf("%s: %s\n got  %s\n want %s", n, goldenFixMessage, got[n], want[n])
		}
	}
	for n := range got {
		if _, ok := want[n]; !ok {
			t.Errorf("%s: written today, not in v1.0.0: %s", n, goldenFixMessage)
		}
	}
}

// Today's store loads the v1.0.0 files as the same records and lost ranges:
// the upgrade path of a master upgraded first.
func TestAuthorityStoreReadsTheV100Files(t *testing.T) {
	dir := t.TempDir()
	for name, b := range goldenAuthorityFiles(t, goldenAuthorityDir) {
		p := filepath.Join(dir, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	s, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	recs, skips, err := s.LoadWithSkips()
	if err != nil || len(skips) != 0 {
		t.Fatalf("load the v1.0.0 authority records: %v, skipped %v: %s", err, skips, goldenFixMessage)
	}
	sort.Slice(recs, func(i, j int) bool { return recs[i].VolumeID < recs[j].VolumeID })
	if !reflect.DeepEqual(recs, goldenRecords) {
		t.Fatalf("records: got %+v, want %+v: %s", recs, goldenRecords, goldenFixMessage)
	}
	ranges, skipped, err := s.LoadWorkspaceLostRanges()
	if err != nil || len(skipped) != 0 {
		t.Fatalf("load the v1.0.0 lost ranges: %v, skipped %v: %s", err, skipped, goldenFixMessage)
	}
	if !reflect.DeepEqual(ranges["v1"], goldenRanges) {
		t.Fatalf("lost ranges of v1: got %+v, want %+v: %s", ranges["v1"], goldenRanges, goldenFixMessage)
	}
}

// Over the v1.0.0 workspace lines, today's publisher makes the same
// decisions a v1.0.0 master would: the recorded holder's renewal of the live
// lease is granted; the clean move of the revoked line is issued on its
// recorded ACK; the moved line keeps both move records, with their stored
// names, and both request ids are issued.
func TestAuthorityDecisionsOverTheV100WorkspaceLines(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	for name, b := range goldenAuthorityFiles(t, filepath.Join(goldenAuthorityDir, "workspace")) {
		if err := os.WriteFile(filepath.Join(dir, name), b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	store, err := NewFileAuthorityStore(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer store.Close()
	now := goldenWorkspaceT0
	p := goldenWorkspacePublisher(store, &now)

	if l, err := p.RenewWorkspaceLease(ctx, "wl", "r", 1); err != nil || l.ReplicaID != "r" || l.Epoch != 1 || l.MaxClockSkewNS != int64(goldenWorkspaceSkew) {
		t.Fatalf("renewal of wl by its recorded holder: %+v %v: %s", l, err, goldenFixMessage)
	}
	st := p.WorkspaceState("wa")
	if st == nil || st.Ack == nil || st.Ack.Holder != predecessorHead.Holder || st.Lease == nil || !st.Lease.Revoking || len(st.Moves) != 0 {
		t.Fatalf("wa: state %+v; want revoking, its ACK recorded, no move: %s", st, goldenFixMessage)
	}
	now = now.Add(100 * time.Millisecond)
	if r, err := p.MoveWorkspace(ctx, goldenCleanMove("wa"), predecessorHead); err != nil || !r.Issued || r.NewEpoch != 2 {
		t.Fatalf("clean move of wa on its recorded ACK: %+v %v: %s", r, err, goldenFixMessage)
	}
	st = p.WorkspaceState("wm")
	if st == nil || len(st.Moves) != 2 {
		t.Fatalf("wm: state %+v; want two move records: %s", st, goldenFixMessage)
	}
	kinds := map[string]WorkspaceMoveRecord{}
	for _, m := range st.Moves {
		kinds[m.Kind] = m
	}
	if c := kinds["clean"]; c.OldHost != "old-node" || c.NewHost != "new-node" || c.OldReplicaID != "r" || c.NewReplicaID != "r" || c.NewEpoch != 2 || !c.Issued {
		t.Fatalf("wm clean move record: %+v: %s", c, goldenFixMessage)
	}
	if f := kinds["forced"]; f.OldHost != "new-node" || f.NewHost != "third-node" || f.OldEpoch != 2 || f.NewEpoch != 3 || !f.Issued {
		t.Fatalf("wm forced move record: %+v: %s", f, goldenFixMessage)
	}
	for _, req := range []WorkspaceMoveRequest{goldenCleanMove("wm"), goldenForcedMove("wm")} {
		if !p.IssuedWorkspaceMove(req) {
			t.Fatalf("wm: %s is not issued over the v1.0.0 records: %s", req.RequestID, goldenFixMessage)
		}
	}
	raw, err := os.ReadFile(filepath.Join(dir, "wm.v3auth.json"))
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(raw, []byte(`"OldHolder"`)) || !bytes.Contains(raw, []byte(`"NewHolder"`)) {
		t.Fatalf("wm.v3auth.json does not store the move holders as OldHolder/NewHolder: %s", goldenFixMessage)
	}
}
