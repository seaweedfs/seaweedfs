package lifecycle

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"sort"
	"strings"
	"testing"
	"time"
)

// The v1.0.0 files of the master's lifecycle stores: volume records,
// placement intents, node inventory, deletion reservations and workspace
// bindings. testdata/golden-v1.0.0 was written by goldenStores on the v1.0.0
// tag checkout (see the README there) and is never regenerated on main. A
// master upgraded first reads these files.

const goldenStoresDir = "testdata/golden-v1.0.0"

const goldenFixMessage = "a lifecycle store's file format changed from v1.0.0. Fix it by restoring the store, or by the format path (a version bump, and a refusal of the old format first); never by rewriting the fixture"

var goldenSeen = time.Date(2026, 11, 28, 8, 0, 0, 0, time.UTC)

// goldenStores writes every store's files under dir through the stores' own
// API, from fixed inputs.
func goldenStores(t *testing.T, dir string) {
	t.Helper()
	must := func(what string, err error) {
		t.Helper()
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	}
	vols, err := OpenFileStore(filepath.Join(dir, "volumes"))
	must("open volumes", err)
	v1, err := vols.CreateVolume(VolumeSpec{VolumeID: "v1", SizeBytes: 1 << 30, BlockSize: 4096, ChunkBytes: 4 << 20, ReplicationFactor: 1, Protocol: "nvme", FrontendTransport: "tcp"})
	must("create v1", err)
	_, err = vols.MarkStoreReady("v1", v1.Spec.LayoutID)
	must("ready v1", err)
	_, err = vols.AttachVolume("v1", "node-a")
	must("attach v1", err)
	_, err = vols.CreateVolume(VolumeSpec{VolumeID: "t1", SizeBytes: 1 << 30, BlockSize: 4096, ChunkBytes: 4 << 20, ReplicationFactor: 1,
		SourceVolume: "v1", SourceLayoutID: v1.Spec.LayoutID, SourceSnapshot: "daily", CreateRequestID: "restore-1",
		PVCName: "data", PVCNamespace: "ns", PVCUID: "uid-1", PVName: "pv-1"})
	must("create t1", err)

	places, err := OpenPlacementIntentStore(filepath.Join(dir, "placements"))
	must("open placements", err)
	_, err = places.ApplyPlan(PlacementPlan{VolumeID: "v1", DesiredRF: 1, Candidates: []PlacementCandidate{{VolumeID: "v1", ServerID: "node-a", PoolID: "pool-0", ReplicaID: "r1", Source: PlacementSourceExistingReplica, DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002", NVMeListenPort: 4420}}})
	must("place v1", err)

	nodes, err := OpenNodeInventoryStore(filepath.Join(dir, "nodes"))
	must("open nodes", err)
	_, err = nodes.RegisterNode(NodeRegistration{ServerID: "node-a", Addr: "10.0.0.1:7000", DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002", Labels: map[string]string{"zone": "z1"}, SeenAt: goldenSeen})
	must("register node-a", err)

	dels, err := OpenDeletionReservationStore(filepath.Join(dir, "deletions"))
	must("open deletions", err)
	_, err = dels.Admit("gone", "del-1")
	must("admit gone", err)
	_, err = dels.Commit("gone", "del-1")
	must("commit gone", err)
	_, err = dels.Admit("going", "del-2")
	must("admit going", err)

	binds, err := OpenWorkspaceBindingStore(filepath.Join(dir, "bindings"))
	must("open bindings", err)
	must("bind v1 node-a", binds.Register(WorkspaceBinding{VolumeID: "v1", ServerID: "node-a", DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002"}))
	must("bind v1 node-b", binds.Register(WorkspaceBinding{VolumeID: "v1", ServerID: "node-b", DataAddr: "10.0.0.2:7001", CtrlAddr: "10.0.0.2:7002"}))
	must("retire v1 node-b", binds.Retire("v1", "node-b", 3))
}

// TestWriteGoldenV100Stores writes the stores' files when SW_GOLDEN_WRITE
// names a directory. It is run once, on the v1.0.0 tag checkout; on main it
// is a no-op.
func TestWriteGoldenV100Stores(t *testing.T) {
	dir := os.Getenv("SW_GOLDEN_WRITE")
	if dir == "" {
		t.Skip("set SW_GOLDEN_WRITE on the v1.0.0 tag checkout to write the fixtures")
	}
	goldenStores(t, dir)
}

// goldenFiles is every regular file under root, relative and slash-separated,
// with its content (text: line endings as git stores them).
func goldenFiles(t *testing.T, root string) map[string][]byte {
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

// goldenStoresAtV100 is each fixture file's git blob hash as written on the
// v1.0.0 tag checkout.
var goldenStoresAtV100 = map[string]string{
	"bindings/bindings.json": "58547b1c1fc3ba5dd9c932b8264a6b64fe457f98",
	"deletions/reservations.json": "82ccb05e41bee851282f1ccea667bbe5ea364f3a",
	"nodes/node-a.json": "091a3e2da07d2ebfafc667f31a00cee3bc095566",
	"placements/v1.json": "6d7fb9781db7032dc716ab61eef8bc4103988110",
	"volumes/t1.json": "717358b423edcc94c50a279161791e955503137c",
	"volumes/v1.json": "673ec9e0c943a1c50e0454cc24054412fc9ef62c",
}

// The fixtures are the files written on the v1.0.0 tag.
func TestLifecycleGoldenFilesAreTheV100Files(t *testing.T) {
	files := goldenFiles(t, goldenStoresDir)
	for name, b := range files {
		want, ok := goldenStoresAtV100[name]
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
	for name := range goldenStoresAtV100 {
		if _, ok := files[name]; !ok {
			t.Errorf("%s: a v1.0.0 fixture is missing", name)
		}
	}
}

// mintedID matches a layout id field of a volume record: the only values
// the store mints at random (CreateVolume refuses a given one).
var mintedID = regexp.MustCompile(`"(layout_id|source_layout_id)": "([0-9a-f]{32})"`)

// comparable is a fixture file as the write check compares it: its raw
// bytes, with each minted layout id value replaced by a placeholder. Every
// other byte, field names and unknown fields included, is compared as
// written.
func comparable(name string, b []byte) []byte {
	if !strings.HasPrefix(name, "volumes/") {
		return b
	}
	return mintedID.ReplaceAll(b, []byte(`"$1": "<minted>"`))
}

// mintedIDs checks the minted ids of a volume tree are well formed and
// linked: the restore target names the source's id as its source, and the
// two ids differ.
func mintedIDs(files map[string][]byte) error {
	ids := map[string]string{}
	for _, f := range []string{"volumes/v1.json", "volumes/t1.json"} {
		for _, m := range mintedID.FindAllSubmatch(files[f], -1) {
			ids[f+" "+string(m[1])] = string(m[2])
		}
	}
	v1, t1, src := ids["volumes/v1.json layout_id"], ids["volumes/t1.json layout_id"], ids["volumes/t1.json source_layout_id"]
	switch {
	case v1 == "" || t1 == "" || src == "":
		return fmt.Errorf("a layout id is missing or not 32 hex digits: %v", ids)
	case src != v1:
		return fmt.Errorf("t1's source_layout_id %s is not v1's layout_id %s", src, v1)
	case t1 == v1:
		return fmt.Errorf("t1 and v1 have the same layout id %s", v1)
	}
	return nil
}

// Today's stores write the v1.0.0 files for the same inputs.
func TestLifecycleStoresWriteTheV100Files(t *testing.T) {
	dir := t.TempDir()
	goldenStores(t, dir)
	got, want := goldenFiles(t, dir), goldenFiles(t, goldenStoresDir)
	var names []string
	for n := range want {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		if g, w := comparable(n, got[n]), comparable(n, want[n]); !bytes.Equal(g, w) {
			t.Errorf("%s: %s\n got  %s\n want %s", n, goldenFixMessage, g, w)
		}
	}
	for n := range got {
		if _, ok := want[n]; !ok {
			t.Errorf("%s: written today, not in v1.0.0: %s", n, goldenFixMessage)
		}
	}
	for what, files := range map[string]map[string][]byte{"today": got, "v1.0.0": want} {
		if err := mintedIDs(files); err != nil {
			t.Errorf("%s volume records: %v", what, err)
		}
	}
}

// Control: the write check sees a field dropped from a volume record (a
// field the reader would no longer keep), not only a changed id.
func TestLifecycleWriteCheckSeesADroppedField(t *testing.T) {
	want := goldenFiles(t, goldenStoresDir)["volumes/t1.json"]
	dropped := regexp.MustCompile(`\n\s*"pvc_uid": "uid-1",`).ReplaceAll(want, nil)
	if bytes.Equal(dropped, want) {
		t.Fatal("setup: pvc_uid not found in the fixture")
	}
	if bytes.Equal(comparable("volumes/t1.json", dropped), comparable("volumes/t1.json", want)) {
		t.Fatal("a volume record without pvc_uid compares equal to the v1.0.0 one")
	}
}

// copyTree copies the fixtures into a fresh directory the stores may open
// (and write) without touching the fixtures.
func copyTree(t *testing.T, from string) string {
	t.Helper()
	to := t.TempDir()
	for name, b := range goldenFiles(t, from) {
		p := filepath.Join(to, filepath.FromSlash(name))
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, b, 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return to
}

// The v1.0.0 records, written out independently of the stores: what a store
// opened over the fixtures must read, field for field (the historical ids
// are the ones the fixtures hold).
var (
	wantV1 = VolumeRecord{Spec: VolumeSpec{VolumeID: "v1", LayoutID: "8ba950d8dcd72d13ff1cf6d6731644b2", SizeBytes: 1 << 30, BlockSize: 4096, ChunkBytes: 4 << 20,
		ReplicationFactor: 1, Protocol: "nvme", FrontendTransport: "tcp"}, AttachedTo: "node-a", StoreReady: true}
	wantT1 = VolumeRecord{Spec: VolumeSpec{VolumeID: "t1", LayoutID: "9292513c52dc3869a745d15610c970d0", SizeBytes: 1 << 30, BlockSize: 4096, ChunkBytes: 4 << 20,
		SourceVolume: "v1", SourceLayoutID: "8ba950d8dcd72d13ff1cf6d6731644b2", SourceSnapshot: "daily", CreateRequestID: "restore-1",
		ReplicationFactor: 1, Protocol: "iscsi", PVCName: "data", PVCNamespace: "ns", PVCUID: "uid-1", PVName: "pv-1"}}
	wantPlacement = PlacementIntent{VolumeID: "v1", DesiredRF: 1, Slots: []PlacementSlotIntent{{ServerID: "node-a", PoolID: "pool-0", ReplicaID: "r1",
		Source: PlacementSourceExistingReplica, DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002", NVMeListenPort: 4420}}}
	wantNode = NodeRegistration{ServerID: "node-a", Addr: "10.0.0.1:7000", DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002",
		Labels: map[string]string{"zone": "z1"}, SeenAt: goldenSeen}
	wantGone     = DeletionReservation{VolumeID: "gone", State: "committed", Tokens: []string{"del-1"}}
	wantGoing    = DeletionReservation{VolumeID: "going", State: "admitted", Tokens: []string{"del-2"}}
	wantBindings = []WorkspaceBinding{
		{VolumeID: "v1", ServerID: "node-a", DataAddr: "10.0.0.1:7001", CtrlAddr: "10.0.0.1:7002"},
		{VolumeID: "v1", ServerID: "node-b", DataAddr: "10.0.0.2:7001", CtrlAddr: "10.0.0.2:7002", Retired: true, RetiredEpoch: 3},
	}
)

// readLifecycle opens every store over dir and returns how its records
// differ from the v1.0.0 ones; it also resumes the admitted deletion with
// its recorded token, as an upgraded master would.
func readLifecycle(dir string) []string {
	var bad []string
	differ := func(what string, got, want any) {
		if !reflect.DeepEqual(got, want) {
			bad = append(bad, fmt.Sprintf("%s: got %+v, want %+v", what, got, want))
		}
	}
	vols, err := OpenFileStore(filepath.Join(dir, "volumes"))
	if err != nil {
		return []string{"open the volume records: " + err.Error()}
	}
	v1, _ := vols.GetVolume("v1")
	t1, _ := vols.GetVolume("t1")
	differ("volume v1", v1, wantV1)
	differ("restore target t1", t1, wantT1)
	differ("volume count", len(vols.ListVolumes()), 2)
	places, err := OpenPlacementIntentStore(filepath.Join(dir, "placements"))
	if err != nil {
		return append(bad, "open the placements: "+err.Error())
	}
	p, _ := places.GetPlacement("v1")
	differ("placement v1", p, wantPlacement)
	nodes, err := OpenNodeInventoryStore(filepath.Join(dir, "nodes"))
	if err != nil {
		return append(bad, "open the node inventory: "+err.Error())
	}
	n, _ := nodes.GetNode("node-a")
	if !n.SeenAt.Equal(wantNode.SeenAt) {
		bad = append(bad, fmt.Sprintf("node-a seen at %v, want %v", n.SeenAt, wantNode.SeenAt))
	}
	n.SeenAt = wantNode.SeenAt
	differ("node node-a", n, wantNode)
	dels, err := OpenDeletionReservationStore(filepath.Join(dir, "deletions"))
	if err != nil {
		return append(bad, "open the deletion reservations: "+err.Error())
	}
	gone, _ := dels.Get("gone")
	going, _ := dels.Get("going")
	differ("reservation gone", gone, wantGone)
	differ("reservation going", going, wantGoing)
	if r, err := dels.Commit("going", "del-2"); err != nil || r.State != "committed" {
		bad = append(bad, fmt.Sprintf("resume the admitted deletion of going with its token del-2: %+v %v", r, err))
	}
	binds, err := OpenWorkspaceBindingStore(filepath.Join(dir, "bindings"))
	if err != nil {
		return append(bad, "open the bindings: "+err.Error())
	}
	bs, _, err := binds.Get("v1")
	if err != nil {
		bad = append(bad, "bindings of v1: "+err.Error())
	}
	differ("bindings of v1", bs, wantBindings)
	return bad
}

// Today's stores open the v1.0.0 files and read the same records, complete:
// the upgrade path of a master upgraded first.
func TestLifecycleStoresReadTheV100Files(t *testing.T) {
	for _, b := range readLifecycle(copyTree(t, goldenStoresDir)) {
		t.Errorf("%s: %s", b, goldenFixMessage)
	}
}

// Controls: the read check sees a lost deletion token and a lost field.
func TestLifecycleReadCheckSeesLostState(t *testing.T) {
	for _, c := range []struct{ name, file, from, to string }{
		{"the admitted deletion's token", "deletions/reservations.json", `"tokens":["del-2"]`, `"tokens":[]`},
		{"the restore target's pvc_uid", "volumes/t1.json", `"pvc_uid": "uid-1"`, `"pvc_uid": ""`},
	} {
		t.Run(c.name, func(t *testing.T) {
			dir := copyTree(t, goldenStoresDir)
			p := filepath.Join(dir, filepath.FromSlash(c.file))
			b, err := os.ReadFile(p)
			if err != nil {
				t.Fatal(err)
			}
			m := bytes.Replace(b, []byte(c.from), []byte(c.to), 1)
			if bytes.Equal(m, b) {
				t.Fatalf("setup: %q not in %s", c.from, c.file)
			}
			if err := os.WriteFile(p, m, 0o644); err != nil {
				t.Fatal(err)
			}
			if len(readLifecycle(dir)) == 0 {
				t.Fatalf("losing %s passes the read check", c.name)
			}
		})
	}
}
