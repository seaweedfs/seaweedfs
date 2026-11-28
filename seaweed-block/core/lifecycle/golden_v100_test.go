package lifecycle

import (
	"bytes"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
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

// comparable is a fixture file as the write check compares it. A volume
// record's layout ids are minted at random by the store (CreateVolume
// refuses a given one), so they are blanked; every other byte of every file
// is compared as written.
func comparable(t *testing.T, name string, b []byte) []byte {
	t.Helper()
	if !strings.HasPrefix(name, "volumes/") {
		return b
	}
	var r VolumeRecord
	if err := json.Unmarshal(b, &r); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	r.Spec.LayoutID, r.Spec.SourceLayoutID = "", ""
	out, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	return out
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
		if g, w := comparable(t, n, got[n]), comparable(t, n, want[n]); !bytes.Equal(g, w) {
			t.Errorf("%s: %s\n got  %s\n want %s", n, goldenFixMessage, g, w)
		}
	}
	for n := range got {
		if _, ok := want[n]; !ok {
			t.Errorf("%s: written today, not in v1.0.0: %s", n, goldenFixMessage)
		}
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

// Today's stores open the v1.0.0 files and read the same records: the
// upgrade path of a master upgraded first.
func TestLifecycleStoresReadTheV100Files(t *testing.T) {
	dir := copyTree(t, goldenStoresDir)
	fail := func(what string, got, want any) {
		t.Helper()
		t.Errorf("%s: got %+v, want %+v: %s", what, got, want, goldenFixMessage)
	}
	vols, err := OpenFileStore(filepath.Join(dir, "volumes"))
	if err != nil {
		t.Fatalf("open the v1.0.0 volume records: %v: %s", err, goldenFixMessage)
	}
	if r, ok := vols.GetVolume("v1"); !ok || !r.StoreReady || r.AttachedTo != "node-a" || r.Spec.LayoutID == "" || r.Spec.Protocol != "nvme" {
		fail("volume v1", r, "store-ready, attached to node-a")
	}
	if r, ok := vols.GetVolume("t1"); !ok || r.StoreReady || r.Spec.SourceVolume != "v1" || r.Spec.SourceSnapshot != "daily" || r.Spec.CreateRequestID != "restore-1" || r.Spec.PVName != "pv-1" {
		fail("restore target t1", r, "a not-ready restore of v1/daily")
	}
	places, err := OpenPlacementIntentStore(filepath.Join(dir, "placements"))
	if err != nil {
		t.Fatalf("open the v1.0.0 placements: %v: %s", err, goldenFixMessage)
	}
	if p, ok := places.GetPlacement("v1"); !ok || len(p.Slots) != 1 || p.Slots[0].ServerID != "node-a" || p.Slots[0].ReplicaID != "r1" {
		fail("placement v1", p, "one slot on node-a, replica r1")
	}
	nodes, err := OpenNodeInventoryStore(filepath.Join(dir, "nodes"))
	if err != nil {
		t.Fatalf("open the v1.0.0 node inventory: %v: %s", err, goldenFixMessage)
	}
	if n, ok := nodes.GetNode("node-a"); !ok || n.DataAddr != "10.0.0.1:7001" || n.Labels["zone"] != "z1" || !n.SeenAt.Equal(goldenSeen) {
		fail("node node-a", n, "its addresses, label and seen time")
	}
	dels, err := OpenDeletionReservationStore(filepath.Join(dir, "deletions"))
	if err != nil {
		t.Fatalf("open the v1.0.0 deletion reservations: %v: %s", err, goldenFixMessage)
	}
	if !dels.Reserved("gone") || !dels.Reserved("going") || dels.Reserved("v1") {
		fail("reservations", []bool{dels.Reserved("gone"), dels.Reserved("going"), dels.Reserved("v1")}, "gone and going reserved, v1 not")
	}
	if !reflect.DeepEqual(dels.CommittedVolumes(), []string{"gone"}) {
		fail("committed deletions", dels.CommittedVolumes(), []string{"gone"})
	}
	binds, err := OpenWorkspaceBindingStore(filepath.Join(dir, "bindings"))
	if err != nil {
		t.Fatalf("open the v1.0.0 bindings: %v: %s", err, goldenFixMessage)
	}
	bs, _, err := binds.Get("v1")
	if err != nil || len(bs) != 2 {
		fail("bindings of v1", bs, "two bindings")
	}
	retired := 0
	for _, b := range bs {
		if b.Retired && b.ServerID == "node-b" && b.RetiredEpoch == 3 {
			retired++
		}
	}
	if retired != 1 {
		fail("retired binding", bs, "node-b retired at epoch 3")
	}
}
