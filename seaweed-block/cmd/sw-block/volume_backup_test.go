package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// --- fakes: the holder's snapshot route and the master's restore ---

// snapHolder is the holder's POST /chunk/snapshot: one snapshot per name,
// a replay of the same request id answers the same snapshot.
type snapHolder struct {
	mu    sync.Mutex
	snaps map[string]string // name -> request id
	posts int
	mode  string // "", "lost" (taken, answer lost), "refuse", "unknown"
	srv   *httptest.Server
}

func newSnapHolder(t *testing.T) *snapHolder {
	h := &snapHolder{snaps: map[string]string{}}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/chunk/snapshot" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var q struct{ VolumeID, Name, RequestID string }
		_ = json.NewDecoder(r.Body).Decode(&q)
		h.mu.Lock()
		defer h.mu.Unlock()
		h.posts++
		switch h.mode {
		case "refuse":
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "not_primary", "message": "not the primary"})
			return
		case "unknown":
			w.WriteHeader(http.StatusServiceUnavailable)
			_ = json.NewEncoder(w).Encode(map[string]string{"code": "outcome_unknown", "message": "the HEAD write's result is not known"})
			return
		}
		replayed := false
		if id, ok := h.snaps[q.Name]; ok {
			if id != q.RequestID {
				w.WriteHeader(http.StatusConflict)
				_ = json.NewEncoder(w).Encode(map[string]string{"code": "snapshot_exists", "message": "another request took this name"})
				return
			}
			replayed = true
		}
		h.snaps[q.Name] = q.RequestID
		if h.mode == "lost" {
			h.mode = ""
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				_ = c.Close()
			}
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"volumeID": q.VolumeID, "name": q.Name, "headGen": 5, "headEpoch": 1, "cutLSN": 42,
			"createdNs": time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC).UnixNano(), "replayed": replayed})
	}))
	t.Cleanup(h.srv.Close)
	return h
}

// restoreMaster is a running master's restore create (journaled: the same
// request id completes it, another id is refused), GetVolume, and the
// workspace binding and placement, behind real loopback gRPC.
type restoreMaster struct {
	control.UnimplementedLifecycleServiceServer
	control.UnimplementedWorkspaceServiceServer
	mu       sync.Mutex
	vols     map[string]*restoreRec
	creates  int
	binds    int
	places   int
	failNext string // "create-lost", "create-half", "create-notready", "place-lost", "bind-refuse"
}

type restoreRec struct {
	source, snap, req string
	ready, deleted    bool
	tombstoned        bool
}

func (m *restoreMaster) CreateVolume(_ context.Context, q *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.creates++
	if q.GetSourceVolume() != "vol-a" {
		return nil, status.Error(codes.FailedPrecondition, "source is not this cluster's")
	}
	if q.GetSourceSnapshot() != "s1" {
		return nil, status.Error(codes.NotFound, "no such snapshot")
	}
	r, ok := m.vols[q.VolumeId]
	switch {
	case ok && (r.req != q.CreateRequestId || r.deleted || r.tombstoned):
		return nil, status.Error(codes.AlreadyExists, "the name exists (another request, or deleted)")
	case !ok:
		r = &restoreRec{source: q.SourceVolume, snap: q.SourceSnapshot, req: q.CreateRequestId}
		m.vols[q.VolumeId] = r
	}
	fail := m.failNext
	if fail == "create-half" { // journaled not-ready; the store is never made
		m.failNext = ""
		return nil, status.Error(codes.Unavailable, "master lost")
	}
	if fail == "create-notready" { // answered, but the record is not ready yet
		m.failNext = ""
		return m.answer(q.VolumeId, r), nil
	}
	r.ready = true
	if fail == "create-lost" {
		m.failNext = ""
		return nil, status.Error(codes.Unavailable, "reply lost")
	}
	return m.answer(q.VolumeId, r), nil
}

func (m *restoreMaster) answer(name string, r *restoreRec) *control.CreateVolumeResponse {
	return &control.CreateVolumeResponse{VolumeId: name, SizeBytes: 1 << 30, ReplicationFactor: 1, LayoutId: "aabbccddeeff00112233445566778899", BlockSize: 4096, StoreReady: r.ready}
}

func (m *restoreMaster) GetVolume(_ context.Context, q *control.GetLifecycleVolumeRequest) (*control.CreateVolumeResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if q.VolumeId == "vol-a" {
		return &control.CreateVolumeResponse{VolumeId: "vol-a", SizeBytes: 1 << 30, LayoutId: "00112233445566778899aabbccddeeff", StoreReady: true}, nil
	}
	r, ok := m.vols[q.VolumeId]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such volume")
	}
	return m.answer(q.VolumeId, r), nil
}

func (m *restoreMaster) RegisterWorkspaceBinding(_ context.Context, q *control.WorkspaceBinding) (*control.WorkspaceBinding, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if r, ok := m.vols[q.VolumeId]; !ok || !r.ready || r.deleted {
		return nil, status.Error(codes.FailedPrecondition, "binding before a store-ready create")
	}
	if m.failNext == "bind-refuse" {
		m.failNext = ""
		return nil, status.Error(codes.FailedPrecondition, "server not registered")
	}
	m.binds++
	return q, nil
}

func (m *restoreMaster) PlaceWorkspace(_ context.Context, q *control.WorkspacePlacement) (*control.WorkspaceEmpty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.places++
	if m.failNext == "place-lost" {
		m.failNext = ""
		return nil, status.Error(codes.Unavailable, "reply lost")
	}
	return &control.WorkspaceEmpty{}, nil
}

func serveRestoreMaster(t *testing.T) (*restoreMaster, string) {
	t.Helper()
	for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
		t.Setenv(key, "")
	}
	m := &restoreMaster{vols: map[string]*restoreRec{}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	control.RegisterLifecycleServiceServer(server, m)
	control.RegisterWorkspaceServiceServer(server, m)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return m, lis.Addr().String()
}

// stubChunkDelete stands in for ops chunk volume-delete and ops chunk
// release against the fake master (they need a filer): delete refuses a
// target without HEAD as volume_not_found; release tombstones it. order
// records each call with the unit's state at that moment.
func stubChunkDelete(t *testing.T, m *restoreMaster, h *fakeHost, order *[]string) {
	oldD, oldR := runOpsVolumeDelete, runOpsRelease
	t.Cleanup(func() { runOpsVolumeDelete, runOpsRelease = oldD, oldR })
	flagOf := func(args []string, name string) string {
		for i := 0; i+1 < len(args); i++ {
			if args[i] == name {
				return args[i+1]
			}
		}
		return ""
	}
	unit := func() string { h.mu.Lock(); defer h.mu.Unlock(); return h.unit }
	runOpsVolumeDelete = func(args []string, stdout, _ io.Writer) int {
		v := flagOf(args, "--volume")
		*order = append(*order, "delete "+v+" req="+flagOf(args, "--request-id")+" unit="+unit())
		m.mu.Lock()
		defer m.mu.Unlock()
		r := m.vols[v]
		if r == nil || !r.ready {
			fmt.Fprintln(stdout, `{"code":"volume_not_found","message":"no HEAD"}`)
			return chunkExitFailed
		}
		r.deleted = true
		return 0
	}
	runOpsRelease = func(args []string, stdout, _ io.Writer) int {
		v := flagOf(args, "--target")
		*order = append(*order, "release "+flagOf(args, "--source")+" "+v+" unit="+unit())
		m.mu.Lock()
		defer m.mu.Unlock()
		if r := m.vols[v]; r != nil {
			r.tombstoned = true
		}
		return 0
	}
}

// sourceEnv writes vol-a's settings as volume start would.
func sourceEnv(t *testing.T, env verbEnv, master, status string, chunk bool) {
	v := testSpecs()["walstore"]
	if chunk {
		v = testSpecs()["walstore-chunk"]
	}
	v.Master, v.StatusAddr = master, status
	if err := os.WriteFile(filepath.Join(env.EtcDir, "vol-a.env"), []byte(renderEnv("# test\n", v.env())), 0o640); err != nil {
		t.Fatal(err)
	}
}

func runBackup(env verbEnv, args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	o, err := parseVolumeBackup(args, env.Now(), &errb)
	if err != nil {
		return 2, out.String(), errb.String()
	}
	code := volumeBackup(context.Background(), env, o, &out, &errb)
	return code, out.String(), errb.String()
}

func runRestore(env verbEnv, args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	o, err := parseVolumeRestore(args, &errb)
	if err != nil {
		return 2, out.String(), errb.String()
	}
	var code int
	if o.Abort {
		code = volumeRestoreAbort(context.Background(), env, o, &out, &errb)
	} else {
		code = volumeRestore(context.Background(), env, o, args, &out, &errb)
	}
	return code, out.String(), errb.String()
}

// restoreArgs is the restore command for vol-r, served on the fake host.
func restoreArgs(h *fakeHost) []string {
	return []string{"vol-a", "--snapshot", "s1", "--as", "vol-r", "--replica-id", "r9", "--data-addr", "10.0.0.7:9301",
		"--ctrl-addr", "10.0.0.7:9302", "--status-addr", h.addr(), "--nvme-listen", "10.0.0.7:4430", "--wait", "1s", "--timeout", "5s"}
}

const abortCmd = "sudo sw-block volume restore vol-a --snapshot s1 --as vol-r --abort"

func restoreSetup(t *testing.T) (*fakeHost, verbEnv, *restoreMaster, *[]string) {
	h := newFakeHost(t)
	h.name = "vol-r"
	env := h.env(t)
	base := env.Systemctl
	env.Systemctl = func(ctx context.Context, a ...string) (string, error) {
		if a[0] == "disable" && len(a) > 1 && a[1] == "--now" {
			_, _ = base(ctx, "stop", a[2])
		}
		return base(ctx, a...)
	}
	m, master := serveRestoreMaster(t)
	sourceEnv(t, env, master, h.addr(), true)
	order := &[]string{}
	stubChunkDelete(t, m, h, order)
	return h, env, m, order
}

// --- volume backup ---

// backup takes one named snapshot with a request id derived from the
// volume and the name; the same command again replays it, never a second.
func TestVolumeBackupTakesOneSnapshotAndRerunReplays(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	sh := newSnapHolder(t)
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
	code, out, errs := runBackup(env, "vol-a")
	if code != 0 || !strings.Contains(out, "snapshot backup-20261128T230000Z of vol-a") || !strings.Contains(out, "sudo sw-block volume restore vol-a --snapshot backup-20261128T230000Z --as <new>") {
		t.Fatalf("backup: %d\n%s\n%s", code, out, errs)
	}
	if got := sh.snaps["backup-20261128T230000Z"]; got != derivedID("backup", "vol-a", "backup-20261128T230000Z") {
		t.Fatalf("request id %q is not derived from the volume and the name", got)
	}
	code, out, _ = runBackup(env, "vol-a", "--name", "backup-20261128T230000Z")
	if code != 0 || !strings.Contains(out, "taken by an earlier run") || len(sh.snaps) != 1 {
		t.Fatalf("rerun: %d %s (snapshots %d)", code, out, len(sh.snaps))
	}
}

// Interrupted before the snapshot, or with the snapshot taken and its
// answer lost or unknown: the failure names the same command; running it
// completes with exactly one snapshot.
func TestVolumeBackupInterruptedResumesWithTheSameCommand(t *testing.T) {
	for _, c := range []string{"step", "lost", "unknown"} {
		t.Run(c, func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			sh := newSnapHolder(t)
			sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
			if c == "step" {
				env.Step = func(name string) error {
					if name == "snapshot" {
						return errors.New("interrupted")
					}
					return nil
				}
			} else {
				sh.mode = c
			}
			code, _, errs := runBackup(env, "vol-a", "--name", "nightly")
			if code != 1 || !strings.Contains(errs, "run the same command") || !strings.Contains(errs, "sudo sw-block volume backup vol-a --name nightly") {
				t.Fatalf("interrupted backup: %d %s", code, errs)
			}
			env.Step, sh.mode = nil, ""
			if code, _, errs := runBackup(env, "vol-a", "--name", "nightly"); code != 0 || len(sh.snaps) != 1 {
				t.Fatalf("rerun: %d %s (snapshots %d)", code, errs, len(sh.snaps))
			}
		})
	}
}

func TestVolumeBackupRefusals(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	sh := newSnapHolder(t)
	if code, _, errs := runBackup(env, "vol-a"); code != 2 || !strings.Contains(errs, "was vol-a started") {
		t.Fatalf("unknown volume: %d %s", code, errs)
	}
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), false)
	if code, _, errs := runBackup(env, "vol-a"); code != 2 || !strings.Contains(errs, "is walstore") || sh.posts != 0 {
		t.Fatalf("walstore: %d %s", code, errs)
	}
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
	sh.mode = "refuse"
	if code, _, errs := runBackup(env, "vol-a"); code != 2 || !strings.Contains(errs, "not_primary") {
		t.Fatalf("refused: %d %s", code, errs)
	}
	sh.mode = ""
	sh.snaps["taken"] = "someone-else"
	if code, _, errs := runBackup(env, "vol-a", "--name", "taken"); code != 2 || !strings.Contains(errs, "snapshot_exists") {
		t.Fatalf("name of another request: %d %s", code, errs)
	}
}

// --- volume restore ---

// restore creates the target from the snapshot with the derived request
// id, binds and places it on this host, starts it with the source's master
// and chunk filer and the restored size, and an identical re-run finds it
// all done (no second target, the same request).
func TestVolumeRestoreCreatesPlacesAndStarts(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	code, out, errs := runRestore(env, restoreArgs(h)...)
	if code != 0 || !strings.Contains(out, "vol-r holds vol-a's snapshot s1") || !strings.Contains(out, "nvme connect") {
		t.Fatalf("restore: %d\n%s\n%s", code, out, errs)
	}
	r := m.vols["vol-r"]
	if r == nil || r.req != derivedID("restore", "vol-r", "vol-a", "s1") || m.binds != 1 || m.places != 1 {
		t.Fatalf("master after restore: %+v binds %d places %d", r, m.binds, m.places)
	}
	e, err := readEnvFile(filepath.Join(env.EtcDir, "vol-r.env"))
	if err != nil {
		t.Fatal(err)
	}
	src, _ := readEnvFile(filepath.Join(env.EtcDir, "vol-a.env"))
	for k, want := range map[string]string{"SWB_VOLUME_ID": "vol-r", "SWB_DURABLE_IMPL": "walstore-chunk", "SWB_DURABLE_BLOCKS": "262144",
		"SWB_MASTER_ADDR": src["SWB_MASTER_ADDR"], "SWB_CHUNK_FILER": src["SWB_CHUNK_FILER"], "SWB_CHUNK_PATH": src["SWB_CHUNK_PATH"],
		"SWB_SERVER_ID": src["SWB_SERVER_ID"], "SWB_REPLICA_ID": "r9", "SWB_VOLUME_EXTRA_ARGS": "--layout-id aabbccddeeff00112233445566778899"} {
		if e[k] != want {
			t.Errorf("%s = %q, want %q", k, e[k], want)
		}
	}
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 0 || len(m.vols) != 1 {
		t.Fatalf("identical re-run: %d %s (targets %d)", code, errs, len(m.vols))
	}
}

// The crash table, both ways: interrupted at every step (and with the
// create or placement applied but its answer lost, and with the create
// journaled but never made), the failure names both exact commands; the
// same command then converges to one started target, and --abort instead
// leaves nothing behind: unit stopped and disabled, settings gone, the
// target deleted (or tombstoned when it never got HEAD) only after its
// unit stopped, and the dependent released.
func TestVolumeRestoreCrashTableBothWays(t *testing.T) {
	type row struct{ name, step, fail string }
	rows := []row{{"before-create", "restore", ""}, {"create-lost", "", "create-lost"}, {"create-half", "", "create-half"}, {"create-notready", "", "create-notready"},
		{"before-place", "place", ""}, {"place-lost", "", "place-lost"}, {"before-resolve", "resolve", ""},
		{"before-settings", "settings", ""}, {"before-unit", "unit", ""}, {"before-serve", "serve", ""}}
	for _, r := range rows {
		for _, way := range []string{"rerun", "abort"} {
			t.Run(r.name+"/"+way, func(t *testing.T) {
				h, env, m, order := restoreSetup(t)
				env.Step = func(name string) error {
					if name == r.step {
						return errors.New("interrupted")
					}
					return nil
				}
				m.failNext = r.fail
				code, _, errs := runRestore(env, restoreArgs(h)...)
				if code != 1 || !strings.Contains(errs, "to finish, run the same command: sudo sw-block volume restore vol-a --snapshot s1 --as vol-r") ||
					!strings.Contains(errs, "to undo it: "+abortCmd) {
					t.Fatalf("interrupted restore: %d\n%s", code, errs)
				}
				if strings.HasPrefix(r.fail, "create-") && (m.binds != 0 || h.called("enable") != 0) {
					t.Fatalf("placed or started before the master confirmed the target ready (binds %d)", m.binds)
				}
				env.Step = nil
				if way == "rerun" {
					if code, _, errs := runRestore(env, restoreArgs(h)...); code != 0 {
						t.Fatalf("re-run: %d %s", code, errs)
					}
					if len(m.vols) != 1 || !m.vols["vol-r"].ready || h.called("enable") == 0 {
						t.Fatalf("after re-run: targets %d %+v", len(m.vols), m.vols["vol-r"])
					}
					return
				}
				var firstAbortOut string
				for i := 0; i < 2; i++ { // the abort, then the abort again (found done)
					code, out, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort", "--timeout", "5s")
					if code != 0 {
						t.Fatalf("abort %d: %d %s %s", i, code, out, errs)
					}
					if i == 0 {
						firstAbortOut = out
					}
				}
				if _, err := os.Stat(filepath.Join(env.EtcDir, "vol-r.env")); !errors.Is(err, os.ErrNotExist) {
					t.Fatalf("settings left: %v", err)
				}
				if h.unit == "active" {
					t.Fatal("unit still active after abort")
				}
				rec := m.vols["vol-r"]
				if rec == nil {
					if r.name != "before-create" {
						t.Fatal("the target vanished from the master")
					}
					return
				}
				if !rec.deleted && !rec.tombstoned {
					t.Fatalf("target neither deleted nor tombstoned: %+v (%v)", rec, *order)
				}
				for _, o := range *order {
					if strings.Contains(o, "unit=active") {
						t.Fatalf("delete or release while the unit could serve: %v", *order)
					}
				}
				if !rec.ready && (!rec.tombstoned || rec.deleted) {
					t.Fatalf("a target without HEAD must be tombstoned by release, not deleted: %+v %v", rec, *order)
				}
				if !rec.ready && !strings.Contains(firstAbortOut, "the master keeps its not-ready restore record") {
					t.Fatalf("the release path must say what the master keeps: %s", firstAbortOut)
				}
				if rec.ready && strings.Contains(firstAbortOut, "not-ready restore record") {
					t.Fatalf("a deleted target is not a kept not-ready record: %s", firstAbortOut)
				}
				// After an abort the name is never created again.
				if code, _, errs := runRestore(env, restoreArgs(h)...); code != 2 || !strings.Contains(errs, "target_exists") {
					t.Fatalf("restore after abort: %d %s", code, errs)
				}
			})
		}
	}
}

// The abort's delete carries a request id derived from its arguments, so a
// re-run is the same delete.
func TestVolumeRestoreAbortUsesADerivedDeleteID(t *testing.T) {
	h, env, _, order := restoreSetup(t)
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 0 {
		t.Fatal(errs)
	}
	for i := 0; i < 2; i++ {
		_, _, _ = runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort")
	}
	want := "req=" + derivedID("abort", "vol-r", "vol-a", "s1")
	if len(*order) != 2 || !strings.Contains((*order)[0], want) || !strings.Contains((*order)[1], want) {
		t.Fatalf("deletes: %v", *order)
	}
}

func TestVolumeRestoreRefusals(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	for _, c := range []struct {
		name string
		args []string
		want string
	}{
		{"missing snapshot", append(restoreArgs(h), "--snapshot", "nope"), "snapshot_not_found"},
		{"same name", []string{"vol-a", "--snapshot", "s1", "--as", "vol-a"}, "a new volume name"},
		{"no snapshot flag", []string{"vol-a", "--as", "vol-r"}, "--snapshot is required"},
		{"unknown source", append([]string{"vol-z"}, restoreArgs(h)[1:]...), "was vol-z started"},
	} {
		if code, _, errs := runRestore(env, c.args...); code != 2 || !strings.Contains(errs, c.want) {
			t.Errorf("%s: %d %s", c.name, code, errs)
		}
	}
	m.vols["vol-r"] = &restoreRec{source: "vol-a", snap: "s1", req: "another", ready: true}
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 2 || !strings.Contains(errs, "target_exists") {
		t.Errorf("target of another request: %d %s", code, errs)
	}
	delete(m.vols, "vol-r")
	sourceEnv(t, env, "127.0.0.1:1", h.addr(), false)
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 2 || !strings.Contains(errs, "is walstore") {
		t.Errorf("walstore source: %d %s", code, errs)
	}
	if m.creates != 2 {
		t.Errorf("creates %d: refusals before the master must not reach it", m.creates)
	}
}

// A placement the master refuses leaves the target unplaced; the failure
// names the abort command.
func TestVolumeRestoreRefusedPlacementNamesTheAbort(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	m.failNext = "bind-refuse"
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 2 || !strings.Contains(errs, "to undo it: "+abortCmd) {
		t.Fatalf("refused placement: %d %s", code, errs)
	}
	if h.called("enable") != 0 {
		t.Fatal("started after a refused placement")
	}
}

// An abort for a target the master never recorded (the restore was refused
// before it wrote anything) has nothing to delete.
func TestVolumeRestoreAbortOfANeverCreatedTarget(t *testing.T) {
	_, env, _, order := restoreSetup(t)
	code, out, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort")
	if code != 0 || !strings.Contains(out, "nothing to undo") || len(*order) != 0 {
		t.Fatalf("abort of nothing: %d %s %s %v", code, out, errs, *order)
	}
}
