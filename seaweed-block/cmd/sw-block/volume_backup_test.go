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

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// --- fakes: the holder's snapshot route and the master's restore ---

type backupWireRequest struct {
	VolumeID, Name, RequestID string
	Labels                    map[string]string
}

// snapHolder is the holder's POST /chunk/snapshot: one snapshot per name,
// a replay of the same request id answers the same snapshot.
type snapHolder struct {
	lastRequest backupWireRequest
	mu          sync.Mutex
	snaps       map[string]string // name -> its backup label ("" for a snapshot without one)
	posts       int
	mode        string // "", "lost" (taken, answer lost), "refuse", "unknown", "missing-<field>", "async" (runs two reads), "async-stalled", "async-gone" (handle lost), "async-silent" (reads fail), "async-foreign" (another operation answers), "sync" (no operations)
	srv         *httptest.Server
	op          map[string]any // the asynchronous operation's result
	opID        string         // its request id
	reads       int            // operation status reads
}

func newSnapHolder(t *testing.T) *snapHolder {
	h := &snapHolder{snaps: map[string]string{}}
	h.srv = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/chunk/operations" && r.Method == http.MethodGet {
			// The operation runs for two reads (modes async*), then ends.
			h.mu.Lock()
			defer h.mu.Unlock()
			h.reads++
			id := h.opID
			answer := func(m map[string]any) {
				m["operation_id"], m["target"], m["handle"] = id, "t1", "/chunk/operations?volume=vol-a&request_id="+id+"&verb=create"
				if h.mode == "async-incarnation" { // the same request id, another incarnation
					m["handle"] = m["handle"].(string) + "&sequence=2"
				}
				_ = json.NewEncoder(w).Encode(m)
			}
			switch {
			case h.op == nil || r.URL.Query().Get("request_id") != id || h.mode == "async-gone":
				w.WriteHeader(http.StatusNotFound)
				_ = json.NewEncoder(w).Encode(map[string]any{"code": "operation_not_found", "message": "no such operation"})
			case h.mode == "async-silent":
				w.WriteHeader(http.StatusServiceUnavailable)
			case h.mode == "async-foreign":
				id = "another-request"
				answer(map[string]any{"state": "refused", "code": "snapshot_exists", "message": "not this one"})
			case h.reads <= 2 && strings.HasPrefix(h.mode, "async"):
				answer(map[string]any{"state": "running"})
			case h.mode == "async-stalled":
				answer(map[string]any{"state": "stalled"})
			default:
				answer(map[string]any{"state": "succeeded", "result": h.op})
			}
			return
		}
		if r.URL.Path != "/chunk/snapshot" || r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		var q backupWireRequest
		_ = json.NewDecoder(r.Body).Decode(&q)
		h.mu.Lock()
		defer h.mu.Unlock()
		h.posts++
		h.lastRequest = q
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
		// As the holder does: the request id is not kept, and an existing
		// name answers the snapshot already there, with its own labels.
		if _, ok := h.snaps[q.Name]; !ok {
			h.snaps[q.Name] = q.Labels[backupLabel]
		}
		answer := map[string]any{"volumeID": q.VolumeID, "name": q.Name, "headGen": 5, "headEpoch": 1, "cutLSN": 42,
			"createdNs": time.Date(2026, 11, 29, 10, 0, 0, 0, time.UTC).UnixNano(), "labels": map[string]string{backupLabel: h.snaps[q.Name]}}
		if h.snaps[q.Name] == "" {
			answer["labels"] = map[string]string{}
		}
		for _, f := range []string{"headGen", "cutLSN", "createdNs"} {
			if h.mode == "missing-"+f {
				delete(answer, f)
			}
		}
		if h.mode == "lost" {
			h.mode = ""
			if hj, ok := w.(http.Hijacker); ok {
				c, _, _ := hj.Hijack()
				_ = c.Close()
			}
			return
		}
		if r.Header.Get("Prefer") == "respond-async" && h.mode != "sync" {
			h.op, h.opID, h.reads = answer, q.RequestID, 0
			location := "/chunk/operations?volume=vol-a&request_id=" + q.RequestID + "&verb=create"
			w.Header().Set("Location", location)
			body := map[string]any{"operation_id": q.RequestID, "target": "t1", "handle": location, "state": "accepted"}
			switch h.mode {
			case "async-no-target":
				delete(body, "target")
			case "async-contradictory":
				body["handle"] = location + "&sequence=9"
			}
			w.WriteHeader(http.StatusAccepted)
			_ = json.NewEncoder(w).Encode(body)
			return
		}
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(h.srv.Close)
	return h
}

// The test reads and sets the fake's state through these, under its lock:
// the handler runs on the server's goroutines.
func (h *snapHolder) setMode(m string) { h.mu.Lock(); h.mode = m; h.mu.Unlock() }

func (h *snapHolder) count() int { h.mu.Lock(); defer h.mu.Unlock(); return len(h.snaps) }

func (h *snapHolder) label(name string) string {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.snaps[name]
}

func (h *snapHolder) postCount() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.posts
}

func (h *snapHolder) put(name, label string) { h.mu.Lock(); h.snaps[name] = label; h.mu.Unlock() }

func (h *snapHolder) readCount() int { h.mu.Lock(); defer h.mu.Unlock(); return h.reads }

// restoreMaster is a running master's restore create (journaled: the same
// request id completes it, another id is refused), GetVolume, and the
// workspace binding and placement, behind real loopback gRPC.
//
// The target's store is the real layout catalog (the in-memory filer the
// ops chunk tests use): a store-ready create runs the catalog's own
// Restore, which adds the source snapshot's dependent; the abort runs the
// production ops chunk volume-delete and release against it, so the
// dependent's removal and the tombstone are the catalog's, not a flag.
// Placement follows the real master: an identical placement is accepted
// until the volume's authority line is published (the unit started), then
// refused as already assigned; QueryWorkspace shows the line and bindings.
type restoreMaster struct {
	control.UnimplementedLifecycleServiceServer
	control.UnimplementedWorkspaceServiceServer
	control.UnimplementedEvidenceServiceServer
	mu         sync.Mutex
	vols       map[string]*restoreRec
	ids        map[string]layout.VolumeID // layout ids the master minted
	src        chunkstore.VolumeRef       // vol-a in the catalog, with snapshot s1
	cat        *chunkstore.BCatalog
	creates    int
	binds      int
	places     int
	reserves   int
	bound      map[string]*control.WorkspaceBinding
	placed     map[string]string // volume -> replica
	placedHost map[string]string // committed placement host, independent of prepared bindings
	published  map[string]bool   // the authority line exists (the holder started)
	failNext   string            // "create-lost", "create-half", "create-notready", "place-lost", "bind-refuse", "publish-race[-other|-reread-fails]"
	statusErr  bool              // the next QueryVolumeStatus fails (Unavailable)
}

type restoreRec struct {
	source, snap, req string
	ready, deleted    bool
}

func (m *restoreMaster) CreateVolume(ctx context.Context, q *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.creates++
	if q.GetSourceVolume() == "vol-t" { // a restore target's snapshot names another volume's chunks
		return nil, lifecycleclient.WithReason(status.New(codes.FailedPrecondition, "restore target: the snapshot names another volume's chunks"), lifecycleclient.ReasonRestoreSourceNotOwn).Err()
	}
	if q.GetSourceVolume() != "vol-a" {
		return nil, status.Error(codes.FailedPrecondition, "source is not this cluster's")
	}
	if q.GetSourceSnapshot() != "s1" {
		return nil, status.Error(codes.NotFound, "no such snapshot")
	}
	r, ok := m.vols[q.VolumeId]
	switch {
	case ok && r.req != q.CreateRequestId:
		return nil, status.Error(codes.AlreadyExists, "create volume: vol-r is bound to another restore request")
	case ok && r.deleted: // as the master answers a deleting target
		return nil, status.Error(codes.FailedPrecondition, "restore target: "+layout.ErrVolumeDeleting.Error())
	case !ok:
		r = &restoreRec{source: q.SourceVolume, snap: q.SourceSnapshot, req: q.CreateRequestId}
		m.vols[q.VolumeId] = r
		id, err := layout.NewVolumeID()
		if err != nil {
			return nil, status.Error(codes.Internal, err.Error())
		}
		m.ids[q.VolumeId] = id
	}
	fail := m.failNext
	if fail == "create-half" { // journaled not-ready; the store is never made
		m.failNext = ""
		return nil, status.Error(codes.Unavailable, "master lost")
	}
	if fail == "create-badlayout" { // a store-ready answer without a valid layout id
		m.failNext = ""
		a := m.answer(q.VolumeId, r)
		a.StoreReady, a.LayoutId = true, "not-a-layout-id"
		return a, nil
	}
	if fail == "create-notready" { // answered, but the record is not ready yet
		m.failNext = ""
		return m.answer(q.VolumeId, r), nil
	}
	if !r.ready {
		// The store and the dependent: the catalog's own restore. A tombstoned
		// or existing target is the catalog's refusal.
		if _, err := m.cat.Restore(ctx, m.src, "s1", chunkstore.VolumeRef{Name: q.VolumeId, ID: m.ids[q.VolumeId]}); err != nil {
			if errors.Is(err, layout.ErrExists) || errors.Is(err, layout.ErrVolumeDeleting) {
				return nil, status.Error(codes.FailedPrecondition, "restore target: "+err.Error()) // the master's mapping
			}
			return nil, status.Error(codes.Internal, err.Error())
		}
		r.ready = true
	}
	if fail == "create-lost" {
		m.failNext = ""
		return nil, status.Error(codes.Unavailable, "reply lost")
	}
	return m.answer(q.VolumeId, r), nil
}

func (m *restoreMaster) answer(name string, r *restoreRec) *control.CreateVolumeResponse {
	id, ok := m.ids[name]
	lid := "aabbccddeeff00112233445566778899"
	if ok {
		lid = id.String()
	}
	return &control.CreateVolumeResponse{VolumeId: name, SizeBytes: 1 << 30, ReplicationFactor: 1, LayoutId: lid, BlockSize: 4096, StoreReady: r.ready,
		SourceVolume: r.source, SourceSnapshot: r.snap, CreateRequestId: r.req}
}

func (m *restoreMaster) GetVolume(_ context.Context, q *control.GetLifecycleVolumeRequest) (*control.CreateVolumeResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if q.VolumeId == "vol-a" {
		return &control.CreateVolumeResponse{VolumeId: "vol-a", SizeBytes: 1 << 30, LayoutId: m.src.ID.String(), StoreReady: true}, nil
	}
	r, ok := m.vols[q.VolumeId]
	if !ok {
		return nil, status.Error(codes.NotFound, "no such volume")
	}
	return m.answer(q.VolumeId, r), nil
}

// ReserveVolumeDeletion and CheckVolumeNoLiveLease are the delete's master
// authority (ops chunk volume-delete): the reservation marks the record
// deleting for good.
func (m *restoreMaster) ReserveVolumeDeletion(_ context.Context, q *control.MarkVolumeDeletingRequest) (*control.MarkVolumeDeletingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.reserves++
	r, ok := m.vols[q.GetVolumeId()]
	if !ok {
		return nil, status.Error(codes.NotFound, "volume not found")
	}
	r.deleted = true
	return &control.MarkVolumeDeletingResponse{}, nil
}

func (m *restoreMaster) CheckVolumeNoLiveLease(_ context.Context, q *control.MarkVolumeDeletingRequest) (*control.MarkVolumeDeletingResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.published[q.GetVolumeId()] {
		return nil, status.Error(codes.FailedPrecondition, "a live authority line")
	}
	return &control.MarkVolumeDeletingResponse{}, nil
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
	if m.failNext == "bind-canceled" || m.failNext == "bind-unauthenticated" {
		code := map[string]codes.Code{"bind-canceled": codes.Canceled, "bind-unauthenticated": codes.Unauthenticated}[m.failNext]
		m.failNext = ""
		return nil, status.Error(code, "the step ended before blockmaster answered")
	}
	m.binds++
	m.bound[q.VolumeId] = q
	return q, nil
}

func (m *restoreMaster) PlaceWorkspace(_ context.Context, q *control.WorkspacePlacement) (*control.WorkspaceEmpty, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.places++
	if strings.HasPrefix(m.failNext, "publish-race") { // the line is published just before this placement lands
		rep := q.ReplicaId
		if m.failNext == "publish-race-other" {
			rep = "r1"
		}
		m.statusErr = m.failNext == "publish-race-reread-fails"
		m.failNext = ""
		m.placed[q.VolumeId], m.placedHost[q.VolumeId], m.published[q.VolumeId] = rep, q.ServerId, true
	}
	if m.published[q.VolumeId] { // RecordWorkspacePlacement once a line exists
		return nil, status.Error(codes.FailedPrecondition, "workspace placement: volume already assigned; use move")
	}
	if rep, ok := m.placed[q.VolumeId]; ok && rep != q.ReplicaId {
		return nil, status.Error(codes.FailedPrecondition, "placement differs from the recorded one")
	}
	m.placed[q.VolumeId], m.placedHost[q.VolumeId] = q.ReplicaId, q.ServerId
	if m.failNext == "place-lost" {
		m.failNext = ""
		return nil, status.Error(codes.Unavailable, "reply lost")
	}
	return &control.WorkspaceEmpty{}, nil
}

func (m *restoreMaster) QueryWorkspace(_ context.Context, q *control.WorkspaceVolume) (*control.WorkspaceStatus, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	// No holder renews here, so no lease is granted. The modern owner
	// observation distinguishes pre-publication from the committed target.
	out := &control.WorkspaceStatus{NeverPublished: !m.published[q.GetVolumeId()]}
	if m.published[q.GetVolumeId()] {
		if host := m.placedHost[q.GetVolumeId()]; host != "" {
			out.CurrentHolder = &control.WorkspaceIdentity{VolumeId: q.GetVolumeId(), ServerId: host, ReplicaId: m.placed[q.GetVolumeId()], Epoch: 1}
		} else {
			out.OwnerUnreadable = true
		}
	}
	if b, ok := m.bound[q.GetVolumeId()]; ok {
		out.Bindings = append(out.Bindings, b)
	}
	return out, nil
}

// QueryVolumeStatus is the publisher's line: present once published,
// whether or not a lease was granted on it.
func (m *restoreMaster) QueryVolumeStatus(_ context.Context, q *control.StatusRequest) (*control.StatusResponse, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.statusErr {
		m.statusErr = false
		return nil, status.Error(codes.Unavailable, "master unavailable")
	}
	out := &control.StatusResponse{VolumeId: q.GetVolumeId()}
	if m.published[q.GetVolumeId()] {
		out.ReplicaId, out.Epoch, out.Assigned = m.placed[q.GetVolumeId()], 1, true
	}
	return out, nil
}

func serveRestoreMaster(t *testing.T, options ...grpc.ServerOption) (*restoreMaster, string) {
	t.Helper()
	for _, key := range []string{"SW_BLOCK_TLS_CERT", "SW_BLOCK_TLS_KEY", "SW_BLOCK_TLS_CA"} {
		t.Setenv(key, "")
	}
	store := newMemChunkStore()
	cat, err := chunkstore.NewBCatalog(store, store, defaultChunkPathCLI)
	if err != nil {
		t.Fatal(err)
	}
	prev := dialChunkFiler
	assumeSingleFilerFixture(t)
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return store, func() error { return nil }, nil
	}
	t.Cleanup(func() { dialChunkFiler = prev })
	m := &restoreMaster{vols: map[string]*restoreRec{}, ids: map[string]layout.VolumeID{}, cat: cat, src: cliVolume(t, store, "vol-a", "s1"),
		bound: map[string]*control.WorkspaceBinding{}, placed: map[string]string{}, placedHost: map[string]string{}, published: map[string]bool{}}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer(options...)
	control.RegisterLifecycleServiceServer(server, m)
	control.RegisterWorkspaceServiceServer(server, m)
	control.RegisterEvidenceServiceServer(server, m)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)
	return m, lis.Addr().String()
}

// recordChunkSteps runs the production ops chunk volume-delete and release
// (against the catalog serveRestoreMaster dials), recording each call and
// its exit with the unit's state at that moment.
func recordChunkSteps(t *testing.T, h *fakeHost, order *[]string) {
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
	runOpsVolumeDelete = func(args []string, stdout, stderr io.Writer) int {
		u := unit()
		code := chunkVolumeDelete(args, stdout, stderr)
		*order = append(*order, fmt.Sprintf("delete %s req=%s unit=%s exit=%d", flagOf(args, "--volume"), flagOf(args, "--request-id"), u, code))
		return code
	}
	runOpsRelease = func(args []string, stdout, stderr io.Writer) int {
		u := unit()
		code := chunkRelease(args, stdout, stderr)
		*order = append(*order, fmt.Sprintf("release %s %s unit=%s exit=%d", flagOf(args, "--source"), flagOf(args, "--target"), u, code))
		return code
	}
}

// dependentsOf is the catalog's list of restore targets of vol-a's s1.
func dependentsOf(t *testing.T, m *restoreMaster) []string {
	t.Helper()
	h, ok, err := m.cat.ReadHead(context.Background(), m.src)
	if err != nil || !ok {
		t.Fatalf("source HEAD: %v %v", ok, err)
	}
	var out []string
	for _, d := range h.Snapshots["s1"].Dependents {
		out = append(out, d.Target)
	}
	return out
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
	o, err := parseVolumeBackup(args, &errb)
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

const abortCmd = "sudo /usr/local/bin/sw-block volume restore vol-a --snapshot s1 --as vol-r --abort"

func restoreSetup(t *testing.T, options ...grpc.ServerOption) (*fakeHost, verbEnv, *restoreMaster, *[]string) {
	h := newFakeHost(t)
	h.name = "vol-r"
	env := h.env(t)
	base := env.Systemctl
	m, master := serveRestoreMaster(t, options...)
	// Restore owns a separate RPC master; the source lease fixture is r3,
	// while the restore target is r9. Start must query the target master.
	oldQuery := releaseQuery
	releaseQuery = workspaceQuery
	t.Cleanup(func() { releaseQuery = oldQuery })
	// The holder starting publishes the volume's authority line; its stop
	// ends it (the test stands the lease's expiry in for the real wait).
	line := func(on bool) {
		m.mu.Lock()
		m.published["vol-r"] = on
		m.mu.Unlock()
	}
	env.Systemctl = func(ctx context.Context, a ...string) (string, error) {
		if a[0] == "disable" && len(a) > 1 && a[1] == "--now" {
			_, _ = base(ctx, "stop", a[2])
			line(false)
		}
		out, err := base(ctx, a...)
		if a[0] == "enable" && err == nil {
			line(true)
		}
		if a[0] == "stop" {
			line(false)
		}
		return out, err
	}
	sourceEnv(t, env, master, h.addr(), true)
	order := &[]string{}
	recordChunkSteps(t, h, order)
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
	// No generated default: without --name the command refuses before
	// any request (a name it chose would be lost with its terminal).
	if code, _, errs := runBackup(env, "vol-a"); code != 2 || !strings.Contains(errs, "--name is required") || sh.postCount() != 0 {
		t.Fatalf("no --name: %d %s (posts %d)", code, errs, sh.postCount())
	}
	code, out, errs := runBackup(env, "vol-a", "--name", "backup-20261128T230000Z")
	if code != 0 || !strings.Contains(out, "snapshot backup-20261128T230000Z of vol-a") || !strings.Contains(out, "sudo /usr/local/bin/sw-block volume restore vol-a --snapshot backup-20261128T230000Z --as <new>") {
		t.Fatalf("backup: %d\n%s\n%s", code, out, errs)
	}
	if got := sh.label("backup-20261128T230000Z"); got != backupTag(derivedID("backup", "vol-a", "backup-20261128T230000Z")) {
		t.Fatalf("request id %q is not derived from the volume and the name", got)
	}
	code, out, _ = runBackup(env, "vol-a", "--name", "backup-20261128T230000Z")
	if code != 0 || !strings.Contains(out, "snapshot backup-20261128T230000Z of vol-a") || sh.count() != 1 {
		t.Fatalf("rerun: %d %s (snapshots %d)", code, out, sh.count())
	}
}

// Interrupted before the snapshot, or with the snapshot taken and its
// answer lost or unknown: the failure names the same command; running it
// completes with exactly one snapshot.
func TestVolumeBackupInterruptedResumesWithTheSameCommand(t *testing.T) {
	for _, c := range []string{"step", "lost", "unknown", "refuse"} {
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
				sh.setMode(c)
			}
			code, _, errs := runBackup(env, "vol-a", "--name", "nightly")
			wantCode := 1
			if c == "lost" || c == "unknown" {
				wantCode = 3
			}
			if c == "refuse" {
				wantCode = 2
			}
			if code != wantCode || !strings.Contains(errs, "run the same command") || !strings.Contains(errs, "sudo /usr/local/bin/sw-block volume backup vol-a --name nightly") || !strings.Contains(errs, "can upload everything again") {
				t.Fatalf("interrupted backup: %d %s", code, errs)
			}
			env.Step = nil
			sh.setMode("")
			if code, _, errs := runBackup(env, "vol-a", "--name", "nightly"); code != 0 || sh.count() != 1 {
				t.Fatalf("rerun: %d %s (snapshots %d)", code, errs, sh.count())
			}
		})
	}
}

// An answer missing a fact backup reports (head generation, cut LSN, time)
// is an unknown outcome, never printed as zero; the same command then
// completes with the one snapshot.
func TestVolumeBackupIncompleteAnswerIsUnknown(t *testing.T) {
	for _, f := range []string{"headGen", "cutLSN", "createdNs"} {
		t.Run(f, func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			sh := newSnapHolder(t)
			sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
			sh.setMode("missing-" + f)
			code, out, errs := runBackup(env, "vol-a", "--name", "n1")
			if code != 3 || !strings.Contains(errs, "outcome is unknown") || strings.Contains(out, "head generation") {
				t.Fatalf("missing %s: %d %s %s", f, code, out, errs)
			}
			sh.setMode("")
			if code, out, errs := runBackup(env, "vol-a", "--name", "n1"); code != 0 || !strings.Contains(out, "cut LSN 42") || sh.count() != 1 {
				t.Fatalf("rerun: %d %s %s", code, out, errs)
			}
		})
	}
}

func TestVolumeBackupRefusals(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	sh := newSnapHolder(t)
	if code, _, errs := runBackup(env, "vol-a", "--name", "n1"); code != 2 || !strings.Contains(errs, "was vol-a started") {
		t.Fatalf("unknown volume: %d %s", code, errs)
	}
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), false)
	if code, _, errs := runBackup(env, "vol-a", "--name", "n1"); code != 2 || !strings.Contains(errs, "is walstore") || sh.postCount() != 0 {
		t.Fatalf("walstore: %d %s", code, errs)
	}
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
	sh.setMode("refuse")
	if code, _, errs := runBackup(env, "vol-a", "--name", "n1"); code != 2 || !strings.Contains(errs, "not_primary") {
		t.Fatalf("refused: %d %s", code, errs)
	}
	sh.setMode("")
	// The holder answers an existing name with the snapshot already there:
	// one another backup took (another label) or one taken without a label
	// (ops chunk snapshot, the schedule) is refused, never reported as ours.
	sh.put("taken", "someone-else")
	sh.put("plain", "")
	for _, name := range []string{"plain"} {
		if code, _, errs := runBackup(env, "vol-a", "--name", name); code != 2 || !strings.Contains(errs, "snapshot_name_taken") || !strings.Contains(errs, "choose a new snapshot name") || strings.Contains(errs, "run the same command") {
			t.Fatalf("name %s without our label: %d %s", name, code, errs)
		}
	}
	if code, _, errs := runBackup(env, "vol-a", "--name", "taken"); code != 2 || !strings.Contains(errs, "snapshot_name_taken") {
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
	h.lease.set(func(source *fakeLeaseMaster) {
		source.queryErr = errors.New("source lease fixture must not answer for the restore target")
	})
	code, out, errs := runRestore(env, restoreArgs(h)...)
	if code != 0 || !strings.Contains(out, "vol-r holds vol-a's snapshot s1") || !strings.Contains(out, "nvme connect") || !strings.Contains(out, "first start: no published authority line") {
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
		"SWB_SERVER_ID": src["SWB_SERVER_ID"], "SWB_REPLICA_ID": "r9", "SWB_VOLUME_EXTRA_ARGS": "--layout-id " + m.ids["vol-r"].String()} {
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
				wantExit := 1
				if r.step == "restore" || r.step == "place" || r.fail != "" {
					wantExit = 3
				}
				if code != wantExit || !strings.Contains(errs, "to finish, run the same command: sudo /usr/local/bin/sw-block volume restore vol-a --snapshot s1 --as vol-r") ||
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
				// The catalog's facts: the source snapshot no longer lists the
				// target as a dependent.
				if deps := dependentsOf(t, m); len(deps) != 0 {
					t.Fatalf("the source snapshot still lists dependents %v after the abort (%v)", deps, *order)
				}
				for _, o := range *order {
					if strings.Contains(o, "unit=active") {
						t.Fatalf("delete or release while the unit could serve: %v", *order)
					}
				}
				released := false
				for _, o := range *order {
					released = released || (strings.HasPrefix(o, "release ") && strings.HasSuffix(o, "exit=0"))
				}
				if rec.ready == released || (rec.ready && !rec.deleted) {
					t.Fatalf("a target with HEAD goes through volume-delete (the master reserves it), one without through release: ready=%v deleted=%v %v", rec.ready, rec.deleted, *order)
				}
				if !rec.ready && !strings.Contains(firstAbortOut, "the master keeps its not-ready restore record") {
					t.Fatalf("the release path must say what the master keeps: %s", firstAbortOut)
				}
				if rec.ready && strings.Contains(firstAbortOut, "not-ready restore record") {
					t.Fatalf("a deleted target is not a kept not-ready record: %s", firstAbortOut)
				}
				// After an abort the name is never created again: the master
				// refuses the deleting target, and the catalog's tombstone
				// refuses a target that never had HEAD (FailedPrecondition).
				if code, _, errs := runRestore(env, restoreArgs(h)...); code != 1 || !strings.Contains(errs, "not_admitted") || !strings.Contains(errs, "restore target:") {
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

// A restore takes the source's SeaweedFS TLS files, loaded before anything
// is created, into the new volume's settings; its --abort reaches the store
// with them, not with the caller's environment (which sudo drops).
func TestVolumeRestoreCarriesTheSourcesTLSFiles(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	ca := authtest.NewCA(t, "seaweedfs-ca")
	dir := t.TempDir()
	caPath := ca.WriteCA(t, dir)
	cert, key := ca.Issue(t, "s7", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	src, err := readEnvFile(filepath.Join(env.EtcDir, "vol-a.env"))
	if err != nil {
		t.Fatal(err)
	}
	writeSource := func(tls link.TLSFiles) {
		v := testSpecs()["walstore-chunk"]
		v.Master, v.StatusAddr, v.ChunkTLS = src["SWB_MASTER_ADDR"], src["SWB_STATUS_ADDR"], tls
		if err := os.WriteFile(filepath.Join(env.EtcDir, "vol-a.env"), []byte(renderEnv("# test\n", v.env())), 0o640); err != nil {
			t.Fatal(err)
		}
	}
	writeSource(link.TLSFiles{Cert: cert, Key: key, CA: filepath.Join(dir, "missing")})
	if code, _, errs := runRestore(env, restoreArgs(h)...); code == 0 || !strings.Contains(errs, "SeaweedFS TLS files") || m.creates != 0 {
		t.Fatalf("a source whose TLS file is gone: %d %s (creates %d); want a refusal before the master is asked", code, errs, m.creates)
	}
	want := link.TLSFiles{Cert: cert, Key: key, CA: caPath}
	writeSource(want)
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 0 {
		t.Fatalf("restore: %d %s", code, errs)
	}
	e, err := readEnvFile(filepath.Join(env.EtcDir, "vol-r.env"))
	if err != nil || settingsChunkTLS(e) != want {
		t.Fatalf("vol-r's settings name TLS files %+v (%v); want the source's %+v", settingsChunkTLS(e), err, want)
	}

	t.Setenv(envChunkTLSCert, "/env/c.pem")
	t.Setenv(envChunkTLSKey, "/env/k.pem")
	t.Setenv(envChunkTLSCA, "/env/ca.pem")
	inner := dialChunkFiler
	t.Cleanup(func() { dialChunkFiler = inner })
	var got []link.TLSFiles
	dialChunkFiler = func(addr string, tls link.TLSFiles) (chunkstore.Filer, func() error, error) {
		got = append(got, tls)
		return inner(addr, tls)
	}
	if code, _, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort"); code != 0 {
		t.Fatalf("abort: %d %s", code, errs)
	}
	if len(got) == 0 {
		t.Fatal("the abort did not dial the store")
	}
	for _, tls := range got {
		if tls != want {
			t.Fatalf("the abort dialed with %+v; want the source's %+v", tls, want)
		}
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
		wantExit := 2
		if c.name == "missing snapshot" {
			wantExit = 1
		}
		if code, _, errs := runRestore(env, c.args...); code != wantExit || !strings.Contains(errs, c.want) {
			t.Errorf("%s: %d %s", c.name, code, errs)
		}
	}
	// A source that is itself a restore target: the master's typed reason.
	sourceT := filepath.Join(env.EtcDir, "vol-t.env")
	if raw, err := os.ReadFile(filepath.Join(env.EtcDir, "vol-a.env")); err != nil || os.WriteFile(sourceT, raw, 0o640) != nil {
		t.Fatal(err)
	}
	if code, _, errs := runRestore(env, append([]string{"vol-t"}, restoreArgs(h)[1:]...)...); code != 1 || !strings.Contains(errs, "restore_source_not_own") {
		t.Errorf("restore target as source: %d %s", code, errs)
	}
	m.vols["vol-r"] = &restoreRec{source: "vol-a", snap: "s1", req: "another", ready: true}
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 1 || !strings.Contains(errs, "target_exists") {
		t.Errorf("target of another request: %d %s", code, errs)
	}
	delete(m.vols, "vol-r")
	sourceEnv(t, env, "127.0.0.1:1", h.addr(), false)
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 2 || !strings.Contains(errs, "is walstore") {
		t.Errorf("walstore source: %d %s", code, errs)
	}
	if m.creates != 3 {
		t.Errorf("creates %d: refusals before the master must not reach it", m.creates)
	}
}

// A placement the master refuses leaves the target unplaced; the failure
// names the abort command.
func TestVolumeRestoreRefusedPlacementNamesTheAbort(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	m.failNext = "bind-refuse"
	if code, _, errs := runRestore(env, restoreArgs(h)...); code != 1 || !strings.Contains(errs, "to undo it: "+abortCmd) {
		t.Fatalf("refused placement: %d %s", code, errs)
	}
	if h.called("enable") != 0 {
		t.Fatal("started after a refused placement")
	}
}

// A step interrupted (Ctrl-C) or failed here before blockmaster answered
// leaves the restore finishable: the failure names both ways, the same
// command first and the irreversible abort second, never "refused".
func TestVolumeRestoreInterruptedPlacementNamesBothWays(t *testing.T) {
	for _, fail := range []string{"bind-canceled", "bind-unauthenticated"} {
		h, env, m, _ := restoreSetup(t)
		m.failNext = fail
		code, _, errs := runRestore(env, restoreArgs(h)...)
		if code == 0 || strings.Contains(errs, "refused") || !strings.Contains(errs, "to finish, run the same command: ") || !strings.Contains(errs, "to undo it: "+abortCmd) {
			t.Fatalf("%s: %d %s; want both ways and no refusal", fail, code, errs)
		}
		if h.called("enable") != 0 {
			t.Fatalf("%s: started after an interrupted placement", fail)
		}
	}
}

// Ctrl-C after the restore-create succeeded but before the binding call goes
// out, or a local failure at the connect step (a credential file it cannot
// load), leaves the restore finishable: both ways, no refusal.
func TestVolumeRestoreCtrlCAtPlacementNamesBothWays(t *testing.T) {
	orig := workspaceBindPlace
	t.Cleanup(func() { workspaceBindPlace = orig })
	for _, c := range []struct {
		name string
		hook func(cancel context.CancelFunc) func(context.Context, string, *control.WorkspaceBinding, string) (string, error)
	}{
		{"ctrl-c before the binding call", func(cancel context.CancelFunc) func(context.Context, string, *control.WorkspaceBinding, string) (string, error) {
			return func(ctx context.Context, master string, b *control.WorkspaceBinding, replica string) (string, error) {
				cancel()
				return orig(ctx, master, b, replica)
			}
		}},
		{"local connect failure", func(context.CancelFunc) func(context.Context, string, *control.WorkspaceBinding, string) (string, error) {
			return func(context.Context, string, *control.WorkspaceBinding, string) (string, error) {
				return "connect", errors.New("load the client certificate: open /etc/sw-block/tls/client.key: no such file or directory")
			}
		}},
	} {
		h, env, _, _ := restoreSetup(t)
		ctx, cancel := context.WithCancel(context.Background())
		workspaceBindPlace = c.hook(cancel)
		var out, errb bytes.Buffer
		o, err := parseVolumeRestore(restoreArgs(h), &errb)
		if err != nil {
			t.Fatal(err)
		}
		code := volumeRestore(ctx, env, o, restoreArgs(h), &out, &errb)
		cancel()
		errs := errb.String()
		if code == 0 || strings.Contains(errs, "refused") || !strings.Contains(errs, "to finish, run the same command: ") || !strings.Contains(errs, "to undo it: "+abortCmd) {
			t.Fatalf("%s: %d %s; want both ways and no refusal", c.name, code, errs)
		}
	}
}

// --abort acts only on this restore's own target: a volume the master
// records for another source, snapshot or request, or a plain volume, is
// refused before anything changes (no systemctl, settings kept, no delete
// or release).
func TestVolumeRestoreAbortRefusesAForeignTarget(t *testing.T) {
	derived := derivedID("restore", "vol-r", "vol-a", "s1")
	for _, c := range []struct {
		name string
		rec  restoreRec
		want string
	}{
		// A plain volume, or any target read from a blockmaster before
		// v1.0.1 (no tuple reported): unknown, never a match.
		{"no tuple (plain volume or v1.0.0 master)", restoreRec{ready: true}, "carries no restore tuple"},
		{"other source", restoreRec{source: "vol-b", snap: "s1", req: derived, ready: true}, "is not the target of this restore"},
		{"other snapshot", restoreRec{source: "vol-a", snap: "s2", req: derived, ready: true}, "is not the target of this restore"},
		{"other request", restoreRec{source: "vol-a", snap: "s1", req: "restore-someone-else", ready: true}, "is not the target of this restore"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, env, m, order := restoreSetup(t)
			rec := c.rec
			m.vols["vol-r"] = &rec
			settings := filepath.Join(env.EtcDir, "vol-r.env")
			if err := os.WriteFile(settings, []byte("# another volume's settings\n"), 0o640); err != nil {
				t.Fatal(err)
			}
			h.mu.Lock()
			h.unit = "active"
			h.mu.Unlock()
			code, _, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort")
			if code != 2 || !strings.Contains(errs, c.want) || !strings.Contains(errs, "nothing was changed") {
				t.Fatalf("foreign target: %d %s", code, errs)
			}
			if n := len(h.calls); n != 0 {
				t.Fatalf("systemctl called %d times: %v", n, h.calls)
			}
			if _, err := os.Stat(settings); err != nil {
				t.Fatalf("settings removed: %v", err)
			}
			if len(*order) != 0 || m.vols["vol-r"].deleted || m.reserves != 0 {
				t.Fatalf("deleted or released a foreign target: %v %+v", *order, rec)
			}
		})
	}
}

// An abort interrupted before any of its steps is finished by running it
// again: the dependent goes, the settings go, and an interrupt before the
// verify changes nothing.
func TestVolumeRestoreAbortInterruptedAtEveryStepCompletes(t *testing.T) {
	for _, step := range []string{"verify", "unit", "settings", "delete"} {
		t.Run(step, func(t *testing.T) {
			h, env, m, order := restoreSetup(t)
			if code, _, errs := runRestore(env, restoreArgs(h)...); code != 0 {
				t.Fatal(errs)
			}
			env.Step = func(name string) error {
				if name == step {
					return errors.New("interrupted")
				}
				return nil
			}
			code, _, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort")
			if code != 1 || !strings.Contains(errs, "run it again: "+abortCmd) {
				t.Fatalf("interrupted abort: %d %s", code, errs)
			}
			if step == "verify" && (h.called("disable") != 0 || len(*order) != 0) {
				t.Fatalf("an abort interrupted before its verify changed something: %v %v", h.calls, *order)
			}
			env.Step = nil
			if code, out, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort"); code != 0 {
				t.Fatalf("abort re-run: %d %s %s", code, out, errs)
			}
			if deps := dependentsOf(t, m); len(deps) != 0 || !m.vols["vol-r"].deleted {
				t.Fatalf("after the re-run: dependents %v, record %+v", deps, m.vols["vol-r"])
			}
			if _, err := os.Stat(filepath.Join(env.EtcDir, "vol-r.env")); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("settings left: %v", err)
			}
		})
	}
}

// A restore whose target's authority line belongs to another replica, or
// lacks this server's binding, refuses at the placement and starts
// nothing; the refusal names the abort.
func TestVolumeRestorePlacementOfAnotherLineRefuses(t *testing.T) {
	for _, c := range []struct {
		name    string
		replica string
		binding *control.WorkspaceBinding
		want    string
	}{
		{"another replica", "r1", &control.WorkspaceBinding{VolumeId: "vol-r", ServerId: "s7", DataAddr: "10.0.0.7:9301", CtrlAddr: "10.0.0.7:9302"}, `authority line is replica "r1"`},
		{"another binding", "r9", &control.WorkspaceBinding{VolumeId: "vol-r", ServerId: "s8", DataAddr: "10.0.0.8:9301", CtrlAddr: "10.0.0.8:9302"}, "no live binding for server s7"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, env, m, _ := restoreSetup(t)
			m.mu.Lock()
			m.placed["vol-r"], m.bound["vol-r"], m.published["vol-r"] = c.replica, c.binding, true
			m.mu.Unlock()
			code, _, errs := runRestore(env, restoreArgs(h)...)
			if code != 2 || !strings.Contains(errs, c.want) || !strings.Contains(errs, "to undo it: "+abortCmd) {
				t.Fatalf("%s: %d %s", c.name, code, errs)
			}
			if h.called("enable") != 0 || m.places != 0 {
				t.Fatalf("placed or started over another line: places %d", m.places)
			}
		})
	}
}

// The line published between the placement read and the placement: the
// master refuses the placement as already assigned; this exact placement
// counts as done and the restore starts, another replica's refuses.
func TestVolumeRestorePublicationDuringThePlacement(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	m.failNext = "publish-race"
	code, out, errs := runRestore(env, restoreArgs(h)...)
	if code != 0 || !strings.Contains(out, "published while placing") || h.called("enable") == 0 {
		t.Fatalf("own publication during the placement: %d %s %s", code, out, errs)
	}
	h2, env2, m2, _ := restoreSetup(t)
	m2.failNext = "publish-race-other"
	code, _, errs = runRestore(env2, restoreArgs(h2)...)
	if code != 2 || !strings.Contains(errs, `authority line is replica "r1"`) || h2.called("enable") != 0 {
		t.Fatalf("another replica's publication during the placement: %d %s", code, errs)
	}
	// The re-read after the refusal fails: the outcome is unknown (the line
	// may be published), never "not placed"; the same command then converges.
	h3, env3, m3, _ := restoreSetup(t)
	m3.failNext = "publish-race-reread-fails"
	code, _, errs = runRestore(env3, restoreArgs(h3)...)
	if code != 3 || !strings.Contains(errs, "outcome is unknown") || strings.Contains(errs, "not placed") || !strings.Contains(errs, "to finish, run the same command") {
		t.Fatalf("failed re-read: %d %s", code, errs)
	}
	if code, _, errs := runRestore(env3, restoreArgs(h3)...); code != 0 {
		t.Fatalf("re-run after the failed re-read: %d %s", code, errs)
	}
}

// --abort leaves another installation of the same name on this host alone:
// settings naming another master or layout, or a running unit with no
// settings, refuse before any change (no systemctl, settings kept, no
// delete or release), even though the master's record is this restore's.
func TestVolumeRestoreAbortRefusesAnotherLocalInstallation(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings func(master, layoutID string) string // "" = no settings file
		unit     string
		want     string
	}{
		{"another master", func(_, id string) string {
			return "SWB_VOLUME_ID=vol-r\nSWB_MASTER_ADDR=10.9.9.9:9180\nSWB_VOLUME_EXTRA_ARGS=\"--layout-id " + id + "\"\n"
		}, "active", "is another installation"},
		{"another layout", func(master, _ string) string {
			return "SWB_VOLUME_ID=vol-r\nSWB_MASTER_ADDR=" + master + "\nSWB_VOLUME_EXTRA_ARGS=\"--layout-id ffffffffffffffffffffffffffffffff\"\n"
		}, "active", "is another installation"},
		// The unit passes the extra arguments after its own flags: a second
		// layout id, or a --master there, overrides the nominal settings.
		{"layout id followed by another", func(master, id string) string {
			return "SWB_VOLUME_ID=vol-r\nSWB_MASTER_ADDR=" + master + "\nSWB_VOLUME_EXTRA_ARGS=\"--layout-id " + id + " --layout-id ffffffffffffffffffffffffffffffff\"\n"
		}, "active", "is another installation"},
		{"master override in the extra arguments", func(master, id string) string {
			return "SWB_VOLUME_ID=vol-r\nSWB_MASTER_ADDR=" + master + "\nSWB_VOLUME_EXTRA_ARGS=\"--layout-id " + id + " --master 10.9.9.9:9180\"\n"
		}, "active", "is another installation"},
		{"master override after TLS files", func(master, id string) string {
			return "SWB_VOLUME_ID=vol-r\nSWB_MASTER_ADDR=" + master + "\nSWB_VOLUME_EXTRA_ARGS=\"--layout-id " + id + " --chunk-tls-cert /c --chunk-tls-key /k --chunk-ca /ca --master 10.9.9.9:9180\"\n"
		}, "active", "is another installation"},
		{"running unit, no settings", nil, "active", "has no settings, so it cannot be confirmed"},
	} {
		t.Run(c.name, func(t *testing.T) {
			h, env, m, order := restoreSetup(t)
			if code, _, errs := runRestore(env, restoreArgs(h)...); code != 0 {
				t.Fatal(errs)
			}
			src, _ := readEnvFile(filepath.Join(env.EtcDir, "vol-a.env"))
			settings := filepath.Join(env.EtcDir, "vol-r.env")
			if c.settings == nil {
				_ = os.Remove(settings)
			} else if err := os.WriteFile(settings, []byte(c.settings(src["SWB_MASTER_ADDR"], m.ids["vol-r"].String())), 0o640); err != nil {
				t.Fatal(err)
			}
			h.mu.Lock()
			h.unit, h.calls = c.unit, nil
			h.mu.Unlock()
			code, _, errs := runRestore(env, "vol-a", "--snapshot", "s1", "--as", "vol-r", "--abort")
			if code != 2 || !strings.Contains(errs, c.want) || !strings.Contains(errs, "nothing was changed") {
				t.Fatalf("%s: %d %s", c.name, code, errs)
			}
			if h.called("disable") != 0 || h.called("stop") != 0 || len(*order) != 0 || m.reserves != 0 {
				t.Fatalf("changed another installation: systemctl %v, chunk steps %v", h.calls, *order)
			}
			if c.settings != nil {
				if _, err := os.Stat(settings); err != nil {
					t.Fatalf("removed another installation's settings: %v", err)
				}
			}
		})
	}
}

// A restore answer without a valid layout id is an unknown outcome:
// nothing is placed or started, and the message names both commands.
func TestVolumeRestoreRefusesAMalformedLayoutAnswer(t *testing.T) {
	h, env, m, _ := restoreSetup(t)
	m.failNext = "create-badlayout"
	code, _, errs := runRestore(env, restoreArgs(h)...)
	if code != 3 || !strings.Contains(errs, "no valid layout id") || !strings.Contains(errs, "to undo it: "+abortCmd) {
		t.Fatalf("malformed layout answer: %d %s", code, errs)
	}
	if m.binds != 0 || h.called("enable") != 0 {
		t.Fatalf("placed or started on a malformed layout id (binds %d)", m.binds)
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

// The backup asks for the asynchronous snapshot operation (F05) and waits
// on its handle while it runs: one POST, the handle read until it ends, and
// the snapshot reported as on the synchronous path.
func TestVolumeBackupWaitsOnTheSnapshotOperation(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	env.Poll = 10 * time.Millisecond
	sh := newSnapHolder(t)
	sh.setMode("async")
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
	code, out, errs := runBackup(env, "vol-a", "--name", "backup-async")
	if code != 0 || !strings.Contains(out, "snapshot backup-async of vol-a") || sh.postCount() != 1 || sh.readCount() != 3 {
		t.Fatalf("async backup: %d\n%s\n%s (posts %d, reads %d)", code, out, errs, sh.postCount(), sh.readCount())
	}
}

// An operation that ends without a snapshot (stalled) is an unknown outcome
// that names the same command; nothing is reported as taken.
func TestVolumeBackupStalledOperationIsUnknown(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	env.Poll = 10 * time.Millisecond
	sh := newSnapHolder(t)
	sh.setMode("async-stalled")
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
	code, out, errs := runBackup(env, "vol-a", "--name", "backup-async")
	if code == 0 || !strings.Contains(errs, "unknown") || !strings.Contains(errs, "stalled") || strings.Contains(out, "snapshot backup-async of vol-a") {
		t.Fatalf("stalled operation: %d\n%s\n%s", code, out, errs)
	}
}

// A holder that answers synchronously, without a snapshot operation, is
// older than this release: the backup reports an unknown outcome naming the
// upgrade, and never reports the snapshot as taken.
func TestVolumeBackupSynchronousHolderIsUnsupported(t *testing.T) {
	h := newFakeHost(t)
	env := h.env(t)
	sh := newSnapHolder(t)
	sh.setMode("sync")
	sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
	code, out, errs := runBackup(env, "vol-a", "--name", "backup-sync")
	if code == 0 || !strings.Contains(errs, "upgrade it") || strings.Contains(out, "snapshot backup-sync of vol-a") {
		t.Fatalf("synchronous holder: %d %s %s", code, out, errs)
	}
}

// A backup reads only its admitted operation: a lost handle, reads that stay
// unreadable past the silence bound, and another operation's status all end
// the wait with an unknown outcome, after one admission and with nothing
// reported as taken or refused.
func TestVolumeBackupOperationHandleLostSilentOrForeignIsUnknown(t *testing.T) {
	prev := volumeCutSlack
	volumeCutSlack = 50 * time.Millisecond
	t.Cleanup(func() { volumeCutSlack = prev })
	for _, c := range []struct{ mode, want string }{
		{"async-gone", "no longer knows"},
		{"async-silent", "could not be read"},
		{"async-foreign", "another operation"},
		{"async-incarnation", "another operation"},
		{"async-no-target", "does not identify"},
		{"async-contradictory", "does not identify"},
	} {
		t.Run(c.mode, func(t *testing.T) {
			h := newFakeHost(t)
			env := h.env(t)
			env.Poll = 5 * time.Millisecond
			sh := newSnapHolder(t)
			sh.setMode(c.mode)
			sourceEnv(t, env, "127.0.0.1:1", strings.TrimPrefix(sh.srv.URL, "http://"), true)
			code, out, errs := runBackup(env, "vol-a", "--name", "b1", "--timeout", "100ms")
			if code == 0 || !strings.Contains(errs, "unknown") || !strings.Contains(errs, c.want) || sh.postCount() != 1 || strings.Contains(out, "snapshot b1 of vol-a") || strings.Contains(errs, "refused") {
				t.Fatalf("%s: %d %s %s (posts %d)", c.mode, code, out, errs, sh.postCount())
			}
		})
	}
}
