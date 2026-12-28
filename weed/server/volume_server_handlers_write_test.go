package weed_server

import (
	"bytes"
	"context"
	"crypto/fips140"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"image"
	"image/jpeg"
	"io"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"net/textproto"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// heldSyncBackend parks the first .dat fsync until released: the window where
// a durable write is appended but not indexed yet.
type heldSyncBackend struct {
	backend.BackendStorageFile
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (b *heldSyncBackend) Sync() error {
	b.once.Do(func() {
		close(b.entered)
		<-b.release
	})
	return b.BackendStorageFile.Sync()
}

// startHeldWrite starts a durable write of needle 1 on a fresh volume and
// returns once it is parked in its .dat fsync, appended but not indexed.
func startHeldWrite(t *testing.T) (store *storage.Store, fid string, release func(), written <-chan error) {
	store = storage.NewStore(nil, "localhost", 8080, 18080, "http://localhost:8080", "store-id",
		[]string{t.TempDir()}, []int32{10}, []util.MinFreeSpace{{}}, "", storage.NeedleMapInMemory,
		[]types.DiskType{types.HardDriveType}, nil, 0, stats.DefaultDiskIOProbeConfig())
	t.Cleanup(store.Close)
	require.NoError(t, store.AddVolume(1, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version3, 0, types.HardDriveType, 0))
	v := store.GetVolume(1)
	held := &heldSyncBackend{BackendStorageFile: v.DataBackend, entered: make(chan struct{}), release: make(chan struct{})}
	v.DataBackend = held

	n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: []byte("late write")}
	n.Checksum = needle.NewCRC(n.Data)
	done := make(chan error, 1)
	go func() {
		_, err := store.WriteVolumeNeedle(1, n, true, true)
		done <- err
	}()
	<-held.entered
	var releaseOnce sync.Once
	release = func() { releaseOnce.Do(func() { close(held.release) }) }
	t.Cleanup(release)
	return store, needle.NewFileIdFromNeedle(1, n).String(), release, done
}

func requireTakenBack(t *testing.T, store *storage.Store, written <-chan error, takenBack bool) {
	t.Helper()
	err := <-written
	_, readErr := store.ReadVolumeNeedle(1, &needle.Needle{Id: 1}, nil, nil)
	if takenBack {
		require.ErrorIs(t, err, storage.ErrorDeleted)
		require.ErrorIs(t, readErr, storage.ErrorDeleted)
	} else {
		require.NoError(t, err)
		require.NoError(t, readErr)
	}
}

// A replica delete that arrives while the write it undoes is in its fsync
// finds nothing, yet the write must not land live afterwards. A plain delete
// on an unreplicated volume that finds nothing leaves the write.
func TestDeleteHandlerCancelsAWriteInItsFsyncWindow(t *testing.T) {
	for _, tc := range []struct {
		query string
		live  bool
	}{
		{"?type=replicate", false},
		{"", true},
	} {
		t.Run(tc.query, func(t *testing.T) {
			store, fid, release, written := startHeldWrite(t)
			resp := httptest.NewRecorder()
			vs := &VolumeServer{store: store, guard: security.NewGuard(nil, "", 0, "", 0, "", "")}
			vs.DeleteHandler(resp, httptest.NewRequest(http.MethodDelete, "/"+fid+tc.query, nil))
			require.Equal(t, http.StatusNotFound, resp.Code)
			release()
			requireTakenBack(t, store, written, !tc.live)
		})
	}
}

// heldBody hands out its data, then holds the end of the body until released.
type heldBody struct {
	io.Reader
	once    sync.Once
	entered chan struct{}
	release chan struct{}
}

func (b *heldBody) Read(p []byte) (int, error) {
	n, err := b.Reader.Read(p)
	if err == io.EOF {
		b.once.Do(func() { close(b.entered) })
		<-b.release
	}
	return n, err
}

func (b *heldBody) Close() error { return nil }

func startHeldUpload(vs *VolumeServer, fid string) (*heldBody, <-chan *httptest.ResponseRecorder) {
	body := &heldBody{Reader: strings.NewReader("late"), entered: make(chan struct{}), release: make(chan struct{})}
	r := httptest.NewRequest(http.MethodPost, "/"+fid, body)
	r.ContentLength = 4
	r.Header.Set("Content-Type", "application/octet-stream")
	answered := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		resp := httptest.NewRecorder()
		vs.handleUploadRequest(resp, r)
		answered <- resp
	}()
	return body, answered
}

// A replica delete that arrives before the write it undoes has reached the
// volume finds nothing to delete, yet the write must not be stored afterwards.
func TestDeleteHandlerCancelsAnUploadStillComingIn(t *testing.T) {
	const fid = "1,01637037d6"
	for _, tc := range []struct {
		name     string
		noBudget bool
		unmount  bool // before the upload
		remount  bool
		delete   string
		code     int
	}{
		{"reading the body", false, false, false, fid, http.StatusInternalServerError},
		{"waiting for upload budget", true, false, false, fid, http.StatusInternalServerError},
		{"volume remounted", false, false, true, fid, http.StatusInternalServerError},
		{"volume mounted late", false, true, true, fid, http.StatusInternalServerError},
		{"other cookie", false, false, false, "1,01637037d7", http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := newUploadLimitVolumeServer(10, 0, 0)
			vs.store = newTraversalTestStore(t.TempDir())
			t.Cleanup(vs.store.Close)
			_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
			require.NoError(t, err)
			vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
			if tc.noBudget {
				vs.inFlightUploadDataSize = 10
			}
			waits := stats.VolumeServerHandlerCounter.WithLabelValues(stats.UploadLimitCond)
			waited := testutil.ToFloat64(waits)

			if tc.unmount {
				require.NoError(t, vs.store.UnmountVolume(1))
			}
			body, answered := startHeldUpload(vs, fid)
			if tc.noBudget {
				require.Eventually(t, func() bool { return testutil.ToFloat64(waits) > waited }, 4*time.Second, time.Millisecond)
			} else {
				<-body.entered
			}
			if tc.remount {
				if !tc.unmount {
					require.NoError(t, vs.store.UnmountVolume(1))
				}
				require.NoError(t, vs.store.MountVolume(1, nil))
			}
			resp := httptest.NewRecorder()
			vs.DeleteHandler(resp, httptest.NewRequest(http.MethodDelete, "/"+tc.delete+"?type=replicate", nil))
			require.Equal(t, http.StatusNotFound, resp.Code)
			if tc.noBudget {
				vs.releaseUploadSlot(10, 10)
			}
			close(body.release)

			resp = <-answered
			require.Equal(t, tc.code, resp.Code, resp.Body.String())
			_, err = vs.store.ReadVolumeNeedle(1, &needle.Needle{Id: 1}, nil, nil)
			if tc.code == http.StatusCreated {
				require.NoError(t, err)
				return
			}
			require.ErrorIs(t, err, storage.ErrorNotFound)

			body, answered = startHeldUpload(vs, fid)
			close(body.release)
			resp = <-answered
			require.Equal(t, http.StatusCreated, resp.Code, "a write after the delete: %s", resp.Body.String())
		})
	}
}

// An unauthorized upload is refused at once, not after a wait for budget.
func TestUnauthorizedUploadDoesNotWaitForBudget(t *testing.T) {
	const fid, key = "1,01637037d6", "write-key"
	vs := newUploadLimitVolumeServer(10, 10, 50*time.Millisecond)
	jwt := func(fid string) string {
		return string(security.GenJwtForVolumeServer(security.SigningKey(key), 60, fid))
	}
	for _, tc := range []struct {
		name      string
		whiteList []string
		jwt       string
		code      int
	}{
		{"allowed", []string{"192.0.2.1"}, jwt(fid), http.StatusServiceUnavailable},
		{"address not allowed", []string{"192.0.2.2"}, jwt(fid), http.StatusUnauthorized},
		{"no token", nil, "", http.StatusUnauthorized},
		{"token of another file", nil, jwt("1,02637037d6"), http.StatusUnauthorized},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs.guard = security.NewGuard(tc.whiteList, key, 60, "", 0, "", "")
			resp := httptest.NewRecorder()
			vs.privateStoreHandler(resp, httptest.NewRequest(http.MethodPost, "/"+fid+"?jwt="+tc.jwt, strings.NewReader("data")))
			require.Equal(t, tc.code, resp.Code, resp.Body.String())
			require.EqualValues(t, 10, atomic.LoadInt64(&vs.inFlightUploadDataSize))
		})
	}
}

// newReplicatedUploadServer returns a volume server holding vid and the number
// of writes it has forwarded to the volume's other replica.
func newReplicatedUploadServer(t *testing.T, vid needle.VolumeId) (*VolumeServer, *atomic.Int32) {
	var forwards atomic.Int32
	replica := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		forwards.Add(1)
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte("{}"))
	}))
	primary := &master_pb.Location{}
	vs := newProxyTestVolumeServer(t, vid.String(), []*master_pb.Location{primary, {Url: strings.TrimPrefix(replica.URL, "http://")}}, nil)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: uint32(vid), Replication: "001", Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	primary.Url = util.JoinHostPort(vs.store.Ip, vs.store.Port)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	vs.fileSizeLimitBytes = 1 << 20
	return vs, &forwards
}

// A volume remounted while the replicas are looked up, after the body was
// read, does not take the write either.
func TestUploadIsRefusedWhenRemountedDuringReplicaLookup(t *testing.T) {
	vid := needle.VolumeId(849300203)
	vs, forwards := newReplicatedUploadServer(t, vid)
	n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: []byte("late")}
	n.Checksum = needle.NewCRC(n.Data)
	pending := vs.store.GetVolume(vid).TrackPendingWrite(n)
	defer pending.Untrack()

	var remount sync.Once
	masterFn := func(ctx context.Context) pb.ServerAddress {
		remount.Do(func() {
			require.NoError(t, vs.store.UnmountVolume(vid))
			require.NoError(t, vs.store.MountVolume(vid, nil))
		})
		return vs.GetMaster(ctx)
	}
	r := httptest.NewRequest(http.MethodPost, "/"+needle.NewFileIdFromNeedle(vid, n).String(), nil)
	_, err := topology.ReplicatedWrite(storage.ContextWithPendingWrite(context.Background(), pending), masterFn, vs.grpcDialOption, vs.store, vid, n, r, nil, "", "")
	require.ErrorContains(t, err, "during the write")
	require.Zero(t, forwards.Load())
	_, err = vs.store.ReadVolumeNeedle(vid, &needle.Needle{Id: 1}, nil, nil)
	require.ErrorIs(t, err, storage.ErrorNotFound)
}

// lookupHookContext runs hook before each value lookup.
type lookupHookContext struct {
	context.Context
	hook func()
}

func (c lookupHookContext) Value(key any) any {
	c.hook()
	return c.Context.Value(key)
}

// A volume remounted after the write was bound to it does not take the write:
// a delete reaching the new one finds nothing to cancel. The replicas do not
// get it either, and a forwarded write is refused by the write itself.
func TestUploadIsRefusedWhenRemountedAfterBinding(t *testing.T) {
	for i, query := range []string{"fsync=false", "fsync=true", "type=replicate&fsync=false", "type=replicate&fsync=true"} {
		vid := needle.VolumeId(849300210 + i)
		vs, forwards := newReplicatedUploadServer(t, vid)
		n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: []byte("late")}
		n.Checksum = needle.NewCRC(n.Data)
		bound := vs.store.GetVolume(vid)
		pending := bound.TrackPendingWrite(n)
		defer pending.Untrack()

		var remount sync.Once
		ctx := lookupHookContext{storage.ContextWithPendingWrite(context.Background(), pending), func() {
			remount.Do(func() {
				require.NoError(t, vs.store.UnmountVolume(vid))
				require.NoError(t, vs.store.MountVolume(vid, nil))
			})
		}}
		r := httptest.NewRequest(http.MethodPost, "/"+needle.NewFileIdFromNeedle(vid, n).String()+"?"+query, nil)
		_, err := topology.ReplicatedWrite(ctx, vs.GetMaster, vs.grpcDialOption, vs.store, vid, n, r, nil, "", "")
		require.ErrorContains(t, err, "is closed", query)
		require.Zero(t, forwards.Load(), query)
		require.NotSame(t, bound, vs.store.GetVolume(vid))
		_, err = vs.store.ReadVolumeNeedle(vid, &needle.Needle{Id: 1}, nil, nil)
		require.ErrorIs(t, err, storage.ErrorNotFound, query)
	}
}

// A copy mounted on another disk after the write was bound can be found first.
// The write is not stored on the copy that reads and deletes no longer reach.
func TestUploadIsRefusedWhenAnotherDiskTakesOver(t *testing.T) {
	const vid = needle.VolumeId(1)
	for _, query := range []string{"type=replicate&fsync=false", "type=replicate&fsync=true"} {
		first, second := t.TempDir(), t.TempDir()
		vs := &VolumeServer{store: newTraversalTestStore(second)}
		_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: uint32(vid), Version: uint32(needle.GetCurrentVersion())})
		require.NoError(t, err)
		vs.store.Close()
		vs.store = newTraversalTestStore(first, second)
		t.Cleanup(vs.store.Close)

		n := &needle.Needle{Id: 1, Cookie: 0x1234, Data: []byte("late")}
		n.Checksum = needle.NewCRC(n.Data)
		bound := vs.store.GetVolume(vid)
		require.Same(t, vs.store.Locations[1], bound.Location())
		pending := bound.TrackPendingWrite(n)
		defer pending.Untrack()

		var mount sync.Once
		ctx := lookupHookContext{storage.ContextWithPendingWrite(context.Background(), pending), func() {
			mount.Do(func() {
				for _, ext := range []string{".dat", ".idx", ".vif"} {
					data, err := os.ReadFile(filepath.Join(second, "1"+ext))
					require.NoError(t, err)
					require.NoError(t, os.WriteFile(filepath.Join(first, "1"+ext), data, 0o644))
				}
				collection := ""
				require.NoError(t, vs.store.MountVolumeAt(vs.store.Locations[0], vid, &collection, func(*storage.Volume) {}))
			})
		}}
		r := httptest.NewRequest(http.MethodPost, "/"+needle.NewFileIdFromNeedle(vid, n).String()+"?"+query, nil)
		_, err = topology.ReplicatedWrite(ctx, vs.GetMaster, vs.grpcDialOption, vs.store, vid, n, r, nil, "", "")
		require.NotSame(t, bound, vs.store.GetVolume(vid), query)
		require.ErrorContains(t, err, "was replaced", query)
		require.Zero(t, bound.FileCount(), query)
	}
}

// A write cancelled while its body came in is not forwarded: the replicas
// would keep a needle this server refuses.
func TestCancelledUploadIsNotForwarded(t *testing.T) {
	vid := needle.VolumeId(849300202)
	vs, forwards := newReplicatedUploadServer(t, vid)

	fid := needle.NewFileId(vid, 1, 0x1234).String()
	for _, cancel := range []bool{true, false} {
		body, answered := startHeldUpload(vs, fid)
		<-body.entered
		if cancel {
			vs.DeleteHandler(httptest.NewRecorder(), httptest.NewRequest(http.MethodDelete, "/"+fid+"?type=replicate", nil))
		}
		close(body.release)
		resp := <-answered
		if cancel {
			require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
			require.Zero(t, forwards.Load())
		} else {
			require.Equal(t, http.StatusCreated, resp.Code, resp.Body.String())
			require.EqualValues(t, 1, forwards.Load())
		}
	}
}

// failingReadBackend fails every read while fail is set.
type failingReadBackend struct {
	backend.BackendStorageFile
	fail atomic.Bool
}

func (b *failingReadBackend) ReadAt(p []byte, off int64) (int, error) {
	if b.fail.Load() {
		return 0, errors.New("injected read error")
	}
	return b.BackendStorageFile.ReadAt(p, off)
}

// A delete whose fan-out failed was already applied here, so the client's
// retry finds nothing locally; it must still reach the replica that kept the
// needle, or the replicas stay different. The replica either refuses the
// first forward outright or cannot read the needle, which is not "gone".
func TestDeleteHandlerRetryReachesTheReplicaAfterAFailedFanOut(t *testing.T) {
	for i, replicaFails := range []string{"refuses", "cannot read"} {
		t.Run(replicaFails, func(t *testing.T) {
			vid := needle.VolumeId(849300202 + i)
			allocate := func(vs *VolumeServer) {
				vs.store = newTraversalTestStore(t.TempDir())
				t.Cleanup(vs.store.Close)
				_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: uint32(vid), Replication: "001", Version: uint32(needle.GetCurrentVersion())})
				require.NoError(t, err)
				vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
			}
			replicaVs := &VolumeServer{}
			allocate(replicaVs)
			var refuseNext atomic.Bool
			replica := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if refuseNext.CompareAndSwap(true, false) {
					w.WriteHeader(http.StatusInternalServerError)
					return
				}
				replicaVs.DeleteHandler(w, r)
			}))

			primary := &master_pb.Location{}
			vs := newProxyTestVolumeServer(t, vid.String(), []*master_pb.Location{primary, {Url: strings.TrimPrefix(replica.URL, "http://")}}, nil)
			allocate(vs)
			primary.Url = util.JoinHostPort(vs.store.Ip, vs.store.Port)

			fid := needle.NewFileId(vid, 1, 0x1234)
			for _, s := range []*storage.Store{vs.store, replicaVs.store} {
				n := &needle.Needle{Id: fid.Key, Cookie: fid.Cookie, Data: []byte("replicated delete")}
				n.Checksum = needle.NewCRC(n.Data)
				_, err := s.WriteVolumeNeedle(vid, n, true, false)
				require.NoError(t, err)
			}
			replicaVolume := replicaVs.store.GetVolume(vid)
			reads := &failingReadBackend{BackendStorageFile: replicaVolume.DataBackend}
			replicaVolume.DataBackend = reads
			live := func(s *storage.Store) bool {
				_, err := s.ReadVolumeNeedle(vid, &needle.Needle{Id: fid.Key, Cookie: fid.Cookie}, nil, nil)
				return err == nil
			}

			if replicaFails == "refuses" {
				refuseNext.Store(true)
			} else {
				reads.fail.Store(true)
			}
			resp := httptest.NewRecorder()
			vs.DeleteHandler(resp, httptest.NewRequest(http.MethodDelete, "/"+fid.String(), nil))
			require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
			reads.fail.Store(false)
			require.False(t, live(vs.store))
			require.True(t, live(replicaVs.store))

			resp = httptest.NewRecorder()
			vs.DeleteHandler(resp, httptest.NewRequest(http.MethodDelete, "/"+fid.String(), nil))
			require.Equal(t, http.StatusNotFound, resp.Code, resp.Body.String())
			require.False(t, live(replicaVs.store))
		})
	}
}

// A delete whose JWT may not go to the replica over plain HTTP is refused
// before anything is deleted, a manifest's chunks included, so every copy
// keeps the needle.
func TestDeleteHandlerRefusesAnInsecureForwardBeforeDeleting(t *testing.T) {
	vid := needle.VolumeId(849300204)
	vs, forwards := newReplicatedUploadServer(t, vid)
	for key, manifest := range []bool{false, true} {
		fid := needle.NewFileId(vid, uint64(key+1), 0x1234)
		n := &needle.Needle{Id: fid.Key, Cookie: fid.Cookie, Data: []byte("not-json")}
		if manifest {
			n.SetIsChunkManifest()
		}
		n.Checksum = needle.NewCRC(n.Data)
		_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
		require.NoError(t, err)

		r := httptest.NewRequest(http.MethodDelete, "/"+fid.String(), nil)
		r.AddCookie(&http.Cookie{Name: "AT", Value: "token"})
		resp := httptest.NewRecorder()
		vs.DeleteHandler(resp, r)
		require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
		require.Contains(t, resp.Body.String(), "without HTTPS")
		require.Zero(t, forwards.Load())
		_, err = vs.store.ReadVolumeNeedle(vid, &needle.Needle{Id: fid.Key, Cookie: fid.Cookie}, nil, nil)
		require.NoError(t, err)
	}
}

// hookedLookupMaster runs hook after each lookup it answers.
type hookedLookupMaster struct {
	*replicaLookupMaster
	hook func()
}

func (m hookedLookupMaster) LookupVolume(ctx context.Context, req *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	defer m.hook()
	return m.replicaLookupMaster.LookupVolume(ctx, req)
}

// A replica published while a manifest's chunks are deleted gets the delete
// too. When the replicas cannot be looked up again, or the delete's JWT may
// not reach the new one without HTTPS, the delete fails once the copies found
// first have it.
func TestDeleteHandlerAsksAReplicaPublishedDuringTheChunkDeletes(t *testing.T) {
	for key, c := range []struct {
		jwt           string
		degraded      bool
		before, after []int
		want          [2]int32
		err           string
	}{
		{before: []int{0, 1}, after: []int{0, 1, 2}, want: [2]int32{1, 1}},
		// degraded to this copy, so at first there is no one to send the JWT to
		{jwt: "token", degraded: true, before: []int{0}, after: []int{0, 2}, err: "without HTTPS"},
		{before: []int{0, 1}, after: []int{0}, want: [2]int32{1, 0}, err: "less than volume"},
	} {
		vid := needle.VolumeId(849300205 + key)
		vs, _ := newReplicatedUploadServer(t, vid)
		var deletes [2]atomic.Int32
		servers := []*master_pb.Location{{Url: util.JoinHostPort(vs.store.Ip, vs.store.Port)}}
		for i := range deletes {
			replica := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				deletes[i].Add(1)
				w.WriteHeader(http.StatusAccepted)
			}))
			servers = append(servers, &master_pb.Location{Url: strings.TrimPrefix(replica.URL, "http://")})
		}
		pick := func(indexes []int) (locations []*master_pb.Location) {
			for _, i := range indexes {
				locations = append(locations, servers[i])
			}
			return
		}
		master := &replicaLookupMaster{}
		if c.degraded {
			master.minWritableCopies = 1
		}
		master.setLocations(pick(c.before)...)
		port := serveGrpc(t, func(s *grpc.Server) {
			master_pb.RegisterSeaweedServer(s, hookedLookupMaster{master, func() { master.setLocations(pick(c.after)...) }})
		})
		vs.setCurrentMaster(pb.NewServerAddress("127.0.0.1", port-10000, port))

		fid := needle.NewFileId(vid, 1, 0x1234)
		n := &needle.Needle{Id: fid.Key, Cookie: fid.Cookie, Data: []byte(`{"size":5}`)}
		n.SetIsChunkManifest()
		n.Checksum = needle.NewCRC(n.Data)
		_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
		require.NoError(t, err)

		r := httptest.NewRequest(http.MethodDelete, "/"+fid.String(), nil)
		if c.jwt != "" {
			r.AddCookie(&http.Cookie{Name: "AT", Value: c.jwt})
		}
		resp := httptest.NewRecorder()
		vs.DeleteHandler(resp, r)
		if c.err == "" {
			require.Equal(t, http.StatusAccepted, resp.Code, resp.Body.String())
		} else {
			require.Equal(t, http.StatusInternalServerError, resp.Code, resp.Body.String())
			require.Contains(t, resp.Body.String(), c.err)
		}
		require.Equal(t, c.want, [2]int32{deletes[0].Load(), deletes[1].Load()})
		_, err = vs.store.ReadVolumeNeedle(vid, &needle.Needle{Id: fid.Key, Cookie: fid.Cookie}, nil, nil)
		require.ErrorIs(t, err, storage.ErrorDeleted)
	}
}

// A batch delete that skips the cookie check still cancels the in-flight
// writes of the file id it names, and only those.
func TestBatchDeleteCancelsAWriteInItsFsyncWindow(t *testing.T) {
	for _, tc := range []struct {
		cookie    string
		takenBack bool
	}{
		{"", true},
		{"00004321", false},
	} {
		t.Run(tc.cookie, func(t *testing.T) {
			store, fid, release, written := startHeldWrite(t)
			if tc.cookie != "" {
				fid = fid[:len(fid)-8] + tc.cookie
			}
			deleted := make(chan error, 1)
			go func() {
				_, err := (&VolumeServer{store: store}).BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{
					FileIds:         []string{fid},
					SkipCookieCheck: true,
				})
				deleted <- err
			}()
			// the delete waits behind the held write's sync lock
			require.Eventually(t, func() bool {
				buf := make([]byte, 1<<20)
				return bytes.Contains(buf[:runtime.Stack(buf, true)], []byte("(*Volume).syncDelete"))
			}, 10*time.Second, time.Millisecond)
			release()
			require.NoError(t, <-deleted)
			err := <-written
			if tc.takenBack {
				require.ErrorIs(t, err, storage.ErrorDeleted)
			} else {
				require.NoError(t, err)
			}
		})
	}
}

// A batch delete that checks the cookie finds nothing while the write it undoes
// is in its fsync, yet the write must not land live afterwards.
func TestBatchDeleteWithCookiesCancelsAWriteInItsFsyncWindow(t *testing.T) {
	for cookie, takenBack := range map[string]bool{"00001234": true, "00004321": false} {
		t.Run(cookie, func(t *testing.T) {
			store, fid, release, written := startHeldWrite(t)
			resp, err := (&VolumeServer{store: store}).BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{
				FileIds: []string{fid[:len(fid)-8] + cookie},
			})
			require.NoError(t, err)
			require.Len(t, resp.Results, 1)
			require.EqualValues(t, http.StatusNotFound, resp.Results[0].Status)
			release()
			requireTakenBack(t, store, written, takenBack)
		})
	}
}

// The id of a failed upload can hold another upload's needle by the time it is
// deleted. That needle stays, and the failed upload, which can still be coming
// in, is not stored once the needle is gone.
func TestBatchDeleteCancelsAnUploadWhoseIdAnotherHas(t *testing.T) {
	const fid = "1,01637037d6"
	vs := newUploadLimitVolumeServer(10, 0, 0)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	body, answered := startHeldUpload(vs, fid)
	<-body.entered
	other := &needle.Needle{Id: 1, Cookie: 0x637037d7, Data: []byte("other")}
	other.Checksum = needle.NewCRC(other.Data)
	_, err = vs.store.WriteVolumeNeedle(1, other, true, false)
	require.NoError(t, err)

	resp, err := (&VolumeServer{store: vs.store}).BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{FileIds: []string{fid}})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	require.EqualValues(t, http.StatusBadRequest, resp.Results[0].Status)
	close(body.release)
	require.Contains(t, (<-answered).Body.String(), storage.ErrorDeleted.Error())
	stored := &needle.Needle{Id: 1}
	_, err = vs.store.ReadVolumeNeedle(1, stored, nil, nil)
	require.NoError(t, err)
	require.Equal(t, other.Data, stored.Data)
}

// A batch delete that checks the cookie on a volume that refuses deletes
// answers the refusal, so the filer retries it, and leaves the upload that is
// still coming in.
func TestBatchDeleteWithCookiesRefusedLeavesAnUploadComingIn(t *testing.T) {
	const fid = "1,01637037d6"
	vs := newUploadLimitVolumeServer(10, 0, 0)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	body, answered := startHeldUpload(vs, fid)
	<-body.entered
	require.NoError(t, vs.store.MarkVolumeReadonly(1, false, false))

	resp, err := (&VolumeServer{store: vs.store}).BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{FileIds: []string{fid}})
	require.NoError(t, err)
	require.Len(t, resp.Results, 1)
	require.EqualValues(t, http.StatusInternalServerError, resp.Results[0].Status)
	require.Contains(t, resp.Results[0].Error, "is read only")
	require.NoError(t, vs.store.MarkVolumeWritable(1, false))
	close(body.release)
	require.Equal(t, http.StatusCreated, (<-answered).Code)
	_, err = vs.store.ReadVolumeNeedle(1, &needle.Needle{Id: 1}, nil, nil)
	require.NoError(t, err)
}

// A replica rejects a Content-MD5 or CRC32C that does not match the bytes it
// is sent.
func TestPostHandlerForwardsAContentMd5TheReplicaAccepts(t *testing.T) {
	if fips140.Enforced() {
		t.Skip("GODEBUG=fips140=only refuses MD5")
	}
	var encoded bytes.Buffer
	require.NoError(t, jpeg.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 3, 2)), nil))
	plain := encoded.Bytes()
	exif := []byte("Exif\x00\x00MM\x00\x2a\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00\x03\x00\x00\x00\x00\x00\x00")
	tagged := append([]byte{0xFF, 0xD8, 0xFF, 0xE1, 0, byte(len(exif) + 2)}, exif...)
	tagged = append(tagged, plain[2:]...)

	vid := needle.VolumeId(849300201)
	allocate := func(vs *VolumeServer) {
		vs.store = newTraversalTestStore(t.TempDir())
		t.Cleanup(vs.store.Close)
		_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: uint32(vid), Replication: "001", Version: uint32(needle.GetCurrentVersion())})
		require.NoError(t, err)
	}
	replicaVs := &VolumeServer{fileSizeLimitBytes: 1 << 20}
	allocate(replicaVs)
	replicaVs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	replicaResp := make(chan *httptest.ResponseRecorder, 1)
	replicaCrc32c := make(chan string, 1)
	replica := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		replicaCrc32c <- r.Header.Get(needle.ContentCrc32cHeader)
		rec := httptest.NewRecorder()
		replicaVs.PostHandler(rec, r)
		replicaResp <- rec
		w.WriteHeader(rec.Code)
		_, _ = w.Write(rec.Body.Bytes())
	}))

	primary := &master_pb.Location{}
	vs := newProxyTestVolumeServer(t, vid.String(), []*master_pb.Location{primary, {Url: strings.TrimPrefix(replica.URL, "http://")}}, nil)
	allocate(vs)
	primary.Url = util.JoinHostPort(vs.store.Ip, vs.store.Port)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	vs.fileSizeLimitBytes = 1 << 20

	for i, tc := range []struct {
		name      string
		fix       bool
		data      []byte
		rewritten bool
	}{
		{"rotated", true, tagged, true},
		{"unchanged jpeg", true, plain, false},
		{"not a jpeg", true, []byte("plain text"), false},
		{"fix off", false, tagged, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs.FixJpgOrientation = tc.fix
			sum := md5.Sum(tc.data)
			clientMd5 := base64.StdEncoding.EncodeToString(sum[:])

			var body bytes.Buffer
			form := multipart.NewWriter(&body)
			part, err := form.CreatePart(textproto.MIMEHeader{
				"Content-Disposition": {`form-data; name="file"; filename="photo.jpg"`},
				"Content-Type":        {"image/jpeg"},
				"Content-Md5":         {clientMd5},
			})
			require.NoError(t, err)
			_, err = part.Write(tc.data)
			require.NoError(t, err)
			require.NoError(t, form.Close())
			fid := needle.NewFileId(vid, uint64(i+1), 0x1234)
			req := httptest.NewRequest(http.MethodPost, "/"+fid.String(), &body)
			req.Header.Set("Content-Type", form.FormDataContentType())
			req.Header.Set(needle.ContentCrc32cHeader, needle.ContentCrc32c(tc.data))

			resp := httptest.NewRecorder()
			vs.PostHandler(resp, req)
			var forwarded *httptest.ResponseRecorder
			var forwardedCrc32c string
			select {
			case forwarded = <-replicaResp:
				forwardedCrc32c = <-replicaCrc32c
			default:
				t.Fatalf("primary did not forward the write: %d %s", resp.Code, resp.Body.String())
			}
			require.Equal(t, http.StatusCreated, forwarded.Code, forwarded.Body.String())
			require.Equal(t, http.StatusCreated, resp.Code, resp.Body.String())
			require.Equal(t, clientMd5, resp.Header().Get("Content-MD5"))
			if tc.rewritten {
				require.Empty(t, forwarded.Header().Get("Content-MD5"))
			} else {
				require.Equal(t, clientMd5, forwarded.Header().Get("Content-MD5"))
			}

			stored := func(s *storage.Store) []byte {
				n := &needle.Needle{Id: fid.Key, Cookie: fid.Cookie}
				_, err := s.ReadVolumeNeedle(vid, n, nil, nil)
				require.NoError(t, err)
				return n.Data
			}
			replicaData := stored(replicaVs.store)
			require.Equal(t, stored(vs.store), replicaData)
			require.Equal(t, tc.rewritten, !bytes.Equal(replicaData, tc.data))
			require.Equal(t, needle.ContentCrc32c(replicaData), forwardedCrc32c)
		})
	}
}

// A replica that refuses its forward for lack of upload budget fails the
// primary's write with 503 and Retry-After, as a refusal on the primary would,
// so the client backs off and retries on a fresh assignment instead of taking
// a 500. The local copy is written alongside the forward and lands anyway, so
// the primary does not say the write was refused before append. A body over
// the replica's close threshold, which it answers without reading and closes
// the connection on, still brings the 503 back. A replica that fails the
// forward otherwise still makes it a 500.
func TestPostHandlerAnswers503WhenAReplicaRefusesItsForward(t *testing.T) {
	const replicaLimit = 1 << 20
	const large = uploadRejectCloseThreshold + 1
	for i, tc := range []struct {
		name       string
		size       int
		inFlight   int64
		fail       bool
		code       int
		retryAfter string
	}{
		{name: "replica has budget", size: 16, code: http.StatusCreated},
		{name: "replica over its upload limit", size: 16, inFlight: replicaLimit + 1, code: http.StatusServiceUnavailable, retryAfter: "1"},
		{name: "large body, replica has budget", size: large, code: http.StatusCreated},
		{name: "large body, replica over its upload limit", size: large, inFlight: replicaLimit + 1, code: http.StatusServiceUnavailable, retryAfter: "1"},
		{name: "replica fails the write", size: 16, fail: true, code: http.StatusInternalServerError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			// Each case has its own replica: a primary remembers one that refused
			// a forward.
			vid := needle.VolumeId(849300230 + i)
			allocate := func(vs *VolumeServer) {
				vs.store = newTraversalTestStore(t.TempDir())
				t.Cleanup(vs.store.Close)
				_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: uint32(vid), Replication: "001", Version: uint32(needle.GetCurrentVersion())})
				require.NoError(t, err)
				vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
				vs.fileSizeLimitBytes = 1 << 20
			}
			replicaVs := newUploadLimitVolumeServer(replicaLimit, 0, 5*time.Second)
			allocate(replicaVs)
			var failReplica atomic.Bool
			replica := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if failReplica.Load() {
					writeJsonError(w, r, http.StatusInternalServerError, errors.New("replica disk failed"))
					return
				}
				replicaVs.handleUploadRequest(w, r)
			}))

			primary := &master_pb.Location{}
			vs := newProxyTestVolumeServer(t, vid.String(), []*master_pb.Location{primary, {Url: strings.TrimPrefix(replica.URL, "http://")}}, nil)
			allocate(vs)
			primary.Url = util.JoinHostPort(vs.store.Ip, vs.store.Port)

			stored := func(s *storage.Store, fid *needle.FileId) bool {
				_, err := s.ReadVolumeNeedle(vid, &needle.Needle{Id: fid.Key, Cookie: fid.Cookie}, nil, nil)
				return err == nil
			}

			atomic.StoreInt64(&replicaVs.inFlightUploadDataSize, tc.inFlight)
			failReplica.Store(tc.fail)
			fid := needle.NewFileId(vid, uint64(i+1), 0x1234)
			// Random, so the volume server does not compress it below the
			// close threshold.
			data := make([]byte, tc.size)
			_, _ = rand.Read(data)
			req := httptest.NewRequest(http.MethodPost, "/"+fid.String(), bytes.NewReader(data))
			req.Header.Set("Content-Type", "application/octet-stream")
			resp := httptest.NewRecorder()

			vs.PostHandler(resp, req)

			require.Equal(t, tc.code, resp.Code, resp.Body.String())
			require.Equal(t, tc.retryAfter, resp.Header().Get("Retry-After"))
			require.Empty(t, resp.Header().Get(util_http.WriteOutcomeHeader))
			require.True(t, stored(vs.store, fid), "the local copy is written alongside the forward")
			require.Equal(t, tc.code == http.StatusCreated, stored(replicaVs.store, fid))
			require.Equal(t, tc.inFlight, atomic.LoadInt64(&replicaVs.inFlightUploadDataSize))
		})
	}
}

// The needle stored is the one the path was checked and tracked as.
func TestUploadIsRefusedWhenItsPathNamesTwoFileIds(t *testing.T) {
	vs := newUploadLimitVolumeServer(10, 0, 0)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")

	for _, tc := range []struct {
		fid  string
		code int
	}{
		{"1/01637037d6/name,02637037d6.bin", http.StatusBadRequest},
		{"1/01637037d6/name,01637037d7.bin", http.StatusBadRequest},
		{"1,01637037d6.bin", http.StatusCreated},
		{"1,01637037d6_3", http.StatusCreated},
	} {
		body, answered := startHeldUpload(vs, tc.fid)
		close(body.release)
		resp := <-answered
		require.Equal(t, tc.code, resp.Code, "%s: %s", tc.fid, resp.Body.String())
	}
	_, err = vs.store.ReadVolumeNeedle(1, &needle.Needle{Id: 2}, nil, nil)
	require.ErrorIs(t, err, storage.ErrorNotFound)
	_, err = vs.store.ReadVolumeNeedle(1, &needle.Needle{Id: 4}, nil, nil)
	require.NoError(t, err)
}

// An empty file's cookie is checked like any other file's.
func TestEmptyFileNeedsItsCookie(t *testing.T) {
	vid := needle.VolumeId(1)
	store := newTraversalTestStore(t.TempDir())
	t.Cleanup(store.Close)
	require.NoError(t, store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.GetCurrentVersion(), 0, types.HardDriveType, 0))
	vs := &VolumeServer{store: store, ReadMode: "local", guard: security.NewGuard(nil, "", 0, "", 0, "", "")}

	stored := needle.NewFileId(vid, 1, 0x1234)
	_, err := store.WriteVolumeNeedle(vid, &needle.Needle{Id: stored.Key, Cookie: stored.Cookie}, true, false)
	require.NoError(t, err)

	request := func(handle http.HandlerFunc, method string, fid *needle.FileId) int {
		w := httptest.NewRecorder()
		handle(w, httptest.NewRequest(method, "/"+fid.String(), nil))
		return w.Code
	}
	batchDelete := func(fid *needle.FileId) int {
		resp, err := (&VolumeServer{store: store}).BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{FileIds: []string{fid.String()}})
		require.NoError(t, err)
		require.Len(t, resp.Results, 1)
		return int(resp.Results[0].Status)
	}

	other := needle.NewFileId(vid, 1, 0x1235)
	require.Equal(t, http.StatusNotFound, request(vs.GetOrHeadHandler, http.MethodGet, other))
	require.Equal(t, http.StatusNotFound, request(vs.GetOrHeadHandler, http.MethodHead, other))
	require.Equal(t, http.StatusBadRequest, request(vs.DeleteHandler, http.MethodDelete, other))
	require.Equal(t, http.StatusBadRequest, batchDelete(other))

	require.Equal(t, http.StatusOK, request(vs.GetOrHeadHandler, http.MethodGet, stored))
	require.Equal(t, http.StatusAccepted, request(vs.DeleteHandler, http.MethodDelete, stored))
}

// A raw upload's body is stored as sent, whatever its Content-Type says.
func TestUrlencodedUploadStoresTheBody(t *testing.T) {
	vs := newUploadLimitVolumeServer(0, 0, 0)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	body := "a=1&b=2;c=%zz&=\x00\x01\xff\r\n"

	for i, method := range []string{http.MethodPost, http.MethodPut} {
		id := types.NeedleId(i + 1)
		fid := needle.NewFileIdFromNeedle(1, &needle.Needle{Id: id, Cookie: 0x637037d6}).String()
		r := httptest.NewRequest(method, "/"+fid+"?ts=1000000", strings.NewReader(body))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		resp := httptest.NewRecorder()
		vs.privateStoreHandler(resp, r)
		require.Equal(t, http.StatusCreated, resp.Code, "%s: %s", method, resp.Body.String())

		n := &needle.Needle{Id: id}
		_, err := vs.store.ReadVolumeNeedle(1, n, nil, nil)
		require.NoError(t, err)
		require.Equal(t, body, string(n.Data), method)
		require.EqualValues(t, 1000000, n.LastModified, method)
	}
}

func TestVolumeUploadResponseSize(t *testing.T) {
	vs := newUploadLimitVolumeServer(0, 0, 0)
	vs.store = newTraversalTestStore(t.TempDir())
	t.Cleanup(vs.store.Close)
	_, err := vs.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{VolumeId: 1, Version: uint32(needle.GetCurrentVersion())})
	require.NoError(t, err)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")

	for _, tc := range []struct {
		path, data string
		status     int
	}{
		{"/1,01637037d6", "", http.StatusCreated},
		{"/1,02637037d6", "abc", http.StatusCreated},
		{"/invalid,01637037d6", "", http.StatusBadRequest},
	} {
		var body bytes.Buffer
		form := multipart.NewWriter(&body)
		part, err := form.CreateFormFile("file", "file")
		require.NoError(t, err)
		_, err = io.WriteString(part, tc.data)
		require.NoError(t, err)
		require.NoError(t, form.Close())
		req := httptest.NewRequest(http.MethodPost, tc.path, &body)
		req.Header.Set("Content-Type", form.FormDataContentType())
		resp := httptest.NewRecorder()
		vs.PostHandler(resp, req)

		require.Equal(t, tc.status, resp.Code, resp.Body.String())
		var result map[string]any
		require.NoError(t, json.Unmarshal(resp.Body.Bytes(), &result))
		if tc.status == http.StatusBadRequest {
			require.Len(t, result, 1)
			require.NotEmpty(t, result["error"])
			continue
		}
		require.Equal(t, float64(len(tc.data)), result["size"])
		require.Equal(t, "file", result["name"])
		require.NotEmpty(t, result["eTag"])
		require.NotContains(t, result, "error")
	}
}
