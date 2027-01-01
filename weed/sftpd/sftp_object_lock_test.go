package sftpd

import (
	"context"
	"errors"
	"io"
	"maps"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

type lockTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
	deletes []*filer_pb.DeleteEntryRequest
	renames []*filer_pb.AtomicRenameEntryRequest
	updates int
	volume  string
	// remote holds what CacheRemoteObjectToLocalCluster stores for a path
	remote map[string]*filer_pb.Entry

	lastUpdate *filer_pb.UpdateEntryRequest
	updateErr  error
	// refuseDelete runs under mu and returns what a delete is answered with.
	refuseDelete func() error
	// beforeUpdate runs under mu as an update arrives, before its
	// condition is checked: another client's write landing in between.
	beforeUpdate func()
	// afterLookup runs under mu once a lookup of key has been answered.
	afterLookup func(key string)
	// atOwner holds what the write owner stored and this filer lacks so far.
	atOwner map[string]*filer_pb.Entry
}

func (f *lockTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := path.Join(req.Directory, req.Name)
	if f.afterLookup != nil {
		defer f.afterLookup(key)
	}
	if entry, ok := f.entries[key]; ok {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
	}
	return nil, status.Error(codes.NotFound, "no entry is found")
}

func (f *lockTestFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.deletes = append(f.deletes, req)
	if f.refuseDelete != nil {
		return nil, f.refuseDelete()
	}
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (f *lockTestFiler) deleteRequests() []*filer_pb.DeleteEntryRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*filer_pb.DeleteEntryRequest(nil), f.deletes...)
}

const lockTestFilerConf = `{"locations":[{"locationPrefix":"/buckets/worm/","worm":true},{"locationPrefix":"/buckets/worm-1h/","worm":true,"wormRetentionTimeSeconds":3600}]}`

func newLockTestServer(t *testing.T, entries map[string]*filer_pb.Entry) (*SftpServer, *lockTestFiler) {
	t.Helper()
	if _, ok := entries["/etc/seaweedfs/filer.conf"]; !ok {
		entries["/etc/seaweedfs/filer.conf"] = &filer_pb.Entry{Name: "filer.conf", Content: []byte(lockTestFilerConf), Attributes: &filer_pb.FuseAttributes{}}
	}
	for _, entry := range entries {
		if entry.Attributes == nil {
			entry.Attributes = &filer_pb.FuseAttributes{FileMode: 0644, Uid: 1000}
		}
	}
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	fake := &lockTestFiler{entries: entries}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, fake)
	go func() { _ = grpcServer.Serve(lis) }()
	t.Cleanup(grpcServer.Stop)

	_, port, _ := net.SplitHostPort(lis.Addr().String())
	return &SftpServer{
		filerAddr:      pb.ServerAddress("127.0.0.1:0." + port),
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		user: &user.User{
			Username:    "alice",
			Uid:         1000,
			Gid:         1000,
			HomeDir:     "/buckets",
			Permissions: map[string][]string{"/buckets": {PermAll}},
		},
	}, fake
}

func lockedEntry(name string, extended map[string]string) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: name, Extended: map[string][]byte{}}
	for k, v := range extended {
		entry.Extended[k] = []byte(v)
	}
	return entry
}

func retainUntil(d time.Duration) string {
	return strconv.FormatInt(time.Now().Add(d).Unix(), 10)
}

func TestRemoveOfEntryProtectedMeanwhile(t *testing.T) {
	const path = "/buckets/worm/f"
	for _, protected := range []bool{true, false} {
		fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{path: {Name: "f"}})
		fake.refuseDelete = func() error {
			if protected {
				fake.entries[path] = &filer_pb.Entry{Name: "f", Attributes: fake.entries[path].Attributes, WormEnforcedAtTsNs: time.Now().UnixNano()}
			}
			return status.Error(codes.FailedPrecondition, "refused")
		}
		err := fs.removeEntry(path)
		if err == nil || errors.Is(err, os.ErrPermission) != protected {
			t.Errorf("rm, protected meanwhile %v: %v", protected, err)
		}
		if len(fake.deleteRequests()) != 1 {
			t.Errorf("%d deletes, want 1", len(fake.deleteRequests()))
		}
	}
}

func TestRemoveRefusesProtectedEntries(t *testing.T) {
	wormAt := time.Now().Add(-2 * time.Hour).UnixNano()
	tests := []struct {
		name    string
		path    string
		entry   *filer_pb.Entry
		refused bool
	}{
		{"legal hold", "/buckets/b/f.versions/v_1", lockedEntry("v_1", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}), true},
		{"compliance retention", "/buckets/b/f.versions/v_2", lockedEntry("v_2", map[string]string{s3_constants.ExtObjectLockModeKey: s3_constants.RetentionModeCompliance, s3_constants.ExtRetentionUntilDateKey: retainUntil(time.Hour)}), true},
		{"governance retention", "/buckets/b/f.versions/v_3", lockedEntry("v_3", map[string]string{s3_constants.ExtObjectLockModeKey: s3_constants.RetentionModeGovernance, s3_constants.ExtRetentionUntilDateKey: retainUntil(time.Hour)}), true},
		{"expired retention", "/buckets/b/f.versions/v_4", lockedEntry("v_4", map[string]string{s3_constants.ExtObjectLockModeKey: s3_constants.RetentionModeCompliance, s3_constants.ExtRetentionUntilDateKey: retainUntil(-time.Hour)}), false},
		{"legal hold off", "/buckets/b/f.versions/v_5", lockedEntry("v_5", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOff}), false},
		{"delete marker", "/buckets/b/f.versions/v_6", lockedEntry("v_6", map[string]string{s3_constants.ExtDeleteMarkerKey: "true", s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}), false},
		{"worm", "/buckets/worm/f", &filer_pb.Entry{Name: "f", WormEnforcedAtTsNs: wormAt}, true},
		{"worm retention elapsed", "/buckets/worm-1h/f", &filer_pb.Entry{Name: "f", WormEnforcedAtTsNs: wormAt}, false},
		{"worm not enforced yet", "/buckets/worm/g", &filer_pb.Entry{Name: "g"}, false},
		{"no worm rule", "/buckets/b/f", &filer_pb.Entry{Name: "f", WormEnforcedAtTsNs: wormAt}, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{tt.path: tt.entry})
			err := fs.removeEntry(tt.path)
			deletes := fake.deleteRequests()
			if tt.refused {
				if !errors.Is(err, os.ErrPermission) {
					t.Fatalf("rm: got %v, want os.ErrPermission", err)
				}
				if len(deletes) != 0 {
					t.Fatalf("rm of a protected entry reached the filer")
				}
				return
			}
			if err != nil {
				t.Fatalf("rm: %v", err)
			}
			if len(deletes) != 1 {
				t.Fatalf("got %d DeleteEntry calls, want 1", len(deletes))
			}
			for _, key := range []string{s3_constants.ExtLegalHoldKey, s3_constants.ExtObjectLockModeKey, s3_constants.ExtRetentionUntilDateKey} {
				got, ok := deletes[0].ExpectedExtended[key]
				if !ok || string(got) != string(tt.entry.Extended[key]) {
					t.Fatalf("ExpectedExtended[%s] = %q (present %v), want %q", key, got, ok, tt.entry.Extended[key])
				}
			}
		})
	}
}

func TestRmdirRefusesLockedDirectoryMarker(t *testing.T) {
	marker := lockedEntry("dir", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn})
	marker.IsDirectory = true
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{"/buckets/b/dir": marker})
	if err := fs.removeDir("/buckets/b/dir"); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("rmdir: got %v, want os.ErrPermission", err)
	}
	if len(fake.deleteRequests()) != 0 {
		t.Fatalf("rmdir of a locked directory marker reached the filer")
	}
}

func (f *lockTestFiler) AtomicRenameEntry(_ context.Context, req *filer_pb.AtomicRenameEntryRequest) (*filer_pb.AtomicRenameEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.renames = append(f.renames, req)
	return &filer_pb.AtomicRenameEntryResponse{}, nil
}

func (f *lockTestFiler) renameRequests() []*filer_pb.AtomicRenameEntryRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]*filer_pb.AtomicRenameEntryRequest(nil), f.renames...)
}

func TestRenameRefusesProtectedSourceAndTarget(t *testing.T) {
	held := func(name string) *filer_pb.Entry {
		return lockedEntry(name, map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn})
	}
	tests := []struct {
		name    string
		entries map[string]*filer_pb.Entry
		from    string
		to      string
		refused bool
	}{
		{"locked source", map[string]*filer_pb.Entry{"/buckets/b/f.versions/v_1": held("v_1")}, "/buckets/b/f.versions/v_1", "/buckets/b/moved", true},
		{"locked target", map[string]*filer_pb.Entry{"/buckets/b/x": {Name: "x"}, "/buckets/b/f.versions/v_1": held("v_1")}, "/buckets/b/x", "/buckets/b/f.versions/v_1", true},
		{"worm source", map[string]*filer_pb.Entry{"/buckets/worm/f": {Name: "f", WormEnforcedAtTsNs: time.Now().UnixNano()}}, "/buckets/worm/f", "/buckets/b/f", true},
		{"unprotected", map[string]*filer_pb.Entry{"/buckets/b/x": {Name: "x"}, "/buckets/b/y": {Name: "y"}}, "/buckets/b/x", "/buckets/b/y", false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			tt.entries["/buckets/b"] = &filer_pb.Entry{Name: "b", IsDirectory: true}
			tt.entries["/buckets/b/f.versions"] = &filer_pb.Entry{Name: "f.versions", IsDirectory: true}
			fs, fake := newLockTestServer(t, tt.entries)
			err := fs.renameEntry(tt.from, tt.to, true)
			renames := fake.renameRequests()
			if tt.refused {
				if !errors.Is(err, os.ErrPermission) {
					t.Fatalf("rename: got %v, want os.ErrPermission", err)
				}
				if len(renames) != 0 {
					t.Fatalf("rename of a protected entry reached the filer")
				}
				return
			}
			if err != nil {
				t.Fatalf("rename: %v", err)
			}
			if len(renames) != 1 || !renames[0].RefuseObjectLocked {
				t.Fatalf("got %d AtomicRenameEntry calls, want 1 that refuses locked objects", len(renames))
			}
		})
	}
}

func (f *lockTestFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.updateErr != nil {
		return nil, f.updateErr
	}
	if f.beforeUpdate != nil {
		f.beforeUpdate()
	}
	for _, c := range req.GetCondition().GetClauses() {
		current := f.entries[req.Directory+"/"+req.Entry.GetName()]
		if c.Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL || !proto.Equal(current, c.ExpectedEntry) {
			return nil, status.Error(codes.FailedPrecondition, "condition not met")
		}
	}
	f.updates++
	f.lastUpdate = req
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *lockTestFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if len(req.Mutations) > 0 || req.RouteKey != s3_constants.ObjectWriteRouteKeyPrefix+req.LockKey {
		return &filer_pb.ObjectTransactionResponse{Error: "want only a condition, at the write owner"}, nil
	}
	current, ok := f.atOwner[req.LockKey]
	if !ok {
		current = f.entries[req.LockKey]
	}
	for _, c := range req.GetCondition().GetClauses() {
		if v, ok := current.GetExtended()[c.ExtKey]; ok && string(v) == c.ExtValue {
			return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	return &filer_pb.ObjectTransactionResponse{}, nil
}

func TestWriteAndSetstatRefuseProtectedEntries(t *testing.T) {
	entries := map[string]*filer_pb.Entry{
		"/buckets/b":          {Name: "b", IsDirectory: true},
		"/buckets/b/held":     lockedEntry("held", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}),
		"/buckets/worm":       {Name: "worm", IsDirectory: true},
		"/buckets/worm/f":     {Name: "f", WormEnforcedAtTsNs: time.Now().UnixNano()},
		"/buckets/b/unlocked": {Name: "unlocked"},
	}
	fs, fake := newLockTestServer(t, entries)
	for _, p := range []string{"/b/held", "/worm/f"} {
		req := sftp.NewRequest("Put", p)
		if w, err := fs.newFileWriter(req); !errors.Is(err, os.ErrPermission) {
			if closer, ok := w.(io.Closer); ok {
				closer.Close()
			}
			t.Fatalf("overwrite of %s: got %v, want os.ErrPermission", p, err)
		}
		if err := fs.setFileStat("/buckets"+p, sftp.FileAttrFlags{}, &sftp.FileStat{}); !errors.Is(err, os.ErrPermission) {
			t.Fatalf("setstat of %s: got %v, want os.ErrPermission", p, err)
		}
	}
	if fake.updates != 0 {
		t.Fatalf("setstat of a protected entry reached the filer")
	}
	if err := fs.setFileStat("/buckets/b/unlocked", sftp.FileAttrFlags{}, &sftp.FileStat{}); err != nil {
		t.Fatalf("setstat of an unprotected entry: %v", err)
	}
	if _, ok := fake.lastUpdate.ExpectedExtended[s3_constants.ExtLegalHoldKey]; !ok {
		t.Fatalf("setstat is not pinned to the Object Lock state it checked")
	}
}

// Caching a remote-only file before a resize returns the path's current
// entry, which another client may have locked or replaced with an encrypted
// object since setstat checked the one it read.
func TestResizeRechecksDownloadedEntry(t *testing.T) {
	encrypted := sseEntries()["sse-s3.bin"]
	for name, c := range map[string]struct {
		cached *filer_pb.Entry
		want   error
	}{
		"locked":    {lockedEntry("remote", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}), os.ErrPermission},
		"encrypted": {encrypted, sftp.ErrSSHFxOpUnsupported},
	} {
		t.Run(name, func(t *testing.T) {
			remote := &filer_pb.RemoteEntry{RemoteSize: 6}
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
				"/buckets/b":        {Name: "b", IsDirectory: true},
				"/buckets/b/remote": {Name: "remote", Attributes: &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644}, RemoteEntry: remote},
			})
			cached := c.cached
			cached.Name, cached.Content, cached.RemoteEntry = "remote", nil, remote
			cached.Attributes = &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644}
			cached.Chunks = []*filer_pb.FileChunk{fileChunk("3,01", 0, 6)}
			fake.remote = map[string]*filer_pb.Entry{"/buckets/b/remote": cached}
			if err := fs.setFileStat("/buckets/b/remote", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 9}); !errors.Is(err, c.want) {
				t.Fatalf("grow after the download: got %v, want %v", err, c.want)
			}
			if fake.updates != 0 {
				t.Fatalf("resized the downloaded entry: %v", fake.lastUpdate.Entry)
			}
		})
	}
}

func TestRenameOntoItselfKeepsProtectedEntry(t *testing.T) {
	p := "/buckets/b/f.versions/v_1"
	fs, _ := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b/f.versions": {Name: "f.versions", IsDirectory: true},
		p:                       lockedEntry("v_1", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}),
	})
	if err := fs.renameEntry(p, p, true); err != nil {
		t.Fatalf("rename onto itself: %v", err)
	}
}

func (f *lockTestFiler) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: make(map[string]*filer_pb.Locations)}
	for _, vid := range req.VolumeIds {
		resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: f.volume}}}
	}
	return resp, nil
}

func TestRemoveReadsChunkedFilerConf(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte(lockTestFilerConf))
	}))
	defer volume.Close()
	conf := &filer_pb.Entry{
		Name:       "filer.conf",
		Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(lockTestFilerConf))},
		Chunks:     []*filer_pb.FileChunk{fileChunk("3,01", 0, int64(len(lockTestFilerConf)))},
	}
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/etc/seaweedfs/filer.conf": conf,
		"/buckets/worm/f":           {Name: "f", WormEnforcedAtTsNs: time.Now().UnixNano()},
	})
	fake.volume = volume.Listener.Addr().String()
	if err := fs.removeEntry("/buckets/worm/f"); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("rm under a WORM rule from a chunked filer.conf: got %v, want os.ErrPermission", err)
	}
}

func TestUploadRechecksTargetAtClose(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":     {Name: "b", IsDirectory: true},
		"/buckets/b/dir": {Name: "dir", IsDirectory: true},
		"/buckets/b/f":   {Name: "f"},
	})
	if w, err := fs.newFileWriter(sftp.NewRequest("Put", "/b/dir")); err == nil {
		w.(io.Closer).Close()
		t.Fatalf("upload onto a directory was accepted")
	}

	w, err := fs.newFileWriter(uploadRequest("/b/f"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := w.WriteAt([]byte("x"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	fake.mu.Lock()
	fake.entries["/buckets/b/f"] = lockedEntry("f", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn})
	fake.entries["/buckets/b/f"].Attributes = &filer_pb.FuseAttributes{FileMode: 0644, Uid: 1000}
	fake.mu.Unlock()
	if err := w.(io.Closer).Close(); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("close after a hold was set: got %v, want os.ErrPermission", err)
	}
}

func (f *lockTestFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.mu.Lock()
	var children []*filer_pb.Entry
	for p, entry := range f.entries {
		if dir, name := path.Split(p); strings.TrimSuffix(dir, "/") == req.Directory && name > req.StartFromFileName {
			children = append(children, entry)
		}
	}
	f.mu.Unlock()
	sort.Slice(children, func(i, j int) bool { return children[i].Name < children[j].Name })
	for _, entry := range children {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func TestRenameRefusesDirectoryHoldingProtectedEntries(t *testing.T) {
	tests := []struct {
		name    string
		dir     string
		child   *filer_pb.Entry
		refused bool
	}{
		{"locked version below", "/buckets/b/d", lockedEntry("v_1", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}), true},
		{"under a WORM rule", "/buckets/worm/d", &filer_pb.Entry{Name: "v_1"}, true},
		{"unprotected", "/buckets/b/d", lockedEntry("v_1", map[string]string{s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOff}), false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			parent := path.Dir(tt.dir)
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
				parent:                     {Name: path.Base(parent), IsDirectory: true},
				tt.dir:                     {Name: "d", IsDirectory: true},
				tt.dir + "/f.versions":     {Name: "f.versions", IsDirectory: true},
				tt.dir + "/f.versions/v_1": tt.child,
				"/buckets/b":               {Name: "b", IsDirectory: true},
			})
			err := fs.renameEntry(tt.dir, "/buckets/b/moved", true)
			if tt.refused {
				if !errors.Is(err, os.ErrPermission) {
					t.Fatalf("rename: got %v, want os.ErrPermission", err)
				}
				if len(fake.renameRequests()) != 0 {
					t.Fatalf("rename of a protected subtree reached the filer")
				}
				return
			}
			if err != nil {
				t.Fatalf("rename: %v", err)
			}
		})
	}
}

func TestPutFileAppliesBucketDefaultRetention(t *testing.T) {
	bucket := func(name string, extended map[string]string) *filer_pb.Entry {
		entry := lockedEntry(name, extended)
		entry.IsDirectory = true
		return entry
	}
	entries := map[string]*filer_pb.Entry{
		"/buckets/days":       bucket("days", map[string]string{s3_constants.ExtObjectLockEnabledKey: s3_constants.ObjectLockEnabled, s3_constants.ExtObjectLockDefaultModeKey: s3_constants.RetentionModeGovernance, s3_constants.ExtObjectLockDefaultDaysKey: "2"}),
		"/buckets/years":      bucket("years", map[string]string{s3_constants.ExtObjectLockEnabledKey: s3_constants.ObjectLockEnabled, s3_constants.ExtObjectLockDefaultModeKey: s3_constants.RetentionModeCompliance, s3_constants.ExtObjectLockDefaultYearsKey: "1"}),
		"/buckets/no-default": bucket("no-default", map[string]string{s3_constants.ExtObjectLockEnabledKey: s3_constants.ObjectLockEnabled}),
		"/buckets/plain":      bucket("plain", nil),
	}
	for p, entry := range maps.Clone(entries) {
		entries[strings.TrimPrefix(p, "/buckets")] = entry // for the buckets folder "/"
	}
	fs, _ := newLockTestServer(t, entries)
	var gotHeader http.Header
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		gotHeader = r.Header.Clone()
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	_, grpcPort, _ := net.SplitHostPort(fs.filerAddr.ToGrpcAddress())
	fs.filerAddr = pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://") + "." + grpcPort)

	now := time.Now()
	tests := []struct {
		path        string
		mode        string
		retainUntil time.Time
	}{
		{"/buckets/days/a/b.txt", s3_constants.RetentionModeGovernance, now.AddDate(0, 0, 2)},
		{"/buckets/years/f", s3_constants.RetentionModeCompliance, now.AddDate(1, 0, 0)},
		{"/buckets/no-default/f", "", time.Time{}},
		{"/buckets/plain/f", "", time.Time{}},
		{"/buckets/missing/f", "", time.Time{}},
		{"/buckets/days", "", time.Time{}},
		{"/home/days/f", "", time.Time{}},
	}
	for _, bucketsDir := range []string{"/buckets", "/buckets/", "//buckets", "/"} {
		fs.bucketsDir = bucketsDir
		for _, tt := range tests {
			if bucketsDir == "/" {
				tt.path = strings.TrimPrefix(tt.path, "/buckets")
			}
			gotHeader = nil
			if err := fs.putFile(tt.path, strings.NewReader("data"), nil, 0644, nil); err != nil {
				t.Fatalf("putFile %s: %v", tt.path, err)
			}
			mode := gotHeader[s3_constants.ExtObjectLockModeKey]
			until := gotHeader[s3_constants.ExtRetentionUntilDateKey]
			if tt.mode == "" {
				if mode != nil || until != nil {
					t.Errorf("%s %s: got retention %v until %v, want none", fs.bucketsDir, tt.path, mode, until)
				}
				continue
			}
			if len(mode) != 1 || mode[0] != tt.mode {
				t.Errorf("%s %s: mode %v, want %s", fs.bucketsDir, tt.path, mode, tt.mode)
			}
			if len(until) != 1 {
				t.Errorf("%s: retain-until %v", tt.path, until)
				continue
			}
			sec, err := strconv.ParseInt(until[0], 10, 64)
			if err != nil || sec < tt.retainUntil.Unix()-5 || sec > tt.retainUntil.Unix()+5 {
				t.Errorf("%s: retain-until %s, want about %d", tt.path, until[0], tt.retainUntil.Unix())
			}
		}
	}
}

// chmod sends only permission bits: the stored type must stay, or the filer
// refuses to turn a folder into a file.
func TestChmodKeepsEntryType(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/d": {Name: "d", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0o700)}},
		"/buckets/f": {Name: "f", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644}},
	})
	for _, c := range []struct {
		path string
		sent uint32
		want os.FileMode
	}{
		{"/buckets/d", 0o1750, os.ModeDir | os.ModeSticky | 0o750},
		{"/buckets/f", 0o600, 0o600},
	} {
		if err := fs.setFileStat(c.path, sftp.FileAttrFlags{Permissions: true}, &sftp.FileStat{Mode: c.sent}); err != nil {
			t.Fatalf("chmod %s: %v", c.path, err)
		}
		if got := os.FileMode(fake.lastUpdate.GetEntry().GetAttributes().GetFileMode()); got != c.want {
			t.Errorf("chmod %s stored mode %v, want %v", c.path, got, c.want)
		}
	}
}

func TestSetstatRefusesResizeInReadOnlyLocation(t *testing.T) {
	entries := map[string]*filer_pb.Entry{
		"/etc/seaweedfs/filer.conf": {Name: "filer.conf", Content: []byte(`{"locations":[{"locationPrefix":"/buckets/ro/","readOnly":true}]}`), Attributes: &filer_pb.FuseAttributes{}},
		"/buckets/ro":               {Name: "ro", IsDirectory: true},
		"/buckets/ro/f":             {Name: "f", Content: []byte("original"), Attributes: &filer_pb.FuseAttributes{FileSize: 8, FileMode: 0644, Uid: 1000}},
		"/buckets/ro/short":         {Name: "short", Content: []byte("original"), Attributes: &filer_pb.FuseAttributes{FileSize: 4, FileMode: 0644, Uid: 1000}},
		"/buckets/b":                {Name: "b", IsDirectory: true},
		"/buckets/b/f":              {Name: "f", Content: []byte("original"), Attributes: &filer_pb.FuseAttributes{FileSize: 8, FileMode: 0644, Uid: 1000}},
	}
	fs, fake := newLockTestServer(t, entries)
	for _, size := range []uint64{0, 100} {
		err := fs.setFileStat("/buckets/ro/f", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: size})
		if !errors.Is(err, os.ErrPermission) {
			t.Fatalf("resize to %d in a read-only location: got %v, want os.ErrPermission", size, err)
		}
	}
	// the recorded size, but the inline content past it would be cut
	if err := fs.setFileStat("/buckets/ro/short", sftp.FileAttrFlags{Size: true}, &sftp.FileStat{Size: 4}); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("cut of inline content in a read-only location: got %v, want os.ErrPermission", err)
	}
	if fake.updates != 0 {
		t.Fatalf("a resize in a read-only location reached the filer")
	}
	for _, tc := range []struct {
		path  string
		flags sftp.FileAttrFlags
		attrs sftp.FileStat
	}{
		{"/buckets/ro/f", sftp.FileAttrFlags{Size: true}, sftp.FileStat{Size: 8}},
		{"/buckets/ro/f", sftp.FileAttrFlags{Permissions: true}, sftp.FileStat{Mode: 0600}},
		{"/buckets/b/f", sftp.FileAttrFlags{Size: true}, sftp.FileStat{Size: 0}},
	} {
		if err := fs.setFileStat(tc.path, tc.flags, &tc.attrs); err != nil {
			t.Errorf("setstat of %s with %+v: %v", tc.path, tc.flags, err)
		}
	}
}

// The filer refuses an upload over a file that was locked after the check at
// Close.
func TestUploadRefusedByTheFiler(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f"},
	})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		if r.URL.Query().Get("refuseObjectLocked") == "true" {
			w.WriteHeader(http.StatusForbidden)
		}
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	_, grpcPort, _ := net.SplitHostPort(fs.filerAddr.ToGrpcAddress())
	fs.filerAddr = pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://") + "." + grpcPort)

	w, err := fs.newFileWriter(uploadRequest("/b/f"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := w.WriteAt([]byte("x"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.(io.Closer).Close(); !errors.Is(err, os.ErrPermission) {
		t.Fatalf("close: got %v, want os.ErrPermission", err)
	}
	if fake.updates != 0 {
		t.Fatalf("a refused upload changed the attributes of the file")
	}
}

// The attributes of an upload are set on the entry as it is then: a hold set
// since it was read stays, and a file that replaced the upload is not changed.
func TestUploadedStatKeepsLaterChanges(t *testing.T) {
	const p = "/buckets/b/f"
	for _, c := range []struct {
		name    string
		later   *filer_pb.Entry
		updates int
	}{
		{"hold", lockedEntry("f", map[string]string{extUploadIdKey: "mine", s3_constants.ExtLegalHoldKey: s3_constants.LegalHoldOn}), 1},
		{"another upload", lockedEntry("f", map[string]string{extUploadIdKey: "other"}), 0},
		{"another file", lockedEntry("f", nil), 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{p: lockedEntry("f", map[string]string{extUploadIdKey: "mine"})})
			c.later.Attributes = &filer_pb.FuseAttributes{FileMode: 0644, Uid: 7}
			fake.beforeUpdate = func() { fake.entries[p] = c.later }
			if err := fs.setUploadedStat(p, "mine", fs.currentPrincipal(), nil); err != nil {
				t.Fatalf("set attributes: %v", err)
			}
			if fake.updates != c.updates {
				t.Fatalf("%d updates, want %d", fake.updates, c.updates)
			}
			if got := fake.lastUpdate.GetEntry(); c.updates > 0 && (got.Attributes.Uid != 1000 || string(got.Extended[s3_constants.ExtLegalHoldKey]) != s3_constants.LegalHoldOn) {
				t.Fatalf("stored %v, want the new owner and the hold", got)
			} else if _, marked := got.GetExtended()[extUploadIdKey]; marked {
				t.Fatalf("the id of the upload stays on the entry")
			}
		})
	}
}

// A filer can show the entry from before an upload that the write owner has
// stored. That is not a file that replaced the upload.
func TestUploadedStatWaitsForTheUpload(t *testing.T) {
	const p = "/buckets/b/f"
	upload := func(id string) *filer_pb.Entry {
		e := lockedEntry("f", map[string]string{extUploadIdKey: id})
		e.Attributes = &filer_pb.FuseAttributes{FileMode: 0644}
		return e
	}
	for _, c := range []struct {
		name    string
		shown   *filer_pb.Entry // by the filer, before it has replayed the owner
		atOwner *filer_pb.Entry
		arrives bool
		updates int
		wantErr error
	}{
		{"over a file", lockedEntry("f", nil), upload("mine"), true, 1, nil},
		{"over an upload", upload("earlier"), upload("mine"), true, 1, nil},
		{"new file", nil, upload("mine"), true, 1, nil},
		{"never shown", lockedEntry("f", nil), upload("mine"), false, 0, errUploadNotShown},
		{"new file never shown", nil, upload("mine"), false, 0, errUploadNotShown},
		{"replaced at the owner", lockedEntry("f", nil), upload("later"), false, 0, nil},
		{"removed", nil, nil, false, 0, os.ErrNotExist},
	} {
		t.Run(c.name, func(t *testing.T) {
			entries := map[string]*filer_pb.Entry{}
			if c.shown != nil {
				entries[p] = c.shown
			}
			fs, fake := newLockTestServer(t, entries)
			if c.atOwner != nil {
				fake.atOwner = map[string]*filer_pb.Entry{p: c.atOwner}
			}
			lookups := 0
			fake.afterLookup = func(string) {
				if lookups++; c.arrives && lookups == 2 {
					fake.entries[p] = c.atOwner
				}
			}
			if err := fs.setUploadedStat(p, "mine", fs.currentPrincipal(), nil); !errors.Is(err, c.wantErr) {
				t.Fatalf("got %v, want %v", err, c.wantErr)
			}
			if fake.updates != c.updates {
				t.Fatalf("%d updates, want %d", fake.updates, c.updates)
			}
			if c.updates > 0 && fake.lastUpdate.Entry.Attributes.Uid != 1000 {
				t.Fatalf("stored %v, want the new owner", fake.lastUpdate.Entry)
			}
		})
	}
}

// The data of a sparse upload ends before the file does. Close fails if that
// size could not be stored.
func TestSparseUploadFailsWithoutItsSize(t *testing.T) {
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{
		"/buckets/b":   {Name: "b", IsDirectory: true},
		"/buckets/b/f": {Name: "f"},
	})
	ts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		fake.mu.Lock()
		fake.atOwner = map[string]*filer_pb.Entry{r.URL.Path: lockedEntry("f", map[string]string{extUploadIdKey: r.Header.Get(extUploadIdKey)})}
		fake.mu.Unlock()
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(ts.Close)
	_, grpcPort, _ := net.SplitHostPort(fs.filerAddr.ToGrpcAddress())
	fs.filerAddr = pb.ServerAddress(strings.TrimPrefix(ts.URL, "http://") + "." + grpcPort)

	w, err := fs.newFileWriter(uploadRequest("/b/f"))
	if err != nil {
		t.Fatalf("open: %v", err)
	}
	if _, err := w.WriteAt([]byte("x"), 0); err != nil {
		t.Fatalf("write: %v", err)
	}
	if err := w.(*SeaweedSftpFileWriter).tmpFile.Truncate(1 << 20); err != nil {
		t.Fatalf("truncate: %v", err)
	}
	if err := w.(io.Closer).Close(); !errors.Is(err, errUploadNotShown) {
		t.Fatalf("close: got %v, want %v", err, errUploadNotShown)
	}
}

// Under a TTL rule, a file that keeps an old mtime lives as long as any other.
func TestUploadWithOldMtimeUnderTtl(t *testing.T) {
	const p = "/buckets/b/f"
	now := time.Now()
	stored := &filer.Entry{FullPath: p, Attr: filer.Attr{Crtime: now, Mtime: now, Mode: 0644}, Extended: map[string][]byte{extUploadIdKey: []byte("mine")}}
	stored.ApplyStorageTtl(3600)
	fs, fake := newLockTestServer(t, map[string]*filer_pb.Entry{p: stored.ToProtoEntry()})
	old := uint32(now.AddDate(-1, 0, 0).Unix())
	stats := []fileStat{{flags: sftp.FileAttrFlags{Acmodtime: true}, attrs: &sftp.FileStat{Mtime: old, Atime: old}}}
	if err := fs.setUploadedStat(p, "mine", nil, stats); err != nil {
		t.Fatalf("set attributes: %v", err)
	}
	got := fake.lastUpdate.GetEntry()
	if got.GetAttributes().GetMtime() != int64(old) || got.GetAttributes().GetTtlSec() != 3600 {
		t.Fatalf("stored %v, want the old mtime and the TTL", got)
	}
	if got.IsExpired() {
		t.Fatalf("the new file has expired: %v", got)
	}
}
