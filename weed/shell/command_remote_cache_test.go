package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage/yandex"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// mountFiler keeps the entries of a remote mount by path, and answers a lookup
// that misses without asking the remote, as -remoteLazyFetch=false does.
type mountFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu        sync.Mutex
	entries   map[util.FullPath]*filer_pb.Entry
	remote    *objectRemote
	fetches   []string // the misses -remoteLazyFetch would have asked the remote for
	lists     []string
	refused   []string // the names of files whose create, update and delete fail
	writeOnce bool     // why they fail
}

func (f *mountFiler) children(dir string) (children []*filer_pb.Entry) {
	for path, entry := range f.entries {
		if parent, _ := path.DirAndName(); parent == dir {
			children = append(children, entry)
		}
	}
	return
}

func (f *mountFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream grpc.ServerStreamingServer[filer_pb.ListEntriesResponse]) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.lists = append(f.lists, string(util.NormalizePath(req.Directory)))
	if req.StartFromFileName != "" {
		return nil
	}
	for _, entry := range f.children(string(util.NormalizePath(req.Directory))) {
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (f *mountFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	path := util.JoinPath(req.Directory, req.Name)
	entry, found := f.entries[path]
	if !found {
		if !req.SkipRemoteFetch {
			f.fetches = append(f.fetches, string(path))
		}
		return nil, filer_pb.ErrNotFound
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (f *mountFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if slices.Contains(f.refused, req.Entry.Name) {
		return nil, errors.New("read-only store")
	}
	path := util.JoinPath(req.Directory, req.Entry.Name)
	if f.entries[path] != nil && req.OExcl {
		return &filer_pb.CreateEntryResponse{Error: "exists", ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS}, nil
	}
	f.entries[path] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

func (f *mountFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if slices.Contains(f.refused, req.Entry.Name) {
		return nil, errors.New("read-only store")
	}
	path := util.JoinPath(req.Directory, req.Entry.Name)
	for _, clause := range req.GetCondition().GetClauses() {
		if !proto.Equal(clause.ExpectedEntry, f.entries[path]) {
			return nil, status.Error(codes.FailedPrecondition, "precondition failed")
		}
	}
	f.entries[path] = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

// ObjectTransaction deletes an entry on which the condition holds.
func (f *mountFiler) ObjectTransaction(_ context.Context, req *filer_pb.ObjectTransactionRequest) (*filer_pb.ObjectTransactionResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	deletion := req.Mutations[0]
	path := util.JoinPath(deletion.Directory, deletion.Name)
	for _, clause := range req.GetCondition().GetClauses() {
		if !proto.Equal(clause.ExpectedEntry, f.entries[path]) {
			return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	if slices.Contains(f.refused, deletion.Name) {
		if f.writeOnce {
			return &filer_pb.ObjectTransactionResponse{Error: "mutation 0: read only", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
		}
		return &filer_pb.ObjectTransactionResponse{Error: "mutation 0: read-only store"}, nil
	}
	if !deletion.IsRecursive && len(f.children(string(path))) > 0 {
		return &filer_pb.ObjectTransactionResponse{Error: "mutation 0: fail to delete non-empty folder: " + string(path)}, nil
	}
	delete(f.entries, path)
	if !deletion.KeepRemoteObject {
		delete(f.remote.etags, strings.TrimPrefix(string(path), "/mnt"))
	}
	return &filer_pb.ObjectTransactionResponse{}, nil
}

func (f *mountFiler) CacheRemoteObjectToLocalCluster(_ context.Context, req *filer_pb.CacheRemoteObjectToLocalClusterRequest) (*filer_pb.CacheRemoteObjectToLocalClusterResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	entry := f.entries[util.JoinPath(req.Directory, req.Name)]
	if len(entry.Chunks) == 0 {
		entry.Chunks = []*filer_pb.FileChunk{{FileId: "cached " + entry.RemoteEntry.RemoteETag}}
		entry.RemoteEntry.LastLocalSyncTsNs = 1
	}
	return &filer_pb.CacheRemoteObjectToLocalClusterResponse{Entry: entry}, nil
}

// see describes the entry at path: the version it mirrors, and its chunks.
func (f *mountFiler) see(path util.FullPath) string {
	entry, found := f.entries[path]
	if !found {
		return "none"
	}
	if entry.IsDirectory {
		return "directory"
	}
	var chunks []string
	for _, chunk := range entry.Chunks {
		chunks = append(chunks, chunk.FileId)
	}
	return fmt.Sprintf("%s [%s]", entry.GetRemoteEntry().GetRemoteETag(), strings.Join(chunks, ","))
}

// objectRemote lists its objects as the object stores do: by key prefix, files
// only, with the marker object of a directory as a key ending in a slash. A
// stat takes the key as the path without its leading slash.
type objectRemote struct {
	remote_storage.RemoteStorageClient
	etags   map[string]string
	statErr error
	// what happens before a listing, and between its read and the visits
	beforeListing, duringListing func()
}

func (r *objectRemote) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return r, nil
}

func (r *objectRemote) HasBucket() bool { return true }

func (r *objectRemote) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	if r.statErr != nil {
		return nil, r.statErr
	}
	if etag, found := r.etags["/"+loc.Path[1:]]; found {
		return remoteStamp(etag), nil
	}
	return nil, remote_storage.ErrRemoteObjectNotFound
}

func (r *objectRemote) Traverse(loc *remote_pb.RemoteStorageLocation, visit remote_storage.VisitFunc) error {
	if r.beforeListing != nil {
		r.beforeListing()
	}
	listed := maps.Clone(r.etags)
	if r.duringListing != nil {
		r.duringListing()
	}
	for key, etag := range listed {
		if !strings.HasPrefix(key, loc.Path) {
			continue
		}
		dir, name := util.FullPath(key).DirAndName()
		if err := visit(dir, name, false, remoteStamp(etag)); err != nil {
			return err
		}
	}
	return nil
}

// ListDirectory serves a bucket without directories.
func (r *objectRemote) ListDirectory(_ context.Context, loc *remote_pb.RemoteStorageLocation, visit remote_storage.VisitFunc) error {
	return r.Traverse(loc, visit)
}

func remoteStamp(etag string) *filer_pb.RemoteEntry {
	return &filer_pb.RemoteEntry{StorageName: "r", RemoteETag: etag, RemoteMtime: 100, RemoteSize: 3}
}

// mountedFile is a file of the mount that mirrors the version etag, with the
// given chunks. A local write takes away the stamp of the last sync.
func mountedFile(etag string, chunks ...string) *filer_pb.Entry {
	entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: 100, FileSize: 3}, RemoteEntry: remoteStamp(etag)}
	for _, fileId := range chunks {
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fileId})
		if strings.HasPrefix(fileId, "cached") {
			entry.RemoteEntry.LastLocalSyncTsNs = 1
		}
	}
	return entry
}

var mountFilers atomic.Int64

func newMountFiler(t *testing.T, local map[string]*filer_pb.Entry, remote map[string]string) (*mountFiler, *remote_pb.RemoteConf, *remote_pb.RemoteStorageLocation) {
	t.Helper()
	fake := &mountFiler{entries: make(map[util.FullPath]*filer_pb.Entry), remote: &objectRemote{etags: remote}}
	for path, entry := range local {
		fake.write(path, entry)
	}
	// clients are cached by their configuration, so each run of a test needs its own
	conf := &remote_pb.RemoteConf{Name: fmt.Sprintf("%s-%d", t.Name(), mountFilers.Add(1)), Type: t.Name()}
	remote_storage.RemoteStorageClientMakers[conf.Type] = fake.remote
	t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, conf.Type) })
	return fake, conf, &remote_pb.RemoteStorageLocation{Name: conf.Name, Bucket: "b", Path: "/"}
}

func (f *mountFiler) Ping(context.Context, *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	return &filer_pb.PingResponse{StartTimeNs: time.Now().UnixNano()}, nil
}

func (f *mountFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets"}, nil
}

// write puts the entry at path, or nothing if it is nil.
func (f *mountFiler) write(path string, entry *filer_pb.Entry) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if entry == nil {
		delete(f.entries, util.FullPath(path))
		return
	}
	entry.Name = util.FullPath(path).Name()
	f.entries[util.FullPath(path)] = entry
}

func syncRemoteCache(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, dir string, conf *remote_pb.RemoteConf, deleteLocalExtra, dryRun bool) error {
	return (&commandRemoteCache{}).doComprehensiveSync(env, out, "/mnt", loc, util.FullPath(dir), conf, true, deleteLocalExtra, 1, 0, 0, dryRun, newFileFilter(flag.NewFlagSet("remote.cache", flag.ContinueOnError)))
}

func runRemoteCache(t *testing.T, local map[string]*filer_pb.Entry, remote map[string]string, dir string, deleteLocalExtra, dryRun bool, refused ...string) (*mountFiler, string, error) {
	t.Helper()
	fake, conf, loc := newMountFiler(t, local, remote)
	fake.refused = refused
	var out strings.Builder
	err := syncRemoteCache(newFsDuTestCommandEnv(t, fake), &out, loc, dir, conf, deleteLocalExtra, dryRun)
	return fake, out.String(), err
}

func TestRemoteCacheSyncsAMount(t *testing.T) {
	// remote.mount and remote.meta.sync mark the directories they create
	directory := func() *filer_pb.Entry {
		return &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 100}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r"}}
	}
	localOnly := mountedFile("", "written")
	localOnly.RemoteEntry = nil

	for _, tc := range []struct {
		name         string
		local        *filer_pb.Entry
		remoteETag   string
		want         string
		wantIfDelete string
	}{
		{name: "cached", local: mountedFile("v1", "cached v1"), remoteETag: "v1", want: "v1 [cached v1]"},
		{name: "not cached yet", local: mountedFile("v1"), remoteETag: "v1", want: "v1 [cached v1]"},
		{name: "written locally, not uploaded yet", local: mountedFile("v1", "written"), remoteETag: "v1", want: "v1 [written]"},
		{name: "uploaded, then listed without the quotes of its ETag", local: mountedFile(`"v1"`, "cached v1"), remoteETag: "v1", want: `"v1" [cached v1]`},
		{name: "changed on the remote", local: mountedFile("v1", "cached v1"), remoteETag: "v2", want: "v2 [cached v2]"},
		{name: "new on the remote", remoteETag: "v1", want: "v1 [cached v1]"},
		{name: "a local file with the name of a remote one", local: localOnly, remoteETag: "v1", want: " [written]"},
		{name: "gone from the remote", local: mountedFile("v1", "cached v1"), want: "v1 [cached v1]", wantIfDelete: "none"},
		{name: "a directory with the name of a remote file", local: directory(), remoteETag: "v1", want: "directory"},
	} {
		for _, deleteLocalExtra := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/deleteLocalExtra=%v", tc.name, deleteLocalExtra), func(t *testing.T) {
				local := map[string]*filer_pb.Entry{
					"/mnt/sub":       directory(),
					"/mnt/sub/other": mountedFile("v1", "cached v1"),
					"/mnt/empty":     directory(),
				}
				remote := map[string]string{"/sub/": "marker", "/sub/other": "v1", "/empty/": "marker", "/new/": "marker"}
				if tc.local != nil {
					local["/mnt/sub/f"] = proto.Clone(tc.local).(*filer_pb.Entry)
				}
				if tc.remoteETag != "" {
					remote["/sub/f"] = tc.remoteETag
				}

				fake, output, err := runRemoteCache(t, local, remote, "/mnt", deleteLocalExtra, false)
				require.NoError(t, err, output)

				want := tc.want
				if deleteLocalExtra && tc.wantIfDelete != "" {
					want = tc.wantIfDelete
				}
				require.Equal(t, want, fake.see("/mnt/sub/f"), output)
				if strings.Contains(output, "/mnt/sub/f... skipped") {
					require.NotContains(t, output, "Caching /mnt/sub/f...", output)
				}
				require.Equal(t, "v1 [cached v1]", fake.see("/mnt/sub/other"), output)
				require.Equal(t, "directory", fake.see("/mnt/sub"), output)
				require.Equal(t, "directory", fake.see("/mnt/empty"), output)
				require.Equal(t, "none", fake.see("/mnt/new"), output)
			})
		}
	}
}

func TestRemoteCacheSyncsAFile(t *testing.T) {
	localOnly := mountedFile("", "written")
	localOnly.RemoteEntry = nil

	for _, tc := range []struct {
		name       string
		local      *filer_pb.Entry
		remoteETag string
		want       string
		wantErr    string
	}{
		{name: "cached", local: mountedFile("v1", "cached v1"), remoteETag: "v1", want: "v1 [cached v1]"},
		{name: "not cached yet", local: mountedFile("v1"), remoteETag: "v1", want: "v1 [cached v1]"},
		{name: "written locally, not uploaded yet", local: mountedFile("v1", "written"), remoteETag: "v1", want: "v1 [written]"},
		{name: "uploaded, then stat'd without the quotes of its ETag", local: mountedFile(`"v1"`, "cached v1"), remoteETag: "v1", want: `"v1" [cached v1]`},
		{name: "changed on the remote", local: mountedFile("v1", "cached v1"), remoteETag: "v2", want: "v2 [cached v2]"},
		{name: "gone from the remote", local: mountedFile("v1", "cached v1"), want: "v1 [cached v1]", wantErr: "remote object not found"},
		{name: "a local file with the name of a remote one", local: localOnly, remoteETag: "v1", want: " [written]"},
	} {
		for dir, deleteLocalExtra := range map[string]bool{"/mnt/sub/f": true, "/mnt/sub/f/": false} {
			t.Run(fmt.Sprintf("%s/deleteLocalExtra=%v", tc.name, deleteLocalExtra), func(t *testing.T) {
				local := map[string]*filer_pb.Entry{
					"/mnt/sub/f":  proto.Clone(tc.local).(*filer_pb.Entry),
					"/mnt/sub/f2": mountedFile("v1", "cached v1"),
				}
				remote := map[string]string{"/sub/f2": "v2"}
				if tc.remoteETag != "" {
					remote["/sub/f"] = tc.remoteETag
				}

				fake, output, err := runRemoteCache(t, local, remote, dir, deleteLocalExtra, false)

				if tc.wantErr == "" {
					require.NoError(t, err, output)
				} else {
					require.ErrorContains(t, err, tc.wantErr, output)
				}
				require.Equal(t, tc.want, fake.see("/mnt/sub/f"), output)
				if strings.Contains(output, "/mnt/sub/f... skipped") {
					require.NotContains(t, output, "Caching /mnt/sub/f...", output)
				}
				require.Equal(t, "v1 [cached v1]", fake.see("/mnt/sub/f2"), output)
				require.NotContains(t, fake.lists, "/mnt/sub/f", output)
			})
		}
	}
}

// The age filters go by the creation time, which for a file only the remote
// has is its modification time there.
func TestRemoteCacheSetsTheCreationTimeOfAnImportedFile(t *testing.T) {
	fake, _, err := runRemoteCache(t, map[string]*filer_pb.Entry{}, map[string]string{"/f": "v1"}, "/mnt", false, false)
	if err != nil {
		t.Fatal(err)
	}
	entry := fake.entries["/mnt/f"]
	if entry == nil || entry.Attributes.Crtime != 100 {
		t.Fatalf("imported entry %v, want creation time 100", entry)
	}
}

// The first run already selects a new file by the creation time it gives it.
func TestRemoteCacheSelectsANewFileByItsAge(t *testing.T) {
	fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{}, map[string]string{"/f": "v1"})
	filter := newFileFilter(flag.NewFlagSet("remote.cache", flag.ContinueOnError))
	*filter.maxAge = filter.now - 50 // the remote file is of second 100
	var out strings.Builder
	if err := new(commandRemoteCache).doComprehensiveSync(newFsDuTestCommandEnv(t, fake), &out, "/mnt", loc, "/mnt", conf, true, false, 1, 0, 0, true, filter); err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(out.String(), "CACHE: /mnt/f") {
		t.Fatalf("the file is not selected:\n%s", out.String())
	}
}

// The fake filer imports nothing on lookup, as -remoteLazyFetch=false does.
func TestRemoteCacheOfAFileOnlyTheRemoteHas(t *testing.T) {
	for _, deleteLocalExtra := range []bool{true, false} {
		for _, dryRun := range []bool{true, false} {
			fake, output, err := runRemoteCache(t, nil, map[string]string{"/f": "v1", "/f2": "v1"}, "/mnt/f", deleteLocalExtra, dryRun)
			require.NoError(t, err, output)
			require.NotContains(t, output, "/mnt/f2", output)
			require.Empty(t, fake.lists, output)
			require.Equal(t, "none", fake.see("/mnt/f2"), output)
			if dryRun {
				require.Contains(t, output, "UPDATE: /mnt/f\n")
				require.Contains(t, output, "CACHE: /mnt/f\n")
				require.Empty(t, fake.fetches, output)
				require.Equal(t, "none", fake.see("/mnt/f"), output)
			} else {
				require.Equal(t, "v1 [cached v1]", fake.see("/mnt/f"), output)
			}
		}
	}
}

// The filer imports a file it does not know when it is looked up. If the remote
// has a directory there, it does not.
func TestRemoteCacheOfAPathTheFilerDoesNotKnow(t *testing.T) {
	for _, dryRun := range []bool{true, false} {
		fake, output, err := runRemoteCache(t, nil, map[string]string{"/new/f": "v1", "/new2/f": "v1"}, "/mnt/new", true, dryRun)
		require.NoError(t, err, output)
		if dryRun {
			require.Contains(t, output, "UPDATE: /mnt/new/f\n")
			require.Contains(t, output, "CACHE: /mnt/new/f\n")
			require.Empty(t, fake.fetches, output)
			continue
		}
		require.Contains(t, fake.fetches, "/mnt/new", output)
		require.Equal(t, "v1 [cached v1]", fake.see("/mnt/new/f"), output)
		require.Equal(t, "none", fake.see("/mnt/new2/f"), output)
	}
}

// A bucket mounted whole syncs while the filer has no directory for it.
func TestRemoteCacheOfABucketRootTheFilerDoesNotKnow(t *testing.T) {
	for _, dryRun := range []bool{true, false} {
		fake, output, err := runRemoteCache(t, nil, map[string]string{"/f": "v1"}, "/mnt", true, dryRun)
		require.NoError(t, err, output)
		if dryRun {
			require.Contains(t, output, "UPDATE: /mnt/f\n")
			continue
		}
		require.Equal(t, "v1 [cached v1]", fake.see("/mnt/f"), output)
	}
}

// A stat that fails for another reason than a missing object is reported when
// a listing finds nothing either. A directory that lists is synced.
func TestRemoteCacheOfAPathWhoseStatFails(t *testing.T) {
	for _, tc := range []struct {
		statErr error
		remote  map[string]string
		dir     string
		wantErr bool
	}{
		{errors.New("access denied"), map[string]string{"/f": "v1"}, "/mnt/f", true},
		{errors.New("access denied"), map[string]string{"/new/f": "v1"}, "/mnt/new", false},
		{fmt.Errorf("stat yandex /new: %w", yandex.ErrDirectory), map[string]string{"/new/f": "v1"}, "/mnt/new", false},
	} {
		for _, dryRun := range []bool{true, false} {
			fake := &mountFiler{entries: make(map[util.FullPath]*filer_pb.Entry)}
			conf := &remote_pb.RemoteConf{Name: tc.dir, Type: t.Name()}
			remote_storage.RemoteStorageClientMakers[conf.Type] = &objectRemote{etags: tc.remote, statErr: tc.statErr}
			var out strings.Builder
			err := (&commandRemoteCache{}).doComprehensiveSync(newFsDuTestCommandEnv(t, fake), &out, "/mnt", &remote_pb.RemoteStorageLocation{Name: conf.Name, Bucket: "b", Path: "/"},
				util.FullPath(tc.dir), conf, true, true, 1, 0, 0, dryRun, newFileFilter(flag.NewFlagSet("remote.cache", flag.ContinueOnError)))
			delete(remote_storage.RemoteStorageClientMakers, conf.Type)
			output := out.String()
			if tc.wantErr {
				require.ErrorContains(t, err, tc.statErr.Error(), output)
				require.Empty(t, fake.lists, output)
				require.Empty(t, fake.entries, output)
				continue
			}
			require.NoError(t, err, output)
			if dryRun {
				require.Contains(t, output, "UPDATE: /mnt/new/f\n")
			} else {
				require.Equal(t, "v1 [cached v1]", fake.see("/mnt/new/f"), output)
			}
		}
	}
}

// A file whose entry cannot be written fails the run, after the other files.
func TestRemoteCacheReportsAFileThatIsNotUpdated(t *testing.T) {
	for _, tc := range []struct {
		name, dir, wantErr, want string
		local                    map[string]*filer_pb.Entry
	}{
		{"new file", "/mnt/f", "failed to create /mnt/f", "none", nil},
		{"changed file", "/mnt/f", "failed to update /mnt/f", "v0 []", map[string]*filer_pb.Entry{"/mnt/f": mountedFile("v0")}},
		{"one of two files", "/mnt", "failed to create /mnt/f", "none", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake, output, err := runRemoteCache(t, tc.local, map[string]string{"/f": "v1", "/g": "v1"}, tc.dir, true, false, "f")
			require.ErrorContains(t, err, tc.wantErr, output)
			require.Equal(t, tc.want, fake.see("/mnt/f"), output)
			if tc.dir == "/mnt" {
				require.Equal(t, "v1 [cached v1]", fake.see("/mnt/g"), output)
			}
		})
	}
}

// The directory next to the one given has a name that starts with its name.
func TestRemoteCacheStaysInTheDirectory(t *testing.T) {
	for _, deleteLocalExtra := range []bool{true, false} {
		for _, dir := range []string{"/mnt/sub", "/mnt/sub/"} {
			fake, output, err := runRemoteCache(t, map[string]*filer_pb.Entry{
				"/mnt/sub/f":  mountedFile("v1"),
				"/mnt/sub2/f": mountedFile("v1", "written"),
			}, map[string]string{"/sub/f": "v1", "/sub2/f": "v2"}, dir, deleteLocalExtra, false)
			require.NoError(t, err, output)
			require.Equal(t, "v1 [cached v1]", fake.see("/mnt/sub/f"), output)
			require.Equal(t, "v1 [written]", fake.see("/mnt/sub2/f"), output)
		}
	}
}

// A lookup that misses makes the filer import the file from the remote, which is
// a change a dry run must not cause.
func TestRemoteCacheDryRunChangesNothing(t *testing.T) {
	for _, deleteLocalExtra := range []bool{true, false} {
		fake, output, err := runRemoteCache(t, map[string]*filer_pb.Entry{
			"/mnt/changed": mountedFile("v1", "cached v1"),
			"/mnt/gone":    mountedFile("v1", "cached v1"),
		}, map[string]string{"/changed": "v2", "/new": "v1"}, "/mnt", deleteLocalExtra, true)
		require.NoError(t, err, output)
		require.Contains(t, output, "/mnt/new")
		require.Equal(t, "v1 [cached v1]", fake.see("/mnt/changed"), output)
		require.Equal(t, "v1 [cached v1]", fake.see("/mnt/gone"), output)
		require.Equal(t, "none", fake.see("/mnt/new"), output)
		require.Empty(t, fake.fetches, output)
	}
}

// mountSyncs are the commands that bring a mount in line with its remote.
var mountSyncs = map[string]func(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, conf *remote_pb.RemoteConf, deleteGone bool) error{
	"remote.cache": func(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, conf *remote_pb.RemoteConf, deleteGone bool) error {
		return syncRemoteCache(env, out, loc, "/mnt", conf, deleteGone, false)
	},
	"remote.meta.sync": func(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, conf *remote_pb.RemoteConf, deleteGone bool) error {
		return pullMetadata(env, out, "/mnt", loc, "/mnt", conf, deleteGone, false)
	},
}

// The write-back uploads every version of a key to the key, so what the remote
// has there is not the entry at the key, which is the null version.
func TestSyncLeavesAnObjectThatIsAVersion(t *testing.T) {
	const versionId = "6761c63812bd9b64704acf08a3ba5800"
	for command, run := range map[string]func(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, conf *remote_pb.RemoteConf) error{
		"remote.cache": func(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, conf *remote_pb.RemoteConf) error {
			return (&commandRemoteCache{}).doComprehensiveSync(env, out, "/buckets/b", loc, "/buckets/b", conf, true, false, 1, 0, 0, false, newFileFilter(flag.NewFlagSet("remote.cache", flag.ContinueOnError)))
		},
		"remote.meta.sync": func(env *CommandEnv, out io.Writer, loc *remote_pb.RemoteStorageLocation, conf *remote_pb.RemoteConf) error {
			return pullMetadata(env, out, "/buckets/b", loc, "/buckets/b", conf, false, false)
		},
	} {
		t.Run(command, func(t *testing.T) {
			local := map[string]*filer_pb.Entry{"/buckets/b": {IsDirectory: true}, "/buckets/b/mounted": mountedFile("v1", "cached v1")}
			for _, key := range []string{"/buckets/b/k", "/buckets/b/mounted"} {
				local[key+".versions"] = &filer_pb.Entry{IsDirectory: true}
				local[key+".versions/v_"+versionId] = &filer_pb.Entry{Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}}
			}
			fake, conf, loc := newMountFiler(t, local, map[string]string{"/k": "v2", "/mounted": "v2", "/other": "v2"})
			var out strings.Builder
			require.NoError(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf), out.String())
			require.Equal(t, "none", fake.see("/buckets/b/k"), out.String())
			require.Equal(t, "v1 [cached v1]", fake.see("/buckets/b/mounted"), out.String())
			require.Contains(t, fake.see("/buckets/b/other"), "v2", out.String())
		})
	}
}

func TestRemoteCacheDryRunSkipsAnObjectThatIsAVersion(t *testing.T) {
	const versionId = "6761c63812bd9b64704acf08a3ba5800"
	fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{
		"/buckets/b":                           {IsDirectory: true},
		"/buckets/b/k.versions":                {IsDirectory: true},
		"/buckets/b/k.versions/v_" + versionId: {Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}},
	}, map[string]string{"/k": "v2", "/other": "v2"})
	var out strings.Builder
	require.NoError(t, (&commandRemoteCache{}).doComprehensiveSync(newFsDuTestCommandEnv(t, fake), &out, "/buckets/b", loc, "/buckets/b", conf, true, false, 1, 0, 0, true, newFileFilter(flag.NewFlagSet("remote.cache", flag.ContinueOnError))))
	require.Contains(t, out.String(), "SKIP (has versions): /buckets/b/k\n")
	require.NotContains(t, out.String(), "UPDATE: /buckets/b/k\n")
	require.NotContains(t, out.String(), "CACHE: /buckets/b/k\n")
	require.Contains(t, out.String(), "UPDATE: /buckets/b/other\n")
	require.Contains(t, out.String(), "CACHE: /buckets/b/other\n")
}

// What is written to the mount and uploaded, or deleted in both places, while a
// command lists the remote is newer than that listing.
func TestSyncKeepsWhatIsUploadedMeanwhile(t *testing.T) {
	for command, run := range mountSyncs {
		for _, deleteGone := range []bool{true, false} {
			for _, listed := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s/delete=%v/uploads in the listing=%v", command, deleteGone, listed), func(t *testing.T) {
					fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{
						"/mnt/changed":   mountedFile("v1", "cached v1"),
						"/mnt/rewritten": mountedFile("v1", "cached v1"),
						"/mnt/deleted":   mountedFile("v1", "cached v1"),
					}, map[string]string{"/changed": "v1", "/deleted": "v2"})
					meanwhile := func() {
						for _, name := range []string{"/new", "/changed", "/rewritten"} {
							uploaded := mountedFile("v2", "written")
							uploaded.Attributes.Mtime = 200
							uploaded.RemoteEntry.LastLocalSyncTsNs = 201e9
							fake.write("/mnt"+name, uploaded)
							fake.remote.etags[name] = "v2"
						}
						fake.write("/mnt/deleted", nil)
						delete(fake.remote.etags, "/deleted")
					}
					if listed {
						fake.remote.beforeListing = meanwhile
					} else {
						fake.remote.duringListing = meanwhile
					}

					var out strings.Builder
					require.NoError(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf, deleteGone), out.String())

					require.Equal(t, "v2 [written]", fake.see("/mnt/new"), out.String())
					require.Equal(t, "v2 [written]", fake.see("/mnt/changed"), out.String())
					require.Equal(t, "v2 [written]", fake.see("/mnt/rewritten"), out.String())
					require.Equal(t, "none", fake.see("/mnt/deleted"), out.String())
					require.Equal(t, map[string]string{"/new": "v2", "/changed": "v2", "/rewritten": "v2"}, fake.remote.etags, out.String())
				})
			}
		}
	}
}

// A file goes from the mount because the listing of the remote has none. What
// another client puts there since is not deleted along with it.
func TestSyncKeepsWhatIsPutOnTheRemoteMeanwhile(t *testing.T) {
	for command, run := range mountSyncs {
		t.Run(command, func(t *testing.T) {
			fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{"/mnt/f": mountedFile("v1", "cached v1")}, map[string]string{})
			fake.remote.duringListing = func() { fake.remote.etags["/f"] = "v2" }
			var out strings.Builder
			require.NoError(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf, true), out.String())
			require.Equal(t, "none", fake.see("/mnt/f"), out.String())
			require.Equal(t, map[string]string{"/f": "v2"}, fake.remote.etags, out.String())
		})
	}
}

// A file that is moved to the place of a listed entry keeps its mtime, so it can
// be the older of the two. It is not deleted in the place of the other.
func TestSyncKeepsAnOlderFileThatIsMovedThereMeanwhile(t *testing.T) {
	for command, run := range mountSyncs {
		t.Run(command, func(t *testing.T) {
			fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{
				"/mnt/f": mountedFile("v1", "cached v1"),
				"/mnt/d": {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 100}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "r"}},
			}, map[string]string{})
			fake.remote.duringListing = func() {
				for _, path := range []string{"/mnt/f", "/mnt/d"} {
					moved := mountedFile("", "written")
					moved.RemoteEntry, moved.Attributes.Mtime = nil, 50
					fake.write(path, moved)
				}
			}
			var out strings.Builder
			require.NoError(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf, true), out.String())
			require.Equal(t, " [written]", fake.see("/mnt/f"), out.String())
			require.Equal(t, " [written]", fake.see("/mnt/d"), out.String())
			require.Contains(t, out.String(), "changed since", out.String())
		})
	}
}

func TestSyncReportsAFileThatIsNotDeleted(t *testing.T) {
	for command, run := range mountSyncs {
		t.Run(command, func(t *testing.T) {
			fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{"/mnt/f": mountedFile("v1", "cached v1")}, map[string]string{})
			fake.refused = []string{"f"}
			var out strings.Builder
			require.ErrorContains(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf, true), "delete /mnt/f: mutation 0: read-only store", out.String())
			require.Equal(t, "v1 [cached v1]", fake.see("/mnt/f"), out.String())
		})
	}
}

func TestSyncGoesOnAfterAWriteOnceFile(t *testing.T) {
	for command, run := range mountSyncs {
		t.Run(command, func(t *testing.T) {
			fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{"/mnt/f": mountedFile("v1", "cached v1"), "/mnt/g": mountedFile("v1")}, map[string]string{})
			fake.refused, fake.writeOnce = []string{"f"}, true
			var out strings.Builder
			require.NoError(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf, true), out.String())
			require.Contains(t, out.String(), "write-once")
			require.Equal(t, "v1 [cached v1]", fake.see("/mnt/f"), out.String())
			require.Equal(t, "none", fake.see("/mnt/g"), out.String())
		})
	}
}

// A local write that is not uploaded yet is nowhere else: neither a newer object
// on the remote nor a missing one replaces it.
func TestSyncKeepsWhatIsNotUploadedYet(t *testing.T) {
	writtenAgain := mountedFile("v1", "cached v1", "written")
	writtenAgain.Attributes.Mtime = 200
	cut := mountedFile("v1")
	cut.Attributes.FileSize, cut.Attributes.Mtime = 0, 200
	cut.MarkRemoteCut()

	for command, run := range mountSyncs {
		for name, tc := range map[string]struct {
			local *filer_pb.Entry
			want  string
		}{
			"written or renamed":     {mountedFile("v1", "written"), "v1 [written]"},
			"written since the sync": {writtenAgain, "v1 [cached v1,written]"},
			"cut":                    {cut, "v1 []"},
		} {
			for _, remote := range []map[string]string{{"/f": "v2"}, {}} {
				t.Run(fmt.Sprintf("%s/%s/remote=%v", command, name, remote), func(t *testing.T) {
					fake, conf, loc := newMountFiler(t, map[string]*filer_pb.Entry{"/mnt/f": proto.Clone(tc.local).(*filer_pb.Entry)}, remote)
					var out strings.Builder
					require.NoError(t, run(newFsDuTestCommandEnv(t, fake), &out, loc, conf, true), out.String())
					require.Equal(t, tc.want, fake.see("/mnt/f"), out.String())
				})
			}
		}
	}
}

// The remote holds an encrypted file as ciphertext, and only its chunks here
// say how to decrypt it.
func TestRemoteCommandsKeepTheCopyOfAnEncryptedFile(t *testing.T) {
	cached := func(sse filer_pb.SSEType) *filer_pb.Entry {
		entry := mountedFile("e1", "cached")
		entry.Chunks[0].SseType = sse
		entry.RemoteEntry.LastLocalSyncTsNs = 101e9
		return entry
	}
	for name, run := range map[string]func(*CommandEnv, *mountFiler, *remote_pb.RemoteConf, *remote_pb.RemoteStorageLocation, io.Writer) error{
		"remote.uncache": func(env *CommandEnv, _ *mountFiler, _ *remote_pb.RemoteConf, _ *remote_pb.RemoteStorageLocation, out io.Writer) error {
			return new(commandRemoteUncache).uncacheContentData(env, out, "/mnt", newFileFilter(flag.NewFlagSet("remote.uncache", flag.ContinueOnError)))
		},
		"remote.cache": func(env *CommandEnv, _ *mountFiler, conf *remote_pb.RemoteConf, loc *remote_pb.RemoteStorageLocation, out io.Writer) error {
			return new(commandRemoteCache).doComprehensiveSync(env, out, "/mnt", loc, "/mnt", conf, false, false, 1, 0, 0, false, newFileFilter(flag.NewFlagSet("remote.cache", flag.ContinueOnError)))
		},
		"remote.meta.sync": func(env *CommandEnv, fake *mountFiler, _ *remote_pb.RemoteConf, loc *remote_pb.RemoteStorageLocation, out io.Writer) error {
			return env.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
				return pullMetadataDirectory(context.Background(), client, out, fake.remote, "/mnt", loc, false, false)
			})
		},
	} {
		t.Run(name, func(t *testing.T) {
			local := map[string]*filer_pb.Entry{"/mnt/plain": cached(filer_pb.SSEType_NONE), "/mnt/encrypted": cached(filer_pb.SSEType_SSE_C)}
			fake, conf, loc := newMountFiler(t, local, map[string]string{"/plain": "e2", "/encrypted": "e2"})
			var out strings.Builder
			require.NoError(t, run(newFsDuTestCommandEnv(t, fake), fake, conf, loc, &out))
			require.Empty(t, fake.entries["/mnt/plain"].Chunks, out.String())
			require.Equal(t, "e1 [cached]", fake.see("/mnt/encrypted"), out.String())
		})
	}
}
