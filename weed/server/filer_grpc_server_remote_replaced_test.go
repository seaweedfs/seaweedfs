package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// replaceableObject is an S3 store that has the same object under every key. The
// ETag and the mtime name its version.
type replaceableObject struct {
	mu       sync.Mutex
	content  string // "" once it is deleted
	version  int
	size     int64 // optional: what a HEAD reports
	noHead   bool  // a HEAD is denied
	requests map[string]int
	after    func(method string, n int) // optional: runs after the nth request with method, under mu
}

func (o *replaceableObject) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.noHead && r.Method == http.MethodHead {
		w.WriteHeader(http.StatusForbidden)
	} else if o.size > 0 && r.Method == http.MethodHead {
		w.Header().Set("ETag", fmt.Sprintf(`"v%d"`, o.version))
		w.Header().Set("Content-Length", strconv.FormatInt(o.size, 10))
	} else if o.content == "" {
		w.WriteHeader(http.StatusNotFound)
	} else {
		w.Header().Set("ETag", fmt.Sprintf(`"v%d"`, o.version))
		http.ServeContent(w, r, "", time.Unix(1700000000+int64(o.version), 0), strings.NewReader(o.content))
	}
	if o.after != nil {
		o.requests[r.Method]++
		o.after(r.Method, o.requests[r.Method])
	}
}

// readingVolume reads a chunk from the remote as a volume server does, and keeps
// it by its volume.
type readingVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu      sync.Mutex
	chunks  map[uint32]string
	fetches int
	fail    func(fetch int) error // optional: answers the fetch with that number
	release chan struct{}         // optional: every fetch waits for it
}

func (v *readingVolume) FetchAndWriteNeedle(_ context.Context, req *volume_server_pb.FetchAndWriteNeedleRequest) (*volume_server_pb.FetchAndWriteNeedleResponse, error) {
	if v.release != nil {
		<-v.release
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	v.fetches++
	if v.fail != nil {
		if err := v.fail(v.fetches); err != nil {
			return nil, err
		}
	}
	client, err := remote_storage.GetRemoteStorage(req.RemoteConf)
	if err != nil {
		return nil, err
	}
	data, err := client.ReadFile(req.RemoteLocation, req.Offset, req.Size)
	if err != nil {
		return nil, volumeRemoteReadError(req.RemoteLocation, err)
	}
	v.chunks[req.VolumeId] = string(data)
	return &volume_server_pb.FetchAndWriteNeedleResponse{ETag: "etag"}, nil
}

func (v *readingVolume) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	fid, err := needle.ParseFileIdFromString(strings.TrimPrefix(r.URL.Path, "/"))
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	if r.Method == http.MethodPut {
		data, _ := io.ReadAll(r.Body)
		v.chunks[uint32(fid.VolumeId)] = string(data)
		w.WriteHeader(http.StatusCreated)
		return
	}
	io.WriteString(w, v.chunks[uint32(fid.VolumeId)])
}

func (v *readingVolume) content(chunks []*filer_pb.FileChunk) (content string) {
	v.mu.Lock()
	defer v.mu.Unlock()
	for _, chunk := range chunks {
		content += v.chunks[chunk.Fid.VolumeId]
	}
	return content
}

// newReplacedObjectServer mounts /buckets/b on object, and has an entry obj.bin
// of 10 bytes that describes the version 1 of it.
func newReplacedObjectServer(t *testing.T, object *replaceableObject, volume *readingVolume) (*FilerServer, *renameTestStore, *filer.Entry) {
	t.Helper()
	object.requests = map[string]int{}
	origin := httptest.NewServer(object)
	t.Cleanup(origin.Close)
	fs, store, _ := newRemoteMountTestServer(t)
	fs.option.AllowUntrustedRemoteEndpoints = true
	conf, err := proto.Marshal(&remote_pb.RemoteConf{
		Name: "r1", Type: "s3", S3Endpoint: origin.URL, S3Region: "us-east-1", S3AccessKey: "key", S3SecretKey: "secret", S3ForcePathStyle: true,
	})
	require.NoError(t, err)
	store.entries[filer.DirectoryEtcRemote+"/r1"+filer.REMOTE_STORAGE_CONF_SUFFIX].Content = conf
	volume.chunks = map[uint32]string{}
	startRemoteCacheCluster(t, fs, volume)

	entry := remoteOnlyFileEntry("/buckets/b/obj.bin")
	entry.Remote.RemoteETag = `"v1"`
	entry.Extended = map[string][]byte{"xattr-user.k": []byte("v"), s3_constants.ExtETagKey: []byte("old")}
	entry.Md5 = []byte("old")
	store.entries[string(entry.FullPath)] = entry
	return fs, store, entry
}

func cacheObject(fs *FilerServer) (*filer_pb.Entry, error) {
	resp, err := fs.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
		Directory: "/buckets/b", Name: "obj.bin", ChunkConcurrency: 1,
	})
	return resp.GetEntry(), err
}

// An object that was replaced on the remote since its entry was stored used to
// be cached at the size the entry had: cut, or not at all.
func TestCacheRemoteObjectFollowsAReplacedObject(t *testing.T) {
	for name, content := range map[string]string{
		"longer":    "0123456789, and more",
		"shorter":   "01234",
		"same size": "9876543210",
	} {
		t.Run(name, func(t *testing.T) {
			volume := &readingVolume{}
			fs, store, entry := newReplacedObjectServer(t, &replaceableObject{content: content, version: 2}, volume)

			cached, err := cacheObject(fs)
			require.NoError(t, err)
			require.Equal(t, content, volume.content(cached.GetChunks()))
			require.EqualValues(t, len(content), filer.TotalSize(cached.GetChunks()))
			require.EqualValues(t, len(content), cached.Attributes.FileSize)
			require.EqualValues(t, len(content), cached.RemoteEntry.RemoteSize)
			require.Equal(t, `"v2"`, cached.RemoteEntry.RemoteETag)
			require.EqualValues(t, 1700000002, cached.Attributes.Mtime)
			require.Empty(t, cached.Attributes.Md5)
			require.Equal(t, map[string][]byte{"xattr-user.k": []byte("v")}, cached.Extended)
			require.True(t, proto.Equal(cached, store.entries[string(entry.FullPath)].ToProtoEntry()))
		})
	}
}

// The entry of a remote object never expires, so what it lists may not either.
func TestCachedRemoteObjectDoesNotExpire(t *testing.T) {
	volume := &readingVolume{}
	fs, _, _ := newReplacedObjectServer(t, &replaceableObject{content: "0123456789", version: 1}, volume)
	require.NoError(t, fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/b", Ttl: "3m"}))

	cached, err := cacheObject(fs)
	require.NoError(t, err)
	require.Equal(t, "0123456789", volume.content(cached.GetChunks()))
}

// Each of up to a thousand chunks of a replaced object would be refused.
func TestCacheRemoteObjectStopsAtTheFirstRefusal(t *testing.T) {
	volume := &readingVolume{}
	fs, _, entry := newReplacedObjectServer(t, &replaceableObject{content: "new", version: 2}, volume)
	entry.Remote.RemoteSize = 100 * 5 * 1024 * 1024
	entry.FileSize = uint64(entry.Remote.RemoteSize)

	cached, err := cacheObject(fs)
	require.NoError(t, err)
	require.Equal(t, "new", volume.content(cached.GetChunks()))
	require.Equal(t, 2, volume.fetches)
}

// The chunks of a file all come from the same object.
func TestCacheRemoteObjectReplacedBetweenTwoChunks(t *testing.T) {
	const size = 6 * 1024 * 1024 // a chunk has 5 MB
	object := &replaceableObject{content: strings.Repeat("1", size), version: 1}
	object.after = func(method string, n int) {
		if method == http.MethodGet && n == 1 {
			object.content, object.version = strings.Repeat("2", size), 2
		}
	}
	volume := &readingVolume{}
	fs, _, entry := newReplacedObjectServer(t, object, volume)
	entry.Remote.RemoteSize, entry.FileSize = size, size

	cached, err := cacheObject(fs)
	require.NoError(t, err)
	require.Len(t, cached.GetChunks(), 2)
	require.True(t, volume.content(cached.GetChunks()) == object.content)
	require.Equal(t, `"v2"`, cached.RemoteEntry.RemoteETag)
}

// Another chunk can fail first, for a reason of its own.
func TestCacheRemoteObjectReplacedWhileAnotherChunkFails(t *testing.T) {
	volume := &readingVolume{fail: func(fetch int) error {
		if fetch == 1 {
			return errors.New("no space left on device")
		}
		return nil
	}}
	fs, _, entry := newReplacedObjectServer(t, &replaceableObject{content: "new", version: 2}, volume)
	entry.Remote.RemoteSize, entry.FileSize = 6*1024*1024, 6*1024*1024 // two chunks

	cached, err := cacheObject(fs)
	require.NoError(t, err)
	require.Equal(t, "new", volume.content(cached.GetChunks()))
}

func TestCacheRemoteObjectGivesUpOnAnObjectReplacedEachTime(t *testing.T) {
	object := &replaceableObject{content: "new", version: 2}
	object.after = func(method string, _ int) {
		if method == http.MethodHead {
			object.version++
		}
	}
	volume := &readingVolume{}
	fs, store, entry := newReplacedObjectServer(t, object, volume)

	_, err := cacheObject(fs)
	require.Equal(t, codes.FailedPrecondition, status.Code(err), "err: %v", err)
	require.False(t, IsPermanentCacheError(err), "a retry can cache the object")
	require.Equal(t, 3, volume.fetches)
	require.True(t, store.entries[string(entry.FullPath)].IsInRemoteOnly())
}

func TestCacheRemoteObjectPrunesAnObjectDeletedMeanwhile(t *testing.T) {
	object := &replaceableObject{content: "new", version: 2}
	object.after = func(method string, _ int) {
		if method == http.MethodGet { // the refused read
			object.content = ""
		}
	}
	fs, store, entry := newReplacedObjectServer(t, object, &readingVolume{})

	_, err := cacheObject(fs)
	require.Equal(t, codes.NotFound, status.Code(err), "err: %v", err)
	require.NotContains(t, store.entries, string(entry.FullPath))
}

// The size that does not fit can be that of an object the remote no longer has.
func TestCacheRemoteObjectOverTheFreeSpaceByAStaleSize(t *testing.T) {
	cacheOversized := func(t *testing.T, object *replaceableObject) (*filer_pb.Entry, *readingVolume, *renameTestStore, *filer.Entry, error) {
		volume := &readingVolume{}
		fs, store, entry := newReplacedObjectServer(t, object, volume)
		startRemoteCacheCluster(t, fs, volume).space.Store(&master_pb.StatisticsResponse{LogicalTotalSize: 512 << 20})
		entry.Remote.RemoteSize, entry.FileSize = 2<<30, 2<<30
		cached, err := cacheObject(fs)
		return cached, volume, store, entry, err
	}

	t.Run("replaced", func(t *testing.T) {
		cached, volume, _, _, err := cacheOversized(t, &replaceableObject{content: "new", version: 2})
		require.NoError(t, err)
		require.Equal(t, "new", volume.content(cached.GetChunks()))
		require.EqualValues(t, 3, cached.RemoteEntry.RemoteSize)
	})
	t.Run("deleted", func(t *testing.T) {
		_, _, store, entry, err := cacheOversized(t, &replaceableObject{})
		require.Equal(t, codes.NotFound, status.Code(err), "err: %v", err)
		require.NotContains(t, store.entries, string(entry.FullPath))
	})
	t.Run("stat denied", func(t *testing.T) {
		_, volume, store, entry, err := cacheOversized(t, &replaceableObject{content: "new", version: 2, noHead: true})
		require.ErrorContains(t, err, "not caching")
		require.Zero(t, volume.fetches)
		require.Same(t, entry, store.entries[string(entry.FullPath)])
	})
}

func TestCacheRemoteObjectKeepsAnEntryThatIsMoreThanAViewOfTheObject(t *testing.T) {
	for name, mutate := range map[string]func(entry *filer.Entry){
		"locked": func(entry *filer.Entry) {
			entry.Extended[s3_constants.ExtObjectLockModeKey] = []byte(s3_constants.RetentionModeGovernance)
			entry.Extended[s3_constants.ExtRetentionUntilDateKey] = []byte(strconv.FormatInt(time.Now().Add(time.Hour).Unix(), 10))
		},
		"truncated and not synced yet": func(entry *filer.Entry) { entry.FileSize = 20 },
		// deleting the source is up to the stamp it was renamed with
		"rename still pending": func(entry *filer.Entry) {
			entry.Extended[filer.ExtRemoteRenameSourceKey] = []byte("/buckets/b/source.bin")
		},
	} {
		t.Run(name, func(t *testing.T) {
			volume := &readingVolume{}
			fs, store, entry := newReplacedObjectServer(t, &replaceableObject{content: "new", version: 2}, volume)
			mutate(entry)
			want := proto.Clone(entry.ToProtoEntry()).(*filer_pb.Entry)

			_, err := cacheObject(fs)
			require.Equal(t, codes.FailedPrecondition, status.Code(err), "err: %v", err)
			require.Equal(t, 1, volume.fetches)
			require.True(t, proto.Equal(want, store.entries[string(entry.FullPath)].ToProtoEntry()))
		})
	}
}

func TestCacheRemoteObjectDoesNotFollowAVersion(t *testing.T) {
	fs, store, entry := newReplacedObjectServer(t, &replaceableObject{content: "a version of it", version: 2}, &readingVolume{})
	folder := newFileEntry(string(entry.FullPath)+s3_constants.VersionsFolder, 1)
	folder.Mode |= os.ModeDir
	store.entries[string(folder.FullPath)] = folder
	const versionId = "6761c63812bd9b64704acf08a3ba5800"
	version := newFileEntry(string(folder.FullPath)+"/v_"+versionId, 2)
	version.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
	store.entries[string(version.FullPath)] = version

	_, err := cacheObject(fs)
	require.Equal(t, codes.NotFound, status.Code(err), "err: %v", err)
	require.Same(t, entry, store.entries[string(entry.FullPath)])
}

func TestCacheRemoteObjectKeepsALocalWriteMadeMeanwhile(t *testing.T) {
	object := &replaceableObject{content: "new", version: 2}
	fs, store, entry := newReplacedObjectServer(t, object, &readingVolume{})
	written := entry.ShallowClone()
	written.Chunks = []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 10}}
	object.after = func(method string, _ int) {
		if method == http.MethodHead {
			store.mu.Lock()
			store.entries[string(entry.FullPath)] = written
			store.mu.Unlock()
		}
	}

	cached, err := cacheObject(fs)
	require.NoError(t, err)
	require.Len(t, cached.GetChunks(), 1)
	require.Same(t, written, store.entries[string(entry.FullPath)])
}

// The headers of a GET are those of the entry it found, so it must not answer
// with the bytes of another object.
func TestReadOfAReplacedRemoteObject(t *testing.T) {
	get := func(fs *FilerServer) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		fs.GetOrHeadHandler(recorder, httptest.NewRequest(http.MethodGet, "/buckets/b/obj.bin", nil))
		return recorder
	}

	t.Run("cached in time", func(t *testing.T) {
		for _, content := range []string{"0123456789, and more", "9876543210"} {
			fs, store, entry := newReplacedObjectServer(t, &replaceableObject{content: content, version: 2}, &readingVolume{})
			recorder := get(fs)
			require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
			require.NotEmpty(t, recorder.Header().Get("Retry-After"))
			cached := store.entries[string(entry.FullPath)]
			require.Equal(t, `"v2"`, cached.Remote.RemoteETag, "a retry must find the new object")
			require.EqualValues(t, len(content), cached.Size())
		}
	})

	// The entry cannot follow the new object then. The read still must not take
	// this for a fill that is impossible, and read whatever is there.
	t.Run("the new object cannot be looked at", func(t *testing.T) {
		object := &replaceableObject{content: "0123456789, and more", version: 2, noHead: true}
		fs, store, entry := newReplacedObjectServer(t, object, &readingVolume{})
		_, err := cacheObject(fs)
		require.Equal(t, codes.FailedPrecondition, status.Code(err), "err: %v", err)
		recorder := get(fs)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
		require.Same(t, entry, store.entries[string(entry.FullPath)])
	})

	// The fill does not take the place of an entry that somebody else changed. It
	// has no chunks to read, and read as zeros.
	t.Run("touched during the fill", func(t *testing.T) {
		object := &replaceableObject{content: "0123456789", version: 1}
		fs, store, entry := newReplacedObjectServer(t, object, &readingVolume{})
		object.after = func(string, int) {
			touched := entry.ShallowClone()
			touched.Mode = 0600
			store.mu.Lock()
			store.entries[string(entry.FullPath)] = touched
			store.mu.Unlock()
		}
		recorder := get(fs)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
		require.NotEmpty(t, recorder.Header().Get("Retry-After"))
	})

	t.Run("still caching", func(t *testing.T) {
		volume := &readingVolume{release: make(chan struct{})}
		fs, _, _ := newReplacedObjectServer(t, &replaceableObject{content: "9876543210", version: 2}, volume)
		_, mount := fs.filer.RemoteStorage.FindMountDirectory("/buckets/b/obj.bin")
		mount.CacheWaitMs = proto.Int32(50)
		recorder := get(fs)
		close(volume.release)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code, recorder.Body.String())
		require.NotEmpty(t, recorder.Header().Get("Retry-After"))
	})

	t.Run("still caching, not replaced", func(t *testing.T) {
		volume := &readingVolume{release: make(chan struct{})}
		fs, _, _ := newReplacedObjectServer(t, &replaceableObject{content: "0123456789", version: 1}, volume)
		_, mount := fs.filer.RemoteStorage.FindMountDirectory("/buckets/b/obj.bin")
		mount.CacheWaitMs = proto.Int32(50)
		recorder := get(fs)
		close(volume.release)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "0123456789", recorder.Body.String())
	})

	// Nothing has the entry follow the object then, so a refusal would last.
	t.Run("no room to cache", func(t *testing.T) {
		volume := &readingVolume{fail: func(int) error { return errors.New("no space left on device") }}
		fs, _, _ := newReplacedObjectServer(t, &replaceableObject{content: "9876543210", version: 2}, volume)
		recorder := get(fs)
		require.Equal(t, http.StatusOK, recorder.Code)
		require.Equal(t, "9876543210", recorder.Body.String())
		require.Empty(t, recorder.Header().Get("ETag"), "the entry's ETag does not name these bytes")

		fs, _, _ = newReplacedObjectServer(t, &replaceableObject{content: "9876543210", version: 2}, volume)
		recorder = httptest.NewRecorder()
		request := httptest.NewRequest(http.MethodGet, "/buckets/b/obj.bin", nil)
		request.Header.Set("Range", "bytes=0-9,0-9")
		fs.GetOrHeadHandler(recorder, request)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.Equal(t, "9876543210", recorder.Body.String())
		require.Empty(t, recorder.Header().Get("ETag"))

		fs, _, _ = newReplacedObjectServer(t, &replaceableObject{content: "0123456789", version: 1}, volume)
		recorder = get(fs)
		require.Equal(t, http.StatusOK, recorder.Code, recorder.Body.String())
		require.Equal(t, "0123456789", recorder.Body.String())
		require.NotEmpty(t, recorder.Header().Get("ETag"), "the entry names the object it has")
	})

	// The headers of the entry cannot describe it, nor can a version asked for.
	t.Run("no room to cache, another object", func(t *testing.T) {
		volume := &readingVolume{fail: func(int) error { return errors.New("no space left on device") }}
		fs, _, _ := newReplacedObjectServer(t, &replaceableObject{content: "0123456789, and more", version: 2}, volume)
		recorder := get(fs)
		require.Equal(t, http.StatusServiceUnavailable, recorder.Code, "a longer object was cut to the entry's size")
		require.NotEmpty(t, recorder.Header().Get("Retry-After"))

		for _, header := range []string{"If-Match", "If-Unmodified-Since", "If-Range"} {
			fs, _, _ = newReplacedObjectServer(t, &replaceableObject{content: "9876543210", version: 2}, volume)
			head := httptest.NewRecorder()
			fs.GetOrHeadHandler(head, httptest.NewRequest(http.MethodHead, "/buckets/b/obj.bin", nil))
			recorder = httptest.NewRecorder()
			request := httptest.NewRequest(http.MethodGet, "/buckets/b/obj.bin", nil)
			request.Header.Set(header, head.Header().Get("ETag"))
			if header == "If-Unmodified-Since" {
				request.Header.Set(header, time.Now().Add(time.Hour).UTC().Format(http.TimeFormat))
			}
			if header == "If-Range" {
				request.Header.Set("Range", "bytes=0-4")
			}
			fs.GetOrHeadHandler(recorder, request)
			require.Equal(t, http.StatusServiceUnavailable, recorder.Code, "%s: %s", header, recorder.Body.String())
		}
	})
}

// A copy of a file that is only on the remote used to succeed with the size of
// the file and nothing in it.
func TestCopyOfARemoteOnlyFileHasItsContent(t *testing.T) {
	forget := func() {
		for _, vid := range []string{"1", "2"} {
			operation.InvalidateVolumeIdLocationCache(vid)
		}
	}
	for name, query := range map[string]string{"copy": "", "data only": "&overwrite=true&dataOnly=true"} {
		t.Run(name, func(t *testing.T) {
			forget()
			t.Cleanup(forget)
			volume := &readingVolume{}
			fs, store, entry := newReplacedObjectServer(t, &replaceableObject{content: "0123456789", version: 1}, volume)
			store.entries["/copy.bin"] = newFileEntry("/copy.bin", 11)
			if query == "" {
				delete(store.entries, "/copy.bin")
			}

			w := httptest.NewRecorder()
			fs.PostHandler(w, httptest.NewRequest(http.MethodPost, "/copy.bin?cp.from="+string(entry.FullPath)+query, http.NoBody), 0)
			require.Equal(t, http.StatusNoContent, w.Code, w.Body.String())
			require.Equal(t, "0123456789", volume.content(store.entries["/copy.bin"].ToProtoEntry().GetChunks()))
		})
	}
}

// A source that is a directory by the time it is cached is not copied.
func TestCopyOfARemoteOnlyFileThatBecomesADirectory(t *testing.T) {
	volume := &readingVolume{}
	fs, store, entry := newReplacedObjectServer(t, &replaceableObject{content: "0123456789", version: 1}, volume)
	path := string(entry.FullPath)
	volume.fail = func(int) error {
		store.entries[path] = newDirectoryEntry(path, 12)
		return nil
	}

	w := httptest.NewRecorder()
	fs.PostHandler(w, httptest.NewRequest(http.MethodPost, "/copy.bin?cp.from="+path, http.NoBody), 0)
	require.Equal(t, http.StatusServiceUnavailable, w.Code, w.Body.String())
	require.NotContains(t, store.entries, "/copy.bin")
}
