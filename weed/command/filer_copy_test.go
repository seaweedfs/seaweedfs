package command

import (
	"context"
	"crypto/md5"
	"crypto/rand"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"mime"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
)

const copyTestVolumeID = "13381"

type copyTestFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volumeHost string
	masters    []string
	// the filer's own settings, as its flags give them
	collection, replication, dirBuckets, filerGroup string
	nextKey                                         atomic.Int32
	mu                                              sync.Mutex
	created                                         []*filer_pb.Entry
	assigned                                        []*filer_pb.AssignVolumeRequest
	existing, updated                               *filer_pb.Entry
}

func (f *copyTestFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if f.existing.GetName() != req.Name {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.existing}, nil
}

func (f *copyTestFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.updated = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (f *copyTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{Masters: f.masters, Collection: f.collection, Replication: f.replication, DirBuckets: f.dirBuckets, FilerGroup: f.filerGroup}, nil
}

func (f *copyTestFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	f.mu.Lock()
	f.assigned = append(f.assigned, req)
	f.mu.Unlock()
	return &filer_pb.AssignVolumeResponse{
		FileId:   fmt.Sprintf("%s,%x637037d6", copyTestVolumeID, f.nextKey.Add(1)),
		Location: &filer_pb.Location{Url: f.volumeHost, PublicUrl: f.volumeHost},
	}, nil
}

func (f *copyTestFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.created = append(f.created, req.Entry)
	return &filer_pb.CreateEntryResponse{}, nil
}

func startCopyTestFiler(t *testing.T, fake *copyTestFiler) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, fake)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	return pb.NewServerAddress("127.0.0.1", 1, lis.Addr().(*net.TCPAddr).Port)
}

func initCopyTestOptions(t *testing.T) {
	t.Helper()
	savedOptions, savedStatus := copyOptions, commandExitStatus
	t.Cleanup(func() { copyOptions, commandExitStatus = savedOptions, savedStatus })
	concurrency, concurrentChunks, maxMB := 1, 2, 1
	collection, replication := "", ""
	copyOptions.concurrentFiles, copyOptions.maxMB = &concurrency, &maxMB
	copyOptions.concurrentChunks = &concurrentChunks
	copyOptions.collection, copyOptions.replication = &collection, &replication
	commandExitStatus = 0
}

func TestFilerCopyBatchExitStatus(t *testing.T) {
	var attemptsMu sync.Mutex
	var attempts []string
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if _, header, err := r.FormFile("file"); err == nil {
			attemptsMu.Lock()
			attempts = append(attempts, header.Filename)
			attemptsMu.Unlock()
		}
		w.WriteHeader(http.StatusUnauthorized)
		json.NewEncoder(w).Encode(map[string]string{"error": "wrong jwt"})
	}))
	t.Cleanup(volume.Close)
	fake := &copyTestFiler{volumeHost: strings.TrimPrefix(volume.URL, "http://")}
	filerAddress := startCopyTestFiler(t, fake)
	initCopyTestOptions(t)

	dir := t.TempDir()
	writeSource := func(name string, size int) string {
		t.Helper()
		path := filepath.Join(dir, name)
		if err := os.WriteFile(path, make([]byte, size), 0600); err != nil {
			t.Fatal(err)
		}
		return path
	}
	// An empty file only needs a filer entry and can succeed even when the
	// volume refuses every upload. One worker makes the task order deterministic.
	good := writeSource("good", 0)
	for _, tc := range []struct {
		name          string
		sources       []string
		wantStatus    int
		attemptPrefix string
	}{
		{"success", []string{good}, 0, ""},
		{"missing source", []string{filepath.Join(dir, "missing"), good}, 1, ""},
		{"upload refused", []string{writeSource("small", 1), good}, 1, "small"},
		{"chunk uploads refused", []string{writeSource("large", 1024*1024+1), good}, 1, "large-"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake.mu.Lock()
			fake.created = nil
			fake.mu.Unlock()
			attemptsMu.Lock()
			attempts = nil
			attemptsMu.Unlock()
			commandExitStatus = 0
			if !runCopy(cmdFilerCopy, append(tc.sources, "http://"+string(filerAddress)+"/dest/")) {
				t.Fatal("valid copy invocation failed argument validation")
			}
			if got := CommandExitStatus(); got != tc.wantStatus {
				t.Errorf("exit status = %d, want %d", got, tc.wantStatus)
			}
			attemptsMu.Lock()
			reached := slices.ContainsFunc(attempts, func(name string) bool { return strings.HasPrefix(name, tc.attemptPrefix) })
			if tc.attemptPrefix == "" && len(attempts) > 0 || tc.attemptPrefix != "" && !reached {
				t.Errorf("volume upload attempts = %v, want %q", attempts, tc.attemptPrefix)
			}
			attemptsMu.Unlock()
			fake.mu.Lock()
			defer fake.mu.Unlock()
			if len(fake.created) != 1 || fake.created[0].GetName() != "good" {
				t.Errorf("created entries = %v, want only good", fake.created)
			}
		})
	}
}

// an empty file gets its type like any other, a folder none
func TestFilerCopyTypesEmptyFiles(t *testing.T) {
	fake := &copyTestFiler{}
	filerAddress := startCopyTestFiler(t, fake)
	initCopyTestOptions(t)

	dir := filepath.Join(t.TempDir(), "site.css")
	if err := os.Mkdir(dir, 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "empty.json"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if !runCopy(cmdFilerCopy, []string{dir, "http://" + string(filerAddress) + "/dest/"}) || CommandExitStatus() != 0 {
		t.Fatalf("copy failed, exit status %d", CommandExitStatus())
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	got := map[string]string{}
	for _, entry := range fake.created {
		got[entry.Name] = entry.Attributes.Mime
	}
	if want := map[string]string{"site.css": "", "empty.json": mime.TypeByExtension(".json")}; !maps.Equal(got, want) {
		t.Errorf("types = %q, want %q", got, want)
	}
}

func TestFilerCopyKeepsTheSettingsOfAnExistingFolder(t *testing.T) {
	existing := &filer_pb.Entry{
		Name:        "photos",
		IsDirectory: true,
		Attributes:  &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0777), Crtime: 1, Ctime: 1},
		Extended:    map[string][]byte{"Seaweed-X-Amz-Versioning": []byte("Enabled")},
		Content:     []byte("tags and policy"),
		Quota:       1 << 30,
	}
	fake := &copyTestFiler{existing: existing}
	filerAddress := startCopyTestFiler(t, fake)
	initCopyTestOptions(t)

	dir := filepath.Join(t.TempDir(), "photos")
	if err := os.Mkdir(dir, 0750); err != nil {
		t.Fatal(err)
	}
	source, err := os.Stat(dir) // the umask applies
	if err != nil {
		t.Fatal(err)
	}
	if !runCopy(cmdFilerCopy, []string{dir, "http://" + string(filerAddress) + "/buckets/"}) || CommandExitStatus() != 0 {
		t.Fatalf("copy failed, exit status %d", CommandExitStatus())
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.created) != 0 {
		t.Fatalf("the folder is replaced by %v", fake.created)
	}
	want := proto.Clone(existing).(*filer_pb.Entry)
	attr := fake.updated.GetAttributes()
	if attr.GetFileMode() != uint32(source.Mode()) {
		t.Errorf("mode %o, want the one of the source", attr.GetFileMode())
	}
	if attr.GetCtime() != attr.GetMtime() || attr.GetCtimeNs() != attr.GetMtimeNs() {
		t.Errorf("ctime %d, want the mtime %d", attr.GetCtime(), attr.GetMtime())
	}
	want.Attributes = attr
	if !proto.Equal(fake.updated, want) || attr.GetCrtime() != 1 {
		t.Errorf("stored %v, want %v", fake.updated, want)
	}
}

type copyTestMaster struct {
	master_pb.UnimplementedSeaweedServer
	location *master_pb.Location
}

func (m *copyTestMaster) LookupVolume(context.Context, *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	return &master_pb.LookupVolumeResponse{VolumeIdLocations: []*master_pb.LookupVolumeResponse_VolumeIdLocation{{
		VolumeOrFileId: copyTestVolumeID, Locations: []*master_pb.Location{m.location},
	}}}, nil
}

type copyTestVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
	mu       sync.Mutex
	uploaded []string
	deleted  []string
}

func (v *copyTestVolume) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	v.deleted = append(v.deleted, req.FileIds...)
	resp := &volume_server_pb.BatchDeleteResponse{}
	for _, id := range req.FileIds {
		resp.Results = append(resp.Results, &volume_server_pb.DeleteResult{FileId: id, Status: http.StatusAccepted})
	}
	return resp, nil
}

func TestFilerCopyCleansUpInflightChunks(t *testing.T) {
	initCopyTestOptions(t)
	// Three chunks share two slots. Chunk 1 frees a slot for chunk 3.
	// Chunk 2 holds its response until chunk 3 has sent a terminal rejection.
	slowStarted, rejected := make(chan struct{}), make(chan struct{})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	volume := &copyTestVolume{}
	var refused, abandoned []string // file ids, guarded by volume.mu
	httpVolume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete {
			volume.mu.Lock()
			abandoned = append(abandoned, strings.TrimPrefix(r.URL.Path, "/"))
			volume.mu.Unlock()
			w.WriteHeader(http.StatusAccepted)
			return
		}
		file, header, err := r.FormFile("file")
		if err != nil {
			t.Error(err)
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		defer file.Close()
		switch header.Filename {
		case "large-1":
		case "large-2":
			close(slowStarted)
			select {
			case <-rejected:
			case <-ctx.Done():
				t.Error("chunk 3 never rejected its upload")
				return
			}
		case "large-3":
			select {
			case <-slowStarted:
			case <-ctx.Done():
				t.Error("chunk 2 never started")
				return
			}
			volume.mu.Lock()
			refused = append(refused, strings.TrimPrefix(r.URL.Path, "/"))
			volume.mu.Unlock()
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"error":"chunk refused"}`)
			if err := http.NewResponseController(w).Flush(); err != nil {
				t.Error(err)
			}
			close(rejected)
			return
		default:
			t.Errorf("unexpected upload %q", header.Filename)
			return
		}
		volume.mu.Lock()
		volume.uploaded = append(volume.uploaded, strings.TrimPrefix(r.URL.Path, "/"))
		volume.mu.Unlock()
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]any{"name": header.Filename, "size": header.Size})
	}))
	t.Cleanup(httpVolume.Close)

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	volumeHost := strings.TrimPrefix(httpVolume.URL, "http://")
	addr := pb.NewServerAddressWithGrpcPort(volumeHost, port)
	fake := &copyTestFiler{volumeHost: volumeHost, masters: []string{string(addr)}}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, fake)
	master_pb.RegisterSeaweedServer(srv, &copyTestMaster{location: &master_pb.Location{Url: volumeHost, GrpcPort: uint32(port)}})
	volume_server_pb.RegisterVolumeServerServer(srv, volume)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(copyTestVolumeID) })

	dir := t.TempDir()
	large, good := filepath.Join(dir, "large"), filepath.Join(dir, "good")
	if err := os.WriteFile(large, make([]byte, 2*1024*1024+1), 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(good, nil, 0600); err != nil {
		t.Fatal(err)
	}
	runCopy(cmdFilerCopy, []string{large, good, "http://" + string(addr) + "/dest/"})
	if got := CommandExitStatus(); got != 1 {
		t.Errorf("exit status = %d, want 1", got)
	}
	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.created) != 1 || fake.created[0].GetName() != "good" {
		t.Errorf("created entries = %v, want only good", fake.created)
	}
	volume.mu.Lock()
	defer volume.mu.Unlock()
	if len(volume.uploaded) != 2 {
		t.Fatalf("successful uploads = %v, want two", volume.uploaded)
	}
	slices.Sort(volume.uploaded)
	slices.Sort(volume.deleted)
	if !slices.Equal(volume.deleted, volume.uploaded) {
		t.Errorf("deleted file IDs = %v, want %v", volume.deleted, volume.uploaded)
	}
	// The failed upload deletes its own chunk, and the command waits for that.
	if len(refused) != 1 || !slices.Equal(abandoned, refused) {
		t.Errorf("abandoned file IDs deleted = %v, want %v", abandoned, refused)
	}
}

func TestUploadFileInChunksStoresChunksInOffsetOrder(t *testing.T) {
	// The first chunk finishes last, and the server echoes Content-MD5 back
	// the way a volume server does.
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file, header, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, _ := io.ReadAll(file)
		if strings.HasSuffix(header.Filename, "-1") {
			time.Sleep(200 * time.Millisecond)
		}
		w.Header().Set("Content-MD5", header.Header.Get("Content-MD5"))
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]any{"name": header.Filename, "size": len(data)})
	}))
	defer volume.Close()

	fake := &copyTestFiler{volumeHost: strings.TrimPrefix(volume.URL, "http://")}
	filerAddress := startCopyTestFiler(t, fake)

	const chunkSize, chunkCount = 64 * 1024, 3
	data := make([]byte, chunkSize*chunkCount)
	rand.Read(data)
	path := filepath.Join(t.TempDir(), "f.bin")
	if err := os.WriteFile(path, data, 0o644); err != nil {
		t.Fatal(err)
	}
	f, err := os.Open(path)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	empty, access, concurrent := "", "url", chunkCount
	worker := &FileCopyWorker{
		options: &CopyOptions{
			replication:        &empty,
			collection:         &empty,
			diskType:           &empty,
			concurrentChunks:   &concurrent,
			grpcDialOption:     grpc.WithTransportCredentials(insecure.NewCredentials()),
			volumeServerAccess: &access,
		},
		filerAddress: filerAddress,
	}
	task := FileCopyTask{destinationUrlPath: "/dir/", fileSize: int64(len(data)), fileMode: 0o644}
	if err := worker.uploadFileInChunks(task, f, chunkCount, chunkSize); err != nil {
		t.Fatal(err)
	}

	fake.mu.Lock()
	defer fake.mu.Unlock()
	if len(fake.created) != 1 {
		t.Fatalf("created %d entries, want one", len(fake.created))
	}
	chunks := fake.created[0].GetChunks()
	if len(chunks) != chunkCount {
		t.Fatalf("stored %d chunks, want %d", len(chunks), chunkCount)
	}
	for i, c := range chunks {
		if want := int64(i * chunkSize); c.Offset != want {
			t.Fatalf("chunk %d is at offset %d, want %d", i, c.Offset, want)
		}
		sum := md5.Sum(data[i*chunkSize : (i+1)*chunkSize])
		if want := base64.StdEncoding.EncodeToString(sum[:]); c.ETag != want {
			t.Fatalf("chunk %d ETag = %q, want the md5 of its data %q", i, c.ETag, want)
		}
	}
}

func TestFilerCopyUploadsNoEmptyChunk(t *testing.T) {
	var mu sync.Mutex
	var sizes []int
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		file, header, err := r.FormFile("file")
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		data, _ := io.ReadAll(file)
		mu.Lock()
		sizes = append(sizes, len(data))
		mu.Unlock()
		w.Header().Set("Content-MD5", header.Header.Get("Content-MD5"))
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]any{"name": header.Filename, "size": len(data)})
	}))
	t.Cleanup(volume.Close)
	filerAddress := startCopyTestFiler(t, &copyTestFiler{volumeHost: strings.TrimPrefix(volume.URL, "http://")})
	initCopyTestOptions(t)

	const mb = 1024 * 1024
	for _, tc := range []struct {
		size int
		want []int
	}{
		{2 * mb, []int{mb, mb}},
		{2*mb + 1, []int{1, mb, mb}},
	} {
		sizes = nil
		// Random data, so that no chunk is sent compressed.
		data := make([]byte, tc.size)
		rand.Read(data)
		source := filepath.Join(t.TempDir(), "f.bin")
		if err := os.WriteFile(source, data, 0600); err != nil {
			t.Fatal(err)
		}
		if !runCopy(cmdFilerCopy, []string{source, "http://" + string(filerAddress) + "/dest/"}) || CommandExitStatus() != 0 {
			t.Fatalf("copying %d bytes failed", tc.size)
		}
		slices.Sort(sizes)
		if !slices.Equal(sizes, tc.want) {
			t.Errorf("%d bytes were uploaded as chunks of %v, want %v", tc.size, sizes, tc.want)
		}
	}
}

// An assignment names the collection and replication only when the command line
// does, so that the filer picks them by the rule of the file's path.
func TestFilerCopyLeavesPlacementToTheFiler(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]any{"name": "f", "size": 1})
	}))
	t.Cleanup(volume.Close)
	source := filepath.Join(t.TempDir(), "f.bin")

	for _, tc := range []struct {
		name, folder            string
		size                    int
		collection, replication string // the command line's
	}{
		{name: "one chunk", folder: "/dir/", size: 10},
		{name: "several chunks", folder: "/dir/", size: 1024*1024 + 1},
		{name: "bucket", folder: "/buckets/b/dir/", size: 10},
		{name: "command line", folder: "/dir/", size: 10, collection: "mine", replication: "010"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fake := &copyTestFiler{volumeHost: strings.TrimPrefix(volume.URL, "http://"), collection: "filers", replication: "001", dirBuckets: "/buckets"}
			filerAddress := startCopyTestFiler(t, fake)
			initCopyTestOptions(t)
			*copyOptions.collection, *copyOptions.replication = tc.collection, tc.replication
			if err := os.WriteFile(source, make([]byte, tc.size), 0600); err != nil {
				t.Fatal(err)
			}

			runCopy(cmdFilerCopy, []string{source, "http://" + string(filerAddress) + tc.folder})

			fake.mu.Lock()
			defer fake.mu.Unlock()
			if CommandExitStatus() != 0 || len(fake.assigned) == 0 {
				t.Fatalf("exit status %d after %d assignments", CommandExitStatus(), len(fake.assigned))
			}
			for _, req := range fake.assigned {
				if req.Path != tc.folder+"f.bin" || req.Collection != tc.collection || req.Replication != tc.replication {
					t.Errorf("assigned path %q collection %q replication %q, want %q %q %q", req.Path, req.Collection, req.Replication, tc.folder+"f.bin", tc.collection, tc.replication)
				}
			}
		})
	}

	// enough small chunks that their list is stored as a manifest
	t.Run("manifest", func(t *testing.T) {
		fake := &copyTestFiler{volumeHost: strings.TrimPrefix(volume.URL, "http://")}
		empty, access, concurrent := "", "direct", 8
		worker := &FileCopyWorker{
			options: &CopyOptions{
				replication:        &empty,
				collection:         &empty,
				diskType:           &empty,
				concurrentChunks:   &concurrent,
				grpcDialOption:     grpc.WithTransportCredentials(insecure.NewCredentials()),
				volumeServerAccess: &access,
			},
			filerAddress: startCopyTestFiler(t, fake),
		}
		const chunkSize, chunkCount = 1024, filer.SmallChunkManifestBatch
		if err := os.WriteFile(source, make([]byte, chunkSize*chunkCount), 0600); err != nil {
			t.Fatal(err)
		}
		f, err := os.Open(source)
		if err != nil {
			t.Fatal(err)
		}
		defer f.Close()
		task := FileCopyTask{destinationUrlPath: "/dir/", fileSize: chunkSize * chunkCount, fileMode: 0o644}
		if err := worker.uploadFileInChunks(task, f, chunkCount, chunkSize); err != nil {
			t.Fatal(err)
		}

		fake.mu.Lock()
		defer fake.mu.Unlock()
		if len(fake.assigned) != chunkCount+1 {
			t.Fatalf("%d assignments, want %d chunks and a manifest", len(fake.assigned), chunkCount)
		}
		for _, req := range fake.assigned {
			if req.Path != "/dir/f.bin" {
				t.Errorf("assigned path %q, want /dir/f.bin", req.Path)
			}
		}
	})
}

// Under a filer group a bucket's collection carries the group's prefix; the
// bare bucket name is still accepted, as it was before.
func TestFilerCopyChecksTheBucketCollection(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusCreated)
		json.NewEncoder(w).Encode(map[string]any{"name": "f", "size": 1})
	}))
	t.Cleanup(volume.Close)
	source := filepath.Join(t.TempDir(), "f.bin")
	if err := os.WriteFile(source, make([]byte, 10), 0600); err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		filerGroup, collection string
		accepted               bool
	}{
		{collection: "b", accepted: true},
		{collection: "c"},
		{filerGroup: "g", collection: "g_b", accepted: true},
		{filerGroup: "g", collection: "b", accepted: true},
		{filerGroup: "g", collection: "c"},
	} {
		t.Run(tc.filerGroup+"/"+tc.collection, func(t *testing.T) {
			fake := &copyTestFiler{volumeHost: strings.TrimPrefix(volume.URL, "http://"), dirBuckets: "/buckets", filerGroup: tc.filerGroup}
			filerAddress := startCopyTestFiler(t, fake)
			initCopyTestOptions(t)
			*copyOptions.collection = tc.collection

			runCopy(cmdFilerCopy, []string{source, "http://" + string(filerAddress) + "/buckets/b/"})

			fake.mu.Lock()
			defer fake.mu.Unlock()
			if accepted := len(fake.created) > 0; accepted != tc.accepted || accepted != (CommandExitStatus() == 0) {
				t.Fatalf("copied %v with exit status %d, want copied %v", accepted, CommandExitStatus(), tc.accepted)
			}
		})
	}
}

func TestManifestizeCopyChunksCleanup(t *testing.T) {
	// Two contiguous batches let the second save fail after the first succeeded.
	chunks := make([]*filer_pb.FileChunk, 2*filer.SmallChunkManifestBatch)
	for i := range chunks {
		chunks[i] = &filer_pb.FileChunk{FileId: fmt.Sprintf("1,%x00000001", i+1), Offset: int64(i), Size: 1}
	}
	for _, failOn := range []int{0, 1, 2} {
		t.Run(fmt.Sprintf("failOn=%d", failOn), func(t *testing.T) {
			saveErr := errors.New("manifest save failed")
			saves := 0
			var saved, deleted []*filer_pb.FileChunk
			save := func(io.Reader, string, int64, int64, uint64) (*filer_pb.FileChunk, error) {
				saves++
				if saves == failOn {
					return nil, saveErr
				}
				m := &filer_pb.FileChunk{FileId: fmt.Sprintf("2,%x00000001", saves)}
				saved = append(saved, m)
				return m, nil
			}
			cleanup := func(batch []*filer_pb.FileChunk) { deleted = append(deleted, batch...) }
			result, err := manifestizeCopyChunks(save, cleanup, chunks)
			if failOn == 0 {
				if err != nil || len(result) != 2 || len(deleted) != 0 {
					t.Fatalf("successful copy: %d manifests, %d deletes, err %v", len(result), len(deleted), err)
				}
				return
			}
			if !errors.Is(err, saveErr) {
				t.Fatalf("expected manifest save failure, got %v", err)
			}
			want := append(saved, chunks...)
			if !slices.Equal(deleted, want) {
				t.Fatalf("expected cleanup of %d manifests and %d data chunks, got %d deletes", len(saved), len(chunks), len(deleted))
			}
		})
	}
}

type stalledDeleteVolume struct {
	volume_server_pb.UnimplementedVolumeServerServer
}

func (stalledDeleteVolume) BatchDelete(ctx context.Context, _ *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	<-ctx.Done()
	return nil, ctx.Err()
}

func TestDeleteChunksGivesUpOnStalledVolumeServer(t *testing.T) {
	prev := chunkCleanupTimeout
	chunkCleanupTimeout = 200 * time.Millisecond
	t.Cleanup(func() { chunkCleanupTimeout = prev })

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := lis.Addr().(*net.TCPAddr).Port
	host := lis.Addr().String()
	srv := grpc.NewServer()
	master_pb.RegisterSeaweedServer(srv, &copyTestMaster{location: &master_pb.Location{Url: host, GrpcPort: uint32(port)}})
	volume_server_pb.RegisterVolumeServerServer(srv, stalledDeleteVolume{})
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	operation.InvalidateVolumeIdLocationCache(copyTestVolumeID)
	t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(copyTestVolumeID) })

	worker := &FileCopyWorker{options: &CopyOptions{
		masters:        []string{string(pb.NewServerAddressWithGrpcPort(host, port))},
		grpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
	}}
	done := make(chan struct{})
	go func() {
		worker.deleteChunks([]*filer_pb.FileChunk{{FileId: copyTestVolumeID + ",0100000001"}})
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
		t.Fatal("cleanup still waiting on a stalled volume server")
	}
}

func TestGenFileCopyTaskDestinations(t *testing.T) {
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "sub"), 0755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a.txt", filepath.Join("sub", "b.txt")} {
		if err := os.WriteFile(filepath.Join(root, name), nil, 0644); err != nil {
			t.Fatal(err)
		}
	}
	contents := []string{"/dest/a.txt", "/dest/sub", "/dest/sub/b.txt"}
	subFolder := []string{"/dest/sub", "/dest/sub/b.txt"}

	for _, tc := range []struct {
		cwd, source string
		want        []string
	}{
		{".", ".", contents},
		{".", "./", contents},
		{"sub", "..", contents},
		{".", "./sub", subFolder},
		{".", "sub/", subFolder},
	} {
		t.Run(tc.source, func(t *testing.T) {
			t.Chdir(filepath.Join(root, tc.cwd))
			tasks := make(chan FileCopyTask, 10)
			genFileCopyTask(tc.source, "/dest/", tasks, func(err error) { t.Error(err) })
			close(tasks)
			var got []string
			for task := range tasks {
				got = append(got, task.destinationUrlPath+filepath.Base(task.sourceLocation))
			}
			slices.Sort(got)
			if !slices.Equal(got, tc.want) {
				t.Errorf("copy %q creates %q, want %q", tc.source, got, tc.want)
			}
		})
	}
}

func TestGenFileCopyTaskDotDotThroughSymlink(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Windows collapses .. before following links")
	}
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "real", "inner"), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "real", "c.txt"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join("real", "inner"), filepath.Join(root, "link")); err != nil {
		t.Skip(err)
	}
	t.Chdir(root)

	// The kernel resolves link/.. to real, not to the current folder.
	tasks := make(chan FileCopyTask, 10)
	genFileCopyTask("link"+string(filepath.Separator)+"..", "/dest/", tasks, func(err error) { t.Error(err) })
	close(tasks)
	var got []string
	for task := range tasks {
		got = append(got, task.destinationUrlPath+filepath.Base(task.sourceLocation))
	}
	slices.Sort(got)
	if want := []string{"/dest/c.txt", "/dest/inner"}; !slices.Equal(got, want) {
		t.Errorf("copy link/.. creates %q, want %q", got, want)
	}
}

func TestGenFileCopyTaskSkipsALinkToAFolderAboveIt(t *testing.T) {
	root := filepath.Join(t.TempDir(), "repo")
	if err := os.MkdirAll(filepath.Join(root, "sub"), 0755); err != nil {
		t.Fatal(err)
	}
	for link, target := range map[string]string{"self": ".", filepath.Join("sub", "up"): "..", "other": "sub"} {
		if err := os.Symlink(target, filepath.Join(root, link)); err != nil {
			t.Skip(err)
		}
	}

	tasks := make(chan FileCopyTask, 10)
	skipped := 0
	go func() {
		defer close(tasks)
		genFileCopyTask(root, "/dest/", tasks, func(error) { skipped++ })
	}()
	var got []string
	for task := range tasks {
		if got = append(got, task.destinationUrlPath+filepath.Base(task.sourceLocation)); len(got) > 10 {
			t.Fatalf("the copy does not end: %q", got)
		}
	}
	slices.Sort(got)
	if want := []string{"/dest/repo", "/dest/repo/other", "/dest/repo/sub"}; !slices.Equal(got, want) || skipped != 3 {
		t.Errorf("creates %q and skips %d links, want %q and 3", got, skipped, want)
	}
}

func TestGenFileCopyTaskBareDrive(t *testing.T) {
	if runtime.GOOS != "windows" {
		t.Skip("drive-relative paths exist only on Windows")
	}
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	t.Chdir(root)

	drive := filepath.VolumeName(root)
	tasks := make(chan FileCopyTask, 10)
	genFileCopyTask(drive, "/dest/", tasks, func(err error) { t.Error(err) })
	close(tasks)
	var got []string
	for task := range tasks {
		if !task.fileMode.IsDir() {
			got = append(got, task.sourceLocation)
		}
	}
	if want := []string{drive + "a.txt"}; !slices.Equal(got, want) {
		t.Errorf("copy %s reads %q, want %q", drive, got, want)
	}
}

func TestGenFileCopyTaskCleansRedundantSourceComponents(t *testing.T) {
	root := t.TempDir()
	if err := os.WriteFile(filepath.Join(root, "a.txt"), nil, 0644); err != nil {
		t.Fatal(err)
	}
	sep := string(filepath.Separator)
	tasks := make(chan FileCopyTask, 10)
	genFileCopyTask(root+sep+"."+sep+sep, "/dest/", tasks, func(err error) { t.Error(err) })
	close(tasks)
	var got []string
	for task := range tasks {
		if !task.fileMode.IsDir() {
			got = append(got, task.sourceLocation)
		}
	}
	if want := []string{filepath.Join(root, "a.txt")}; !slices.Equal(got, want) {
		t.Errorf("children read from %q, want %q", got, want)
	}
}

func TestDetectMimeType(t *testing.T) {
	for _, tc := range []struct {
		name    string
		content string
		want    string
	}{
		{"style.css", "body{color:red}", mime.TypeByExtension(".css")},
		{"app.js", "console.log(1)", mime.TypeByExtension(".js")},
		{"logo.SVG", "<svg xmlns='http://www.w3.org/2000/svg'/>", mime.TypeByExtension(".svg")},
		{"empty.json", "", mime.TypeByExtension(".json")},
		// no help from the name: go by the content
		{"notes", "plain words", "text/plain; charset=utf-8"},
		{"picture", "\x89PNG\r\n\x1a\n", "image/png"},
		{"data.unheard-of", "\x00\x01\x02\x03", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := filepath.Join(t.TempDir(), tc.name)
			if err := os.WriteFile(path, []byte(tc.content), 0644); err != nil {
				t.Fatal(err)
			}
			f, err := os.Open(path)
			if err != nil {
				t.Fatal(err)
			}
			defer f.Close()
			if got := detectMimeType(f); got != tc.want {
				t.Errorf("mime type = %q, want %q", got, tc.want)
			}
			if offset, err := f.Seek(0, io.SeekCurrent); err != nil || offset != 0 {
				t.Errorf("file left at %d, %v", offset, err)
			}
		})
	}
}

func TestFilerCopyRejectsInvalidInclude(t *testing.T) {
	old := copyOptions.include
	t.Cleanup(func() { copyOptions.include = old })
	copyOptions.include = new("sample*[")

	stderr, err := os.CreateTemp(t.TempDir(), "stderr")
	if err != nil {
		t.Fatal(err)
	}
	defer stderr.Close()
	oldStderr := os.Stderr
	os.Stderr = stderr
	defer func() { os.Stderr = oldStderr }()

	if runCopy(cmdFilerCopy, []string{t.TempDir(), "http://127.0.0.1:1/dir/"}) {
		t.Fatal("invalid include pattern succeeded")
	}
	got, err := os.ReadFile(stderr.Name())
	if err != nil {
		t.Fatal(err)
	}
	if want := `filer.copy: invalid -include pattern "sample*[": ` + filepath.ErrBadPattern.Error(); !strings.Contains(string(got), want) {
		t.Errorf("stderr = %q, want it to contain %q", got, want)
	}
}
