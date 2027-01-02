package shell

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/protobuf/proto"
)

type fsckIndexMaster struct {
	fakeDiscoveryServer
	topology *master_pb.TopologyInfo
}

func (m *fsckIndexMaster) VolumeList(context.Context, *master_pb.VolumeListRequest) (*master_pb.VolumeListResponse, error) {
	return &master_pb.VolumeListResponse{TopologyInfo: m.topology}, nil
}

// Run with -race to catch collectors sharing the command's error variable.
func TestVolumeFsckConcurrentIndexCollectionError(t *testing.T) {
	failed := &trimTestVolumeServer{}
	failed.gone.Store(true)
	badNode := startConfigureReplicationTestVolumeServer(t, failed, 7)
	var sentIndex atomic.Bool
	healthy := &trimTestVolumeServer{afterIndex: func() { sentIndex.Store(true) }}
	goodNode := startConfigureReplicationTestVolumeServer(t, healthy, 8)
	_, topology := configureReplicationTestEnv(badNode, goodNode)
	master := &fsckIndexMaster{topology: topology}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	defer cancel()
	env.SetNoLock(true)
	env.option.FilerAddress = newFsDuTestCommandEnv(t, newFsDuTestFilerServer()).FilerAddress()

	err := (&commandVolumeFsck{}).Do(nil, env, io.Discard)
	if !sentIndex.Load() {
		t.Fatal("volume 8 did not send its index")
	}
	if err == nil || !strings.Contains(err.Error(), "volume 7 on "+badNode.Id) || !strings.Contains(err.Error(), "volume not found") {
		t.Fatalf("expected the index error from volume 7 on %s, got %v", badNode.Id, err)
	}
}

func TestVolumeFsckCanPurgeDirectory(t *testing.T) {
	testCases := []struct {
		dir      util.FullPath
		expected bool
	}{
		{"/orphan/dir/deep", true},
		{"/orphan", true},
		{"/", false},
		{"/buckets", false},
		{"/buckets/bucket1", false},
		{"/buckets/bucket1/dir", true},
	}
	for _, tc := range testCases {
		c := &commandVolumeFsck{bucketsPath: "/buckets"}
		if actual := c.canPurgeDirectory(tc.dir); actual != tc.expected {
			t.Errorf("canPurgeDirectory(%s) = %v, expected %v", tc.dir, actual, tc.expected)
		}
	}
}

func TestVolumeFsckHttpDeleteRecordsParentDirectory(t *testing.T) {
	filer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.HasPrefix(r.URL.Path, "/locked/") {
			w.WriteHeader(http.StatusForbidden)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer filer.Close()

	verbose := false
	var output bytes.Buffer
	c := &commandVolumeFsck{
		verbose:    &verbose,
		writer:     &output,
		purgedDirs: make(map[util.FullPath]struct{}),
		env:        &CommandEnv{option: &ShellOptions{FilerAddress: pb.ServerAddress(strings.TrimPrefix(filer.URL, "http://"))}},
	}

	c.httpDelete([]purgeItem{{path: "/orphan/dir/deep/file.txt"}, {path: "/locked/dir/file.txt"}})

	if _, found := c.purgedDirs["/orphan/dir/deep"]; !found {
		t.Errorf("expected /orphan/dir/deep to be recorded, got %v", c.purgedDirs)
	}
	if _, found := c.purgedDirs["/locked/dir"]; found {
		t.Errorf("expected a rejected delete not to be recorded, got %v", c.purgedDirs)
	}
	if got := output.String(); got != "DELETE /locked/dir/file.txt failed: 403 Forbidden\n" {
		t.Errorf("delete output = %q, want only the rejected path", got)
	}
}

// stubFilerServer keeps a flat set of full paths and enforces the same delete
// rules as the filer: a directory with children is kept, and so is one modified
// after the caller looked it up. A path in writtenAfterLookup is modified by a
// client right after fsck reads it.
type stubFilerServer struct {
	filer_pb.UnimplementedSeaweedFilerServer
	entries            map[string]*filer_pb.Entry
	writtenAfterLookup map[string]bool
	deleted            []string
	// volumeUrls locates volumes for LookupVolume; other volumes are not found.
	volumeUrls map[string]string
	filerGroup string
	signature  int32
}

func (s *stubFilerServer) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets", FilerGroup: s.filerGroup, Signature: s.signature}, nil
}

func (s *stubFilerServer) Ping(context.Context, *filer_pb.PingRequest) (*filer_pb.PingResponse, error) {
	return &filer_pb.PingResponse{LogCompleteTsNs: math.MaxInt64}, nil
}

// SubscribeMetadata: nothing changes here.
func (s *stubFilerServer) SubscribeMetadata(*filer_pb.SubscribeMetadataRequest, filer_pb.SeaweedFiler_SubscribeMetadataServer) error {
	return nil
}

func (s *stubFilerServer) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	resp := &filer_pb.LookupVolumeResponse{LocationsMap: make(map[string]*filer_pb.Locations)}
	for _, vid := range req.VolumeIds {
		if url, found := s.volumeUrls[vid]; found {
			resp.LocationsMap[vid] = &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: url, PublicUrl: url}}}
		}
	}
	return resp, nil
}

func (s *stubFilerServer) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	fullPath := string(util.NewFullPath(req.Directory, req.Name))
	entry := s.entries[fullPath]
	if entry != nil && s.writtenAfterLookup[fullPath] {
		seen := &filer_pb.Entry{IsDirectory: entry.IsDirectory, Attributes: &filer_pb.FuseAttributes{Mtime: entry.Attributes.GetMtime()}}
		entry.Attributes.Mtime++
		return &filer_pb.LookupDirectoryEntryResponse{Entry: seen}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (s *stubFilerServer) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	var names []string
	children := make(map[string]*filer_pb.Entry)
	for path, entry := range s.entries {
		parent, name := util.FullPath(path).DirAndName()
		if parent != req.Directory || name == "" {
			continue
		}
		if name < req.StartFromFileName || (name == req.StartFromFileName && !req.InclusiveStartFrom) {
			continue
		}
		names = append(names, name)
		children[name] = entry
	}
	sort.Strings(names)
	for _, name := range names {
		stored := children[name]
		entry := &filer_pb.Entry{
			Name:        name,
			IsDirectory: stored.IsDirectory,
			Chunks:      stored.Chunks,
			Attributes:  stored.Attributes,
			HardLinkId:  stored.HardLinkId,
		}
		if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
			return err
		}
	}
	return nil
}

func (s *stubFilerServer) DeleteEntry(ctx context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	fullPath := string(util.NewFullPath(req.Directory, req.Name))
	entry, found := s.entries[fullPath]
	if !found {
		return &filer_pb.DeleteEntryResponse{Error: filer_pb.ErrNotFound.Error()}, nil
	}
	entryNewer := false
	if req.IfNotModifiedAfterNs > 0 {
		entryNewer = entry.Attributes.GetMtime()*1e9+int64(entry.Attributes.GetMtimeNs()) > req.IfNotModifiedAfterNs
	} else if req.IfNotModifiedAfter > 0 {
		entryNewer = entry.Attributes.GetMtime() > req.IfNotModifiedAfter
	}
	if entryNewer {
		return &filer_pb.DeleteEntryResponse{}, nil
	}
	for path := range s.entries {
		if strings.HasPrefix(path, fullPath+"/") {
			return &filer_pb.DeleteEntryResponse{Error: filer.MsgFailDelNonEmptyFolder + ": " + fullPath}, nil
		}
	}
	delete(s.entries, fullPath)
	s.deleted = append(s.deleted, fullPath)
	return &filer_pb.DeleteEntryResponse{}, nil
}

// startStubFiler serves stub on a random localhost port and returns the shell
// environment whose filer client reaches it.
func startStubFiler(t *testing.T, stub *stubFilerServer) *CommandEnv {
	t.Helper()
	return &CommandEnv{
		option: &ShellOptions{
			FilerAddress:   startFiler(t, stub),
			GrpcDialOption: grpc.WithTransportCredentials(insecure.NewCredentials()),
		},
		MasterClient: wdclient.NewMasterClient(grpc.WithTransportCredentials(insecure.NewCredentials()), "", "shell", "", "", "", pb.ServerDiscovery{}),
	}
}

func startFiler(t *testing.T, server filer_pb.SeaweedFilerServer) pb.ServerAddress {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	srv := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(srv, server)
	go srv.Serve(lis)
	t.Cleanup(srv.Stop)
	pb.InvalidateGrpcConnection(lis.Addr().String())
	return pb.ServerAddress(fmt.Sprintf("127.0.0.1:1.%d", lis.Addr().(*net.TCPAddr).Port))
}

// startStubManifestVolume serves each manifest's chunks as its blob and returns
// the server's address, for a stubFilerServer's volumeUrls.
func startStubManifestVolume(t *testing.T, manifests map[*filer_pb.FileChunk][]*filer_pb.FileChunk) string {
	t.Helper()
	blobs := make(map[string][]byte, len(manifests))
	for manifest, held := range manifests {
		blob, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: held})
		if err != nil {
			t.Fatalf("marshal manifest: %v", err)
		}
		blobs["/"+manifest.GetFileIdString()] = blob
	}
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		blob, found := blobs[r.URL.Path]
		if !found {
			http.NotFound(w, r)
			return
		}
		w.Write(blob)
	}))
	t.Cleanup(volume.Close)
	return strings.TrimPrefix(volume.URL, "http://")
}

func TestVolumeFsckPurgeEmptyDirectories(t *testing.T) {
	settled := &filer_pb.FuseAttributes{Mtime: time.Now().Add(-time.Hour).Unix()}
	directory := &filer_pb.Entry{IsDirectory: true, Attributes: settled}
	stub := &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/orphan":                 directory,
		"/orphan/dir":             directory,
		"/orphan/dir/deep":        directory,
		"/orphan/dir/wide":        directory,
		"/keep":                   directory,
		"/keep/file.txt":          {},
		"/buckets":                directory,
		"/buckets/bucket1":        directory,
		"/buckets/bucket1/folder": {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mime: "application/octet-stream", Mtime: settled.Mtime}},
		// an S3 Tables record is there for itself
		"/buckets/bucket1/ns": {IsDirectory: true, Attributes: settled, Extended: map[string][]byte{s3_constants.ExtS3TablesPrefix + "metadata": []byte("{}")}},
		// no mtime to condition a delete on, so it stays
		"/nomtime":     {IsDirectory: true},
		"/nomtime/dir": {IsDirectory: true},
	}}

	verbose := false
	c := &commandVolumeFsck{
		verbose:     &verbose,
		writer:      io.Discard,
		bucketsPath: "/buckets",
		purgedDirs: map[util.FullPath]struct{}{
			"/orphan/dir/deep":        {},
			"/orphan/dir/wide":        {},
			"/keep":                   {},
			"/buckets/bucket1/folder": {},
			"/buckets/bucket1/ns":     {},
			"/nomtime/dir":            {},
		},
		env: startStubFiler(t, stub),
	}

	c.purgeEmptyDirectories()

	// the two emptied leaves, then the parent they shared, then its own parent
	expected := []string{"/orphan/dir/deep", "/orphan/dir/wide", "/orphan/dir", "/orphan"}
	sort.Strings(expected)
	sort.Strings(stub.deleted)
	if strings.Join(stub.deleted, ",") != strings.Join(expected, ",") {
		t.Errorf("deleted %v, expected %v", stub.deleted, expected)
	}
}

func TestVolumeFsckPurgeEmptyDirectoriesKeepsFreshDirectory(t *testing.T) {
	stub := &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/fresh":     {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()}},
		"/fresh/dir": {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix()}},
	}}

	verbose := false
	c := &commandVolumeFsck{
		verbose:     &verbose,
		writer:      io.Discard,
		bucketsPath: "/buckets",
		purgedDirs:  map[util.FullPath]struct{}{"/fresh/dir": {}},
		env:         startStubFiler(t, stub),
	}

	c.purgeEmptyDirectories()

	if len(stub.deleted) > 0 {
		t.Errorf("deleted %v, expected a directory modified within the quiet period to be kept", stub.deleted)
	}
}

func TestVolumeFsckPurgeEmptyDirectoriesKeepsChangedDirectory(t *testing.T) {
	stub := &stubFilerServer{
		entries: map[string]*filer_pb.Entry{
			"/race":     {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Add(-time.Hour).Unix()}},
			"/race/dir": {IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Add(-time.Hour).Unix()}},
		},
		writtenAfterLookup: map[string]bool{"/race/dir": true},
	}

	verbose := false
	c := &commandVolumeFsck{
		verbose:     &verbose,
		writer:      io.Discard,
		bucketsPath: "/buckets",
		purgedDirs:  map[util.FullPath]struct{}{"/race/dir": {}},
		env:         startStubFiler(t, stub),
	}

	c.purgeEmptyDirectories()

	if len(stub.deleted) > 0 {
		t.Errorf("deleted %v, expected a directory written to after the lookup to be kept", stub.deleted)
	}
}

// The purge pool may run at most `workers` deletes at once, and at least one
// even when the flag is set to zero.
func eachPurgePath(deleteFn func(util.FullPath)) func([]purgeItem) {
	return func(batch []purgeItem) {
		for _, it := range batch {
			deleteFn(it.path)
		}
	}
}

func TestVolumeFsckPurgeWorkerLimit(t *testing.T) {
	gate := make(chan struct{})
	var inFlight, maxSeen, processed atomic.Int32
	queue, finish := startPurgeWorkers(3, eachPurgePath(func(util.FullPath) {
		n := inFlight.Add(1)
		for {
			m := maxSeen.Load()
			if n <= m || maxSeen.CompareAndSwap(m, n) {
				break
			}
		}
		<-gate
		inFlight.Add(-1)
		processed.Add(1)
	}))

	for i := 0; i < 10; i++ {
		queue(purgeItem{path: util.FullPath(fmt.Sprintf("/p/%d", i))})
	}
	deadline := time.Now().Add(5 * time.Second)
	for inFlight.Load() < 3 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if got := inFlight.Load(); got != 3 {
		t.Fatalf("in-flight deletes %d, want the 3-worker limit", got)
	}
	time.Sleep(10 * time.Millisecond)
	if got := maxSeen.Load(); got > 3 {
		t.Fatalf("saw %d concurrent deletes, want at most 3", got)
	}
	close(gate)
	finish()
	if got := processed.Load(); got != 10 {
		t.Fatalf("processed %d deletes, want all 10 drained", got)
	}
}

func TestVolumeFsckPurgeWorkersAtLeastOne(t *testing.T) {
	var processed atomic.Int32
	queue, finish := startPurgeWorkers(0, eachPurgePath(func(util.FullPath) { processed.Add(1) }))
	for i := 0; i < 5; i++ {
		queue(purgeItem{path: util.FullPath(fmt.Sprintf("/p/%d", i))})
	}
	finish()
	if got := processed.Load(); got != 5 {
		t.Fatalf("processed %d deletes, want 5", got)
	}
}

// Deletes of paths sharing a hard link id must never overlap: the filer
// decrements a shared counter non-atomically, so concurrent deletes of the
// same id would both read N and write back N-1.
func TestVolumeFsckPurgeHardLinksSerialized(t *testing.T) {
	var inFlight, maxSeen, processed atomic.Int32
	gate := make(chan struct{})
	queue, finish := startPurgeWorkers(8, eachPurgePath(func(util.FullPath) {
		n := inFlight.Add(1)
		for {
			m := maxSeen.Load()
			if n <= m || maxSeen.CompareAndSwap(m, n) {
				break
			}
		}
		<-gate
		inFlight.Add(-1)
		processed.Add(1)
	}))
	for i := 0; i < 8; i++ {
		queue(purgeItem{path: util.FullPath(fmt.Sprintf("/hl/%d", i)), hardLinkId: []byte{9, 9, 9}})
	}
	time.Sleep(50 * time.Millisecond)
	if got := maxSeen.Load(); got > 1 {
		t.Fatalf("saw %d concurrent deletes on one hard link id, want 1", got)
	}
	close(gate)
	finish()
	if got := processed.Load(); got != 8 {
		t.Fatalf("processed %d deletes, want 8", got)
	}
}

// A file outside the selected volumes' bucket can still reference their
// chunks — a filer can bind a collection to any path — so the filer walk must
// reach them or their live chunks would be reported as orphans.
func TestVolumeFsckCollectFilerFileIdsReachesOutsideBucket(t *testing.T) {
	tempDir := t.TempDir()
	chunk := func(fileKey uint64) *filer_pb.FileChunk {
		return &filer_pb.FileChunk{Size: 1, Fid: &filer_pb.FileId{VolumeId: 7, FileKey: fileKey, Cookie: 1}}
	}
	directory := &filer_pb.Entry{IsDirectory: true}
	stub := &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/":                     directory,
		"/buckets":              directory,
		"/buckets/col1":         directory,
		"/buckets/col1/object":  {Chunks: []*filer_pb.FileChunk{chunk(11)}},
		"/topics":               directory,
		"/topics/system-log":    {Chunks: []*filer_pb.FileChunk{chunk(22)}},
		"/topics/.system":       directory,
		"/topics/.system/log":   directory,
		"/topics/.system/log/a": {Chunks: []*filer_pb.FileChunk{{Size: 1, Fid: &filer_pb.FileId{VolumeId: 8, FileKey: 44, Cookie: 1}}}},
	}}

	verbose, findMissing, verify, force := false, false, false, false
	c := &commandVolumeFsck{
		tempFolder:               tempDir,
		verbose:                  &verbose,
		findMissingChunksInFiler: &findMissing,
		verifyNeedle:             &verify,
		forcePurging:             &force,
		writer:                   io.Discard,
		bucketsPath:              "/buckets",
		env:                      startStubFiler(t, stub),
	}

	vinfo := map[string]map[uint32]VInfo{"dn1": {7: {collection: "col1"}}}
	if err := c.collectFilerFileIdAndPaths(vinfo, false, func(purgeItem) {}, 0, 0); err != nil {
		t.Fatalf("collect filer file ids: %v", err)
	}
	if len(c.metaLogFileKeys) != 1 || len(c.metaLogFileKeys[8]) == 0 {
		t.Errorf("metadata logs: %v, want them on volume 8 alone", c.metaLogFileKeys)
	}

	db := needle_map.NewMemDb()
	for _, needleId := range []types.NeedleId{11, 22, 33} {
		if err := db.Set(needleId, types.ToOffset(16), types.Size(1)); err != nil {
			t.Fatalf("seed volume idx: %v", err)
		}
	}
	if err := db.SaveToIdx(getVolumeFileIdFile(tempDir, "dn1", 7)); err != nil {
		t.Fatalf("write volume idx: %v", err)
	}
	db.Close()

	inUseCount, orphanFileIds, _, err := c.oneVolumeFileIdsSubtractFilerFileIds("dn1", 7, &VInfo{collection: "col1"}, 0, 0)
	if err != nil {
		t.Fatalf("subtract filer file ids: %v", err)
	}
	if inUseCount != 2 {
		t.Fatalf("in-use count %d, want 2 (the in-bucket and out-of-bucket references)", inUseCount)
	}
	if len(orphanFileIds) != 1 {
		t.Fatalf("orphans %v, want only the unreferenced needle", orphanFileIds)
	}
	if want := types.NeedleId(33).FileId(7); orphanFileIds[0] != want {
		t.Fatalf("orphan %s, want the unreferenced needle %s", orphanFileIds[0], want)
	}
}

// Hard links of a metadata log have the same chunks, and each is an entry to purge.
func TestVolumeFsckReportsEveryLogFileWithAMissingChunk(t *testing.T) {
	directory := &filer_pb.Entry{IsDirectory: true}
	log := &filer_pb.Entry{Chunks: []*filer_pb.FileChunk{{Size: 1, Fid: &filer_pb.FileId{VolumeId: 8, FileKey: 44, Cookie: 1}}}}
	stub := &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/":                     directory,
		"/topics":               directory,
		"/topics/.system":       directory,
		"/topics/.system/log":   directory,
		"/topics/.system/log/a": log,
		"/topics/.system/log/b": log,
	}}
	verbose, findMissing := false, true
	c := &commandVolumeFsck{
		tempFolder:               t.TempDir(),
		verbose:                  &verbose,
		findMissingChunksInFiler: &findMissing,
		writer:                   io.Discard,
		env:                      startStubFiler(t, stub),
	}
	var queued []string
	if err := c.collectFilerFileIdAndPaths(nil, true, func(item purgeItem) { queued = append(queued, string(item.path)) }, 0, 0); err != nil {
		t.Fatal(err)
	}
	slices.Sort(queued)
	if want := []string{"/topics/.system/log/a", "/topics/.system/log/b"}; !slices.Equal(queued, want) {
		t.Errorf("queued %v, want %v", queued, want)
	}
}

// Orphans found by the per-volume check go through the same purge queue as
// the missing-volume path, and the fid file keeps each entry's hard link id
// so same-id deletes still land on one worker.
func TestVolumeFsckCheckOneVolumeQueuesOrphansWithHardLinkId(t *testing.T) {
	tempDir := t.TempDir()
	var verbose bool
	var buf bytes.Buffer
	c := &commandVolumeFsck{tempFolder: tempDir, verbose: &verbose, writer: &buf}

	volumeId := uint32(7)
	db := needle_map.NewMemDb()
	if err := db.Set(types.NeedleId(11), types.ToOffset(16), types.Size(1)); err != nil {
		t.Fatalf("seed volume idx: %v", err)
	}
	if err := db.SaveToIdx(getVolumeFileIdFile(tempDir, "dn1", volumeId)); err != nil {
		t.Fatalf("write volume idx: %v", err)
	}
	db.Close()

	f, err := os.Create(getFilerFileIdFile(tempDir, volumeId))
	if err != nil {
		t.Fatalf("create fid file: %v", err)
	}
	writeFid := func(fileKey uint64, cookie uint32, p string, hardLinkId []byte) {
		buffer := make([]byte, readbufferSize)
		util.Uint64toBytes(buffer, fileKey)
		util.Uint32toBytes(buffer[8:], cookie)
		util.Uint32toBytes(buffer[12:], uint32(len(p)))
		if _, err := f.Write(buffer); err != nil {
			t.Fatalf("write fid header: %v", err)
		}
		if _, err := f.Write([]byte(p)); err != nil {
			t.Fatalf("write fid path: %v", err)
		}
		util.Uint32toBytes(buffer[:4], uint32(len(hardLinkId)))
		if _, err := f.Write(buffer[:4]); err != nil {
			t.Fatalf("write fid hard link id size: %v", err)
		}
		if _, err := f.Write(hardLinkId); err != nil {
			t.Fatalf("write fid hard link id: %v", err)
		}
	}
	writeFid(11, 1, "/keep/a", nil)
	writeFid(22, 2, "/orphan/b", []byte{1, 2, 3})
	writeFid(33, 3, "/orphan/c", nil)
	if err := f.Close(); err != nil {
		t.Fatalf("close fid file: %v", err)
	}

	var queued []purgeItem
	if err := c.oneVolumeFileIdsCheckOneVolume("dn1", volumeId, func(it purgeItem) {
		queued = append(queued, it)
	}); err != nil {
		t.Fatalf("check volume: %v", err)
	}
	if len(queued) != 2 {
		t.Fatalf("queued %d purges, want 2 (the two orphans): %v", len(queued), queued)
	}
	if queued[0].path != "/orphan/b" || queued[1].path != "/orphan/c" {
		t.Fatalf("queued paths %v, want /orphan/b then /orphan/c", queued)
	}
	if !bytes.Equal(queued[0].hardLinkId, []byte{1, 2, 3}) {
		t.Fatalf("queued hardLinkId %v, want [1 2 3]", queued[0].hardLinkId)
	}
	if queued[1].hardLinkId != nil {
		t.Fatalf("queued hardLinkId %v, want nil", queued[1].hardLinkId)
	}
}

// A .fid file cut short inside the hard link id field is corrupt input, not a
// record without a link id: the reader must fail instead of emitting the entry
// with a nil id.
func TestReadFilerFileIdFileRejectsTruncatedHardLinkId(t *testing.T) {
	tempDir := t.TempDir()
	var verbose bool
	c := &commandVolumeFsck{tempFolder: tempDir, verbose: &verbose, writer: io.Discard}

	f, err := os.Create(getFilerFileIdFile(tempDir, 7))
	if err != nil {
		t.Fatalf("create fid file: %v", err)
	}
	buffer := make([]byte, readbufferSize)
	util.Uint64toBytes(buffer, 11)
	util.Uint32toBytes(buffer[8:], 1)
	util.Uint32toBytes(buffer[12:], uint32(len("/orphan/b")))
	if _, err := f.Write(buffer); err != nil {
		t.Fatalf("write fid header: %v", err)
	}
	if _, err := f.Write([]byte("/orphan/b")); err != nil {
		t.Fatalf("write fid path: %v", err)
	}
	if _, err := f.Write([]byte{0, 0}); err != nil {
		t.Fatalf("write partial hard link id size: %v", err)
	}
	if err := f.Close(); err != nil {
		t.Fatalf("close fid file: %v", err)
	}

	err = c.readFilerFileIdFile(7, func(types.NeedleId, util.FullPath, []byte) {
		t.Fatal("callback fired for a truncated record")
	})
	if err == nil {
		t.Fatal("expected an error for a truncated hard link id size")
	}
}

func TestVolumeFsckPurgeBatchWorkersProcessesBatches(t *testing.T) {
	var totalProcessed atomic.Int32
	var maxBatchSeen atomic.Int32
	var batchCount atomic.Int32

	batchGate := make(chan struct{})
	queue, finish := startPurgeWorkers(1, func(batch []purgeItem) {
		<-batchGate
		count := int32(len(batch))
		totalProcessed.Add(count)
		batchCount.Add(1)
		for {
			cur := maxBatchSeen.Load()
			if count <= cur || maxBatchSeen.CompareAndSwap(cur, count) {
				break
			}
		}
	})

	// Queue 10 items while worker is gated
	for i := 0; i < 10; i++ {
		queue(purgeItem{path: util.FullPath(fmt.Sprintf("/item/%d", i))})
	}
	close(batchGate)
	finish()

	if got := totalProcessed.Load(); got != 10 {
		t.Fatalf("processed %d items, want 10", got)
	}
	if max := maxBatchSeen.Load(); max < 2 {
		t.Fatalf("expected batch size >= 2 when draining queued items, got %d", max)
	}
}

func TestVolumeFsckCheckOneVolumeDeduplicatesMissingChunksForSamePath(t *testing.T) {
	tempDir := t.TempDir()
	var verbose bool
	var buf bytes.Buffer
	c := &commandVolumeFsck{tempFolder: tempDir, verbose: &verbose, writer: &buf}

	volumeId := uint32(8)
	db := needle_map.NewMemDb()
	if err := db.SaveToIdx(getVolumeFileIdFile(tempDir, "dn1", volumeId)); err != nil {
		t.Fatalf("write empty volume idx: %v", err)
	}
	db.Close()

	f, err := os.Create(getFilerFileIdFile(tempDir, volumeId))
	if err != nil {
		t.Fatalf("create fid file: %v", err)
	}
	writeFid := func(fileKey uint64, cookie uint32, p string, hardLinkId []byte) {
		buffer := make([]byte, readbufferSize)
		util.Uint64toBytes(buffer, fileKey)
		util.Uint32toBytes(buffer[8:], cookie)
		util.Uint32toBytes(buffer[12:], uint32(len(p)))
		if _, err := f.Write(buffer); err != nil {
			t.Fatalf("write fid header: %v", err)
		}
		if _, err := f.Write([]byte(p)); err != nil {
			t.Fatalf("write fid path: %v", err)
		}
		util.Uint32toBytes(buffer[:4], uint32(len(hardLinkId)))
		if _, err := f.Write(buffer[:4]); err != nil {
			t.Fatalf("write fid hard link id size: %v", err)
		}
		if _, err := f.Write(hardLinkId); err != nil {
			t.Fatalf("write fid hard link id: %v", err)
		}
	}

	// Two chunks for the same file, both missing from volume idx
	writeFid(101, 1, "/orphan/same_file.txt", nil)
	writeFid(102, 1, "/orphan/same_file.txt", nil)
	// Another file
	writeFid(103, 1, "/orphan/another_file.txt", nil)
	if err := f.Close(); err != nil {
		t.Fatalf("close fid file: %v", err)
	}

	var queued []purgeItem
	if err := c.oneVolumeFileIdsCheckOneVolume("dn1", volumeId, func(it purgeItem) {
		queued = append(queued, it)
	}); err != nil {
		t.Fatalf("check volume: %v", err)
	}

	if len(queued) != 2 {
		t.Fatalf("queued %d purges, want 2 (deduplicated): %v", len(queued), queued)
	}
	if queued[0].path != "/orphan/same_file.txt" || queued[1].path != "/orphan/another_file.txt" {
		t.Fatalf("queued paths %v, want /orphan/same_file.txt and /orphan/another_file.txt", queued)
	}
}

func TestVolumeFsckHttpDeleteBatchDeduplicatesAndRecordsDirs(t *testing.T) {
	var requestCount, flakyCount atomic.Int32
	filer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requestCount.Add(1)
		if strings.HasPrefix(r.URL.Path, "/fail/") {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/flaky/") && flakyCount.Add(1) == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	}))
	defer filer.Close()

	verbose := false
	var output bytes.Buffer
	c := &commandVolumeFsck{
		verbose:    &verbose,
		writer:     &output,
		purgedDirs: make(map[util.FullPath]struct{}),
		env:        &CommandEnv{option: &ShellOptions{FilerAddress: pb.ServerAddress(strings.TrimPrefix(filer.URL, "http://"))}},
	}

	items := []purgeItem{
		{path: "/dir1/file1.txt"},
		{path: "/dir1/file1.txt"}, // duplicate within batch
		{path: "/dir2/file2.txt"},
		{path: "/fail/file3.txt"},
		{path: "/flaky/file4.txt"},
		{path: "/flaky/file4.txt"}, // retried after the first delete failed
	}

	c.httpDelete(items)

	if got := requestCount.Load(); got != 5 {
		t.Fatalf("received %d requests, want 5", got)
	}
	if _, found := c.purgedDirs["/flaky"]; !found {
		t.Errorf("expected /flaky to be recorded after the retried delete")
	}
	if _, found := c.purgedDirs["/dir1"]; !found {
		t.Errorf("expected /dir1 to be recorded in purgedDirs")
	}
	if _, found := c.purgedDirs["/dir2"]; !found {
		t.Errorf("expected /dir2 to be recorded in purgedDirs")
	}
	if _, found := c.purgedDirs["/fail"]; found {
		t.Errorf("expected /fail not to be recorded in purgedDirs on 404")
	}
}

func TestUnreadFilerGroup(t *testing.T) {
	groups := func(names ...string) map[string]bool {
		set := make(map[string]bool)
		for _, name := range names {
			set[name] = true
		}
		return set
	}
	for _, tc := range []struct {
		collection     string
		inUse          bool
		read, logged   map[string]bool
		unread, unsure bool
	}{
		{"west_photos", false, groups(""), nil, true, false},
		{"west_photos", true, groups(""), nil, false, false}, // no named group in sight
		{"west_photos", true, groups("", "east"), nil, false, true},
		{"west_photos", true, groups(""), groups("east"), false, true},
		{"west_photos", true, groups(""), groups("west"), true, false},
		{"west_photos", true, groups("", "west"), groups("west"), false, false},
		{"photos", true, groups("west"), nil, false, true},
		{"photos", true, groups(""), groups("west"), false, false},
		{"", true, groups("west"), nil, false, false},
		// a folder written through a filer of west can have an underscore
		{"west_team_photos", false, groups("west_team"), groups("west", "west_team"), false, true},
		{"west_team_photos", true, groups("west_team"), groups("west"), false, true},
		{"west_team_photos", true, groups("west_team", "west"), groups("west"), false, false},
		{"west_team_photos", false, groups("west"), groups("west_team"), true, false},
		// west keeps its logs where "west_" has its bucket "meta"
		{"west__meta", true, groups("west"), groups("west", "west_"), true, false},
		{"west__meta", true, groups("west"), groups("west"), false, false},
		{"west__meta", true, groups("west", "west_"), groups("west", "west_"), false, false},
		{"west__meta", false, groups(""), groups("west", "west_"), true, false},
	} {
		_, unread, unsure := unreadFilerGroup(tc.collection, tc.inUse, tc.read, tc.logged)
		if unread != tc.unread || unsure != tc.unsure {
			t.Errorf("collection %q, in use %v, read %v, logged %v: unread %v unsure %v", tc.collection, tc.inUse, tc.read, tc.logged, unread, unsure)
		}
	}
}

func TestWhyNotPurge(t *testing.T) {
	set := func(names ...string) map[string]bool {
		set := make(map[string]bool)
		for _, name := range names {
			set[name] = true
		}
		return set
	}
	for _, tc := range []struct {
		collection                 string
		named, inUse, groupMissing bool
		metaLogs, read, logged     map[string]bool
		want                       string // part of the reason
	}{
		{collection: "photos", read: set("")},
		{collection: "logs", metaLogs: set("logs"), read: set(""), want: "-collection=logs"},
		{collection: "logs", named: true, metaLogs: set("logs"), read: set("")},
		{collection: "west__meta", metaLogs: set("west__meta"), read: set(""), logged: set("west"), want: "-collection=west__meta"},
		{collection: "west__meta", named: true, metaLogs: set("west__meta"), read: set(""), logged: set("west")},
		{collection: "west_photos", named: true, read: set(""), logged: set("west"), want: "collection.delete"},
		{collection: "west__meta", named: true, metaLogs: set("west__meta"), read: set("west"), logged: set("west", "west_"), want: `filer group "west_"`},
		{collection: "west__meta", named: true, metaLogs: set("west__meta"), read: set(""), logged: set("west", "west_"), want: `filer group "west_"`},
		{collection: "west_team_photos", read: set("west_team"), logged: set("west"), want: "-collection=west_team_photos"},
		{collection: "west_team_photos", named: true, read: set("west_team"), logged: set("west")},
		// The default group keeps its logs in the collection of a bucket of west.
		{collection: "west_photos", named: true, metaLogs: set("west_photos"), read: set(""), logged: set("west"), want: "start one"},
		{collection: "west_photos", named: true, inUse: true, metaLogs: set("west_photos"), read: set(""), logged: set("west"), want: "start one"},
		{collection: "west_photos", named: true, inUse: true, metaLogs: set("west_photos"), read: set("", "west"), logged: set("west")},
		{collection: "west_photos", inUse: true, read: set("", "east"), want: "-collection=west_photos"},
		{collection: "west_photos", named: true, inUse: true, read: set("", "east")},
		{collection: "", groupMissing: true, read: set("west"), want: "-collection=_default"},
		{collection: "", named: true, groupMissing: true, read: set("west")},
		// where a filer puts its logs while their collection has no volume for them
		{collection: "", metaLogs: set(""), read: set(""), want: "-collection=_default"},
		{collection: "", named: true, metaLogs: set(""), read: set("")},
	} {
		got := whyNotPurge(tc.collection, tc.named, tc.inUse, tc.groupMissing, tc.metaLogs, tc.read, tc.logged)
		if (got == "") != (tc.want == "") || !strings.Contains(got, tc.want) {
			t.Errorf("%+v: got %q", tc, got)
		}
	}
}

func TestRenamedFilerGroups(t *testing.T) {
	former := []filer.FormerFilerGroup{{FilerGroup: "east", UntilNs: 1}, {FilerGroup: "", UntilNs: 1}}
	west := map[string]bool{"west": true}
	for _, tc := range []struct {
		collection string
		inUse      bool
		logged     string
		want       []string
	}{
		{"east_photos", false, "east", []string{"east"}},
		{"east_photos", true, "east", []string{"east"}},
		{"east_photos", true, "", []string{"east"}},
		{"photos", true, "", []string{""}},
		{"west_photos", true, "", nil},
		{"north_photos", false, "east", nil},
		{"east_team_photos", false, "east", nil}, // or a bucket of east_team
		{"north_east_photos", true, "north", nil},
	} {
		got := renamedFilerGroups(tc.collection, tc.inUse, west, map[string]bool{tc.logged: tc.logged != ""}, former)
		if !slices.Equal(got, tc.want) {
			t.Errorf("%+v: got %q", tc, got)
		}
	}
	if len(west) != 1 {
		t.Errorf("the groups read became %v", west)
	}
}

func TestAdvisedCollectionFlagNamesTheCollection(t *testing.T) {
	for collection, want := range map[string]string{
		"logs":       "-collection=logs",
		"logs(2024)": "-collection=logs(2024)",
		"logs(2024":  `-collection='logs\(2024'`,
		"logs 2024":  `-collection='logs\x202024'`,
		" logs":      `-collection='\x20logs'`,
		"logs,2024":  `-collection='logs\x2c2024'`,
		"logs;2024":  `-collection='logs\x3b2024'`,
		`o'logs"`:    `-collection='o\x27logs\x22'`,
		"":           "-collection=_default",

		"_default":        `-collection='\x5fdefault'`,
		"ALL_COLLECTIONS": `-collection='\x41LL_COLLECTIONS'`,
		"EACH_COLLECTION": `-collection='\x45ACH_COLLECTION'`,
	} {
		flag := collectionFlag(collection)
		if flag != want {
			t.Errorf("collection %q: got %s, want %s", collection, flag, want)
		}
		_, args, _ := SplitScriptCommand("volume.fsck " + flag)
		if len(args) != 1 {
			t.Errorf("%s is %d arguments", flag, len(args))
			continue
		}
		matcher, err := wildcard.CompileCollectionMatcher(strings.TrimPrefix(args[0], "-collection="))
		if err != nil || !matcher.Names(collection) {
			t.Errorf("%s does not name collection %q: %v", flag, collection, err)
		}
	}
}

func TestMetaLogCollections(t *testing.T) {
	collections, filerGroups := metaLogCollections(map[string]bool{"west_audit": true}, map[uint32]map[uint64]bool{1: {5: true}, 2: {6: true}}, map[uint32]string{
		1: "", 2: "west_logs", 3: "west_logs", 4: "_meta", 5: "east__meta", 6: "photos", 7: "west_audit",
	})
	if want := map[string]bool{"": true, "west_logs": true, "west_audit": true, "_meta": true, "east__meta": true}; !maps.Equal(collections, want) {
		t.Errorf("collections %v, want %v", collections, want)
	}
	if want := map[string]bool{"east": true}; !maps.Equal(filerGroups, want) {
		t.Errorf("filer groups %v, want %v", filerGroups, want)
	}
}

func TestVolumeFsckCollectFilerFileIdsReportsFailedFlush(t *testing.T) {
	if _, err := os.Stat("/dev/full"); err != nil {
		t.Skip("needs /dev/full")
	}
	tempDir := t.TempDir()
	if err := os.Symlink("/dev/full", getFilerFileIdFile(tempDir, 7)); err != nil {
		t.Fatalf("link fid file to /dev/full: %v", err)
	}
	directory := &filer_pb.Entry{IsDirectory: true}
	stub := &stubFilerServer{entries: map[string]*filer_pb.Entry{
		"/":     directory,
		"/file": {Chunks: []*filer_pb.FileChunk{{Size: 1, Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 11, Cookie: 1}}}},
	}}

	verbose, findMissing, verify, force := false, false, false, false
	c := &commandVolumeFsck{
		tempFolder:               tempDir,
		verbose:                  &verbose,
		findMissingChunksInFiler: &findMissing,
		verifyNeedle:             &verify,
		forcePurging:             &force,
		writer:                   io.Discard,
		bucketsPath:              "/buckets",
		env:                      startStubFiler(t, stub),
	}

	vinfo := map[string]map[uint32]VInfo{"dn1": {7: {}}}
	if err := c.collectFilerFileIdAndPaths(vinfo, false, func(purgeItem) {}, 0, 0); err == nil {
		t.Fatal("expected the failed fid file write to be reported")
	}
}

type fsckEcTestVolumeServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	ecx, ecj   []byte
	journalErr error
}

func (s *fsckEcTestVolumeServer) CopyFile(req *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	content := s.ecx
	if req.Ext == ".ecj" {
		if s.journalErr != nil {
			return s.journalErr
		}
		content = s.ecj
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: content})
}

func TestVolumeFsckChecksAnEcVolumeOnceWithEveryDeleteJournal(t *testing.T) {
	var ecx []byte
	for _, key := range []types.NeedleId{1, 2, 3} {
		ecx = append(ecx, needle_map.ToBytes(key, types.ToOffset(int64(key)*8), 10)...)
	}
	deletedNeedle2 := make([]byte, types.NeedleIdSize)
	types.NeedleIdToBytes(deletedNeedle2, 2)

	// the index of a holder that has folded the delete of needle 2 into it
	folded := slices.Clone(ecx)
	copy(folded[types.NeedleMapEntrySize:], needle_map.ToBytes(2, types.ToOffset(16), types.TombstoneFileSize))

	for _, tc := range []struct {
		name       string
		ecx, ecj   []byte
		journalErr error
		wantErr    string
	}{
		{"every holder read", ecx, deletedNeedle2, nil, ""},
		{"a delete folded into the index of a holder", folded, nil, nil, ""},
		{"a holder cannot be read", ecx, deletedNeedle2, errors.New("disk failed"), "disk failed"},
		{"a torn journal", ecx, append(deletedNeedle2[:len(deletedNeedle2):len(deletedNeedle2)], 0), nil, "not a whole number of needle ids"},
		{"a torn index", ecx[:len(ecx)-1], deletedNeedle2, nil, "not a whole number of entries"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var nodes []*master_pb.DataNodeInfo
			for _, volumeServer := range []*fsckEcTestVolumeServer{
				{ecx: ecx},
				{ecx: tc.ecx, ecj: tc.ecj, journalErr: tc.journalErr},
			} {
				node := startConfigureReplicationTestVolumeServer(t, volumeServer)
				node.DiskInfos[""].EcShardInfos = []*master_pb.VolumeEcShardInformationMessage{{Id: 7}}
				nodes = append(nodes, node)
			}
			_, topology := configureReplicationTestEnv(nodes...)
			master := &fsckIndexMaster{topology: topology}
			master.leader = startFakeDiscoveryMaster(t, master)
			env, cancel := discoveryEnv(master.leader, 3*time.Second)
			defer cancel()
			env.SetNoLock(true)
			env.option.FilerAddress = startStubFiler(t, &stubFilerServer{entries: map[string]*filer_pb.Entry{
				"/file": {Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 1}, Size: 10}}},
			}}).option.FilerAddress
			master.filer = env.option.FilerAddress

			var output bytes.Buffer
			err := (&commandVolumeFsck{}).Do(nil, env, &output)

			got := output.String()
			if tc.wantErr == "" {
				if err != nil || !strings.Contains(got, "entries:2\torphan:1\t") || strings.Count(got, "volume:7\t") != 1 {
					t.Errorf("error %v, output %q, want volume 7 once with one orphan", err, got)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
				t.Errorf("error %v, want %q", err, tc.wantErr)
			}
			if strings.Contains(got, "orphan") {
				t.Errorf("reported orphans without every journal: %q", got)
			}
		})
	}
}

// A server can list shards and a normal volume of the same id, on its disks in
// any order, and shards of an earlier encode. The volume is checked once, as the
// EC volume of the last encode.
func TestVolumeFsckListsAnEcVolumeOnce(t *testing.T) {
	var nodes []*master_pb.DataNodeInfo
	for i, encodedAt := range []int64{0, 1, 2, 2} {
		nodes = append(nodes, &master_pb.DataNodeInfo{Id: fmt.Sprintf("127.0.0.1:%d", i+1), DiskInfos: map[string]*master_pb.DiskInfo{
			"":    {EcShardInfos: []*master_pb.VolumeEcShardInformationMessage{{Id: 7, EncodeTsNs: encodedAt}}},
			"ssd": {VolumeInfos: []*master_pb.VolumeInformationMessage{{Id: 7}, {Id: 8}}},
		}})
	}
	_, topology := configureReplicationTestEnv(nodes...)
	master := startFakeDiscoveryMaster(t, &fsckIndexMaster{topology: topology})
	env, cancel := discoveryEnv(master, 3*time.Second)
	defer cancel()

	verbose := false
	c := &commandVolumeFsck{env: env, verbose: &verbose}
	for range 100 {
		volumes, err := c.collectVolumeIds()
		if err != nil {
			t.Fatal(err)
		}
		var entries []VInfo
		for _, node := range nodes {
			if vinfo, found := volumes[node.Id][7]; found {
				entries = append(entries, vinfo)
			}
			if _, found := volumes[node.Id][8]; !found {
				t.Fatalf("volume 8 of %s is missing", node.Id)
			}
		}
		// the first server does not tell when its shards were encoded
		if len(entries) != 1 || !entries[0].isEcVolume || entries[0].server != "127.0.0.1:3" ||
			!slices.Equal(entries[0].ecHolders, []pb.ServerAddress{"127.0.0.1:1", "127.0.0.1:3", "127.0.0.1:4"}) {
			t.Fatalf("volume 7 is listed as %+v, want one EC entry, under a server of the last encode", entries)
		}
	}
}

// orphansTestServer has a volume of needles that were appended at these times,
// by their ids.
type orphansTestServer struct {
	volume_server_pb.UnimplementedVolumeServerServer
	appendAtNs map[uint64]uint64
	mu         sync.Mutex
	deleted    []string
}

func (s *orphansTestServer) CopyFile(_ *volume_server_pb.CopyFileRequest, stream volume_server_pb.VolumeServer_CopyFileServer) error {
	var idx []byte
	for id := range s.appendAtNs {
		idx = append(idx, needle_map.ToBytes(types.NeedleId(id), types.ToOffset(int64(id)*8), 10)...)
	}
	return stream.Send(&volume_server_pb.CopyFileResponse{FileContent: idx})
}

func (s *orphansTestServer) ReadNeedleMeta(_ context.Context, req *volume_server_pb.ReadNeedleMetaRequest) (*volume_server_pb.ReadNeedleMetaResponse, error) {
	return &volume_server_pb.ReadNeedleMetaResponse{AppendAtNs: s.appendAtNs[req.NeedleId]}, nil
}

func (s *orphansTestServer) BatchDelete(_ context.Context, req *volume_server_pb.BatchDeleteRequest) (*volume_server_pb.BatchDeleteResponse, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deleted = append(s.deleted, req.FileIds...)
	return &volume_server_pb.BatchDeleteResponse{}, nil
}

type locatingGroupMaster struct {
	locatingMaster
	groups filerGroupMaster
}

func (m *locatingGroupMaster) ListClusterNodes(ctx context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	return m.groups.ListClusterNodes(ctx, req)
}

func (m *locatingGroupMaster) CollectionList(context.Context, *master_pb.CollectionListRequest) (*master_pb.CollectionListResponse, error) {
	return &master_pb.CollectionListResponse{Collections: []*master_pb.Collection{{Name: "east_photos"}, {Name: "east__meta"}}}, nil
}

// orphansTestEnv has a filer of the group, and a volume server that has volume 7.
func orphansTestEnv(t *testing.T, filerGroup string, server filer_pb.SeaweedFilerServer, node *master_pb.DataNodeInfo) *CommandEnv {
	t.Helper()
	_, topology := configureReplicationTestEnv(node)
	filerAddress := startFiler(t, server)
	master := &locatingGroupMaster{
		locatingMaster: locatingMaster{fsckIndexMaster{topology: topology}, []*master_pb.DataNodeInfo{node}},
		groups:         filerGroupMaster{filers: map[string]string{filerGroup: string(filerAddress)}},
	}
	master.leader = startFakeDiscoveryMaster(t, master)
	env, cancel := discoveryEnv(master.leader, 3*time.Second)
	t.Cleanup(cancel)
	env.SetNoLock(true)
	env.option.FilerAddress = filerAddress
	*env.option.FilerGroup = filerGroup
	require.Eventually(t, func() bool {
		locations, _ := env.MasterClient.GetLocationsClone(7)
		return len(locations) == 1
	}, 3*time.Second, 10*time.Millisecond)
	return env
}

// The old collections of a renamed group are purged of what it wrote under the
// old name. Those of a stopped group are left alone, also when it took the name
// of a renamed one.
func TestVolumeFsckPurgesTheOldCollectionsOfARenamedGroup(t *testing.T) {
	now := time.Now()
	ago := func(d time.Duration) uint64 { return uint64(now.Add(-d).UnixNano()) }
	east := func(since, until uint64) filer.FormerFilerGroup {
		return filer.FormerFilerGroup{FilerGroup: "east", SinceNs: int64(since), UntilNs: int64(until)}
	}
	for name, tc := range map[string]struct {
		former []filer.FormerFilerGroup
		want   []string
	}{
		"renamed":        {[]filer.FormerFilerGroup{east(0, ago(2*time.Hour))}, []string{"7,0200000000"}},
		"renamed, later": {[]filer.FormerFilerGroup{east(ago(2*time.Hour), ago(0))}, []string{"7,0300000000"}},
		"another name":   {[]filer.FormerFilerGroup{{FilerGroup: "north", UntilNs: int64(ago(0))}}, nil},
		"stopped":        {nil, nil},
	} {
		for _, args := range [][]string{nil, {"-collection=east_photos"}} {
			t.Run(name, func(t *testing.T) {
				names, err := json.Marshal(filer.FilerGroupNames{Former: tc.former})
				require.NoError(t, err)
				west := &kvFilerServer{kv: map[string]string{filer.FilerStoreGroupNames: string(names)}, stubFilerServer: stubFilerServer{filerGroup: "west", entries: map[string]*filer_pb.Entry{
					"/file": {Attributes: &filer_pb.FuseAttributes{}, Chunks: []*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 7, FileKey: 1}, Size: 10}}},
				}}}
				volumes := &orphansTestServer{appendAtNs: map[uint64]uint64{1: ago(3 * time.Hour), 2: ago(3 * time.Hour), 3: ago(time.Hour), 4: 0}}
				node := startConfigureReplicationTestVolumeServer(t, volumes, 7, 8)
				node.DiskInfos[""].VolumeInfos[0].Collection = "east_photos"
				node.DiskInfos[""].VolumeInfos[1].Collection = "east__meta"
				env := orphansTestEnv(t, "west", west, node)

				var output bytes.Buffer
				require.NoError(t, (&commandVolumeFsck{}).Do(append([]string{"-reallyDeleteFromVolume", "-cutoffTimeAgo=0"}, args...), env, &output))
				require.Equal(t, tc.want, volumes.deleted, output.String())
			})
		}
	}
}
