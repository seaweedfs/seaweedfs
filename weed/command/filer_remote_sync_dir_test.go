package command

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/http/httptest"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// TestVersionedFilePathRewrittenForRemote verifies that the fix for
// https://github.com/seaweedfs/seaweedfs/discussions/8481#discussioncomment-16209342
// works correctly: internal .versions/v_{id} paths are rewritten to the
// original S3 object key before syncing to the remote.
func TestVersionedFilePathRewrittenForRemote(t *testing.T) {
	bucketsDir := "/buckets"
	bucketName := "devicetransaction"
	bucket := util.FullPath(bucketsDir).Child(bucketName)

	objectPath := "9e149757-2363-11f1-bfa6-11c8ff31b539/transactionlog-2026-03-19-16-30-00.xml"
	versionId := "6761c63812bd9b64704acf08a3ba5800"
	versionFileName := "v_" + versionId

	// The filer event for the version file creation
	versionedParentPath := string(bucket) + "/" + objectPath + s3_constants.VersionsFolder

	// The CREATE event that remote_gateway receives
	event := &filer_pb.SubscribeMetadataResponse{
		Directory: versionedParentPath,
		EventNotification: &filer_pb.EventNotification{
			NewParentPath: versionedParentPath,
			NewEntry: &filer_pb.Entry{
				Name:     versionFileName,
				Content:  []byte("test content"),
				Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)},
			},
		},
	}

	// Verify preconditions
	if !filer_pb.IsCreate(event) {
		t.Fatal("expected create event")
	}
	if isMultipartUploadFile(event.EventNotification.NewParentPath, event.EventNotification.NewEntry.Name) {
		t.Fatal("should not be detected as multipart upload")
	}
	if !filer.HasData(event.EventNotification.NewEntry) {
		t.Fatal("version file should have data")
	}
	if !shouldSendToRemote(event.EventNotification.NewEntry) {
		t.Fatal("version file should be eligible for remote sync")
	}

	// Apply the versioned path rewriting (as remote_gateway now does)
	parentPath, entryName := event.EventNotification.NewParentPath, event.EventNotification.NewEntry.Name
	if newParent, newName, ok := rewriteVersionedSourcePath(parentPath, event.EventNotification.NewEntry); ok {
		parentPath, entryName = newParent, newName
	}

	// Compute the remote destination with the rewritten path
	remoteStorageMountLocation := &remote_pb.RemoteStorageLocation{
		Name:   "central",
		Bucket: bucketName,
		Path:   "/",
	}
	sourcePath := util.NewFullPath(parentPath, entryName)
	dest := toRemoteStorageLocation(bucket, sourcePath, remoteStorageMountLocation)

	// Verify the destination does NOT contain internal .versions structure
	if strings.Contains(dest.Path, s3_constants.VersionsFolder) {
		t.Errorf("remote destination path still contains .versions: %s", dest.Path)
	}

	expectedPath := "/" + objectPath
	if dest.Path != expectedPath {
		t.Errorf("remote destination path = %q, want %q", dest.Path, expectedPath)
	}
}

// TestVersionsDirectoryFilteredByHasData verifies that the .versions
// directory creation event is correctly filtered out (no data), so only
// the version file event needs path rewriting.
func TestVersionsDirectoryFilteredByHasData(t *testing.T) {
	bucket := "/buckets/devicetransaction"
	objectPath := "9e149757-2363-11f1-bfa6-11c8ff31b539/transactionlog-2026-03-19-16-30-00.xml"

	dirEvent := &filer_pb.SubscribeMetadataResponse{
		Directory: bucket + "/9e149757-2363-11f1-bfa6-11c8ff31b539",
		EventNotification: &filer_pb.EventNotification{
			NewParentPath: bucket + "/9e149757-2363-11f1-bfa6-11c8ff31b539",
			NewEntry: &filer_pb.Entry{
				Name:        objectPath[strings.LastIndex(objectPath, "/")+1:] + s3_constants.VersionsFolder,
				IsDirectory: true,
			},
		},
	}

	if filer.HasData(dirEvent.EventNotification.NewEntry) {
		t.Error(".versions directory should not have data")
	}
}

// versionEntry is a file that the S3 gateway stored as a version: it is stamped
// with the id in its name.
func versionEntry(name string, extended map[string][]byte) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileSize: 8192}, Extended: map[string][]byte{
		s3_constants.ExtVersionIdKey: []byte(strings.TrimPrefix(name, "v_")),
	}}
	maps.Copy(entry.Extended, extended)
	return entry
}

func TestIsVersionedPath(t *testing.T) {
	tests := []struct {
		label    string
		dir      string
		name     string
		isDir    bool
		expected bool
	}{
		// Version file inside .versions directory (file, v_ prefix)
		{
			label:    "version file in .versions dir",
			dir:      "/buckets/mybucket/path/to/file.xml" + s3_constants.VersionsFolder,
			name:     "v_6761c63812bd9b64704acf08a3ba5800",
			isDir:    false,
			expected: true,
		},
		// Regular file (not versioned)
		{
			label:    "regular file",
			dir:      "/buckets/mybucket/path/to",
			name:     "file.xml",
			isDir:    false,
			expected: false,
		},
		// .versions directory entry itself
		{
			label:    ".versions directory entry",
			dir:      "/buckets/mybucket/path/to",
			name:     "file.xml" + s3_constants.VersionsFolder,
			isDir:    true,
			expected: true,
		},
		// Non-version file inside .versions dir (no v_ prefix) — not internal
		{
			label:    "non-version file in .versions dir",
			dir:      "/buckets/mybucket/file.xml" + s3_constants.VersionsFolder,
			name:     "some_other_file",
			isDir:    false,
			expected: false,
		},
		// User-created directory whose name ends with .versions — not
		// treated as versioned when isDir=false (file inside it)
		{
			label:    "file in user dir ending with .versions but no v_ prefix",
			dir:      "/buckets/mybucket/my" + s3_constants.VersionsFolder,
			name:     "data.txt",
			isDir:    false,
			expected: false,
		},
		// Regular directory (not .versions)
		{
			label:    "regular directory",
			dir:      "/buckets/mybucket/path/to",
			name:     "subdir",
			isDir:    true,
			expected: false,
		},
		// Entry whose name ends with .versions but is a file, not a dir
		{
			label:    "file named like .versions dir",
			dir:      "/buckets/mybucket/path/to",
			name:     "file.xml" + s3_constants.VersionsFolder,
			isDir:    false,
			expected: false,
		},
		// Non-bucket mount: .versions dir should not match
		{
			label:    ".versions dir outside /buckets/",
			dir:      "/mnt/remote/path/to",
			name:     "file.xml" + s3_constants.VersionsFolder,
			isDir:    true,
			expected: false,
		},
		// Non-bucket mount: v_ file should not match
		{
			label:    "v_ file outside /buckets/",
			dir:      "/data/archive/file.xml" + s3_constants.VersionsFolder,
			name:     "v_abc123",
			isDir:    false,
			expected: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.label, func(t *testing.T) {
			entry := versionEntry(tt.name, nil)
			entry.IsDirectory = tt.isDir
			got := isVersionedPath(tt.dir, entry)
			if got != tt.expected {
				t.Errorf("isVersionedPath(%q, %q, %v) = %v, want %v",
					tt.dir, tt.name, tt.isDir, got, tt.expected)
			}
		})
	}
}

// TestDeleteMarkerDetectedBeforeHasDataFilter verifies that a delete marker
// (zero-content version entry with ExtDeleteMarkerKey="true") is detected
// and can be propagated as a deletion, rather than being silently dropped
// by the HasData() check.
func TestDeleteMarkerDetectedBeforeHasDataFilter(t *testing.T) {
	bucketsDir := "/buckets"
	bucketName := "devicetransaction"
	bucket := util.FullPath(bucketsDir).Child(bucketName)

	objectPath := "docs/report.pdf"
	versionId := "aabb112233445566"
	versionFileName := "v_" + versionId
	versionedParentPath := string(bucket) + "/" + objectPath + s3_constants.VersionsFolder

	// A delete marker CREATE event: has ExtDeleteMarkerKey but no content
	deleteMarkerEntry := &filer_pb.Entry{
		Name: versionFileName,
		Extended: map[string][]byte{
			s3_constants.ExtDeleteMarkerKey: []byte("true"),
			s3_constants.ExtVersionIdKey:    []byte(versionId),
		},
		// Content and Chunks are nil → HasData() returns false
	}

	// Preconditions
	if filer.HasData(deleteMarkerEntry) {
		t.Fatal("delete marker should have no data")
	}
	if !isDeleteMarker(deleteMarkerEntry) {
		t.Fatal("should be detected as a delete marker")
	}

	// The versioned path should be rewritable to the original key
	newParent, newName, ok := rewriteVersionedSourcePath(versionedParentPath, deleteMarkerEntry)
	if !ok {
		t.Fatal("delete marker path should be rewritable")
	}

	// Verify the rewritten path points to the original object
	remoteStorageMountLocation := &remote_pb.RemoteStorageLocation{
		Name:   "central",
		Bucket: bucketName,
		Path:   "/",
	}
	dest := toRemoteStorageLocation(bucket, util.NewFullPath(newParent, newName), remoteStorageMountLocation)

	expectedPath := "/" + objectPath
	if dest.Path != expectedPath {
		t.Errorf("delete marker destination = %q, want %q", dest.Path, expectedPath)
	}
	if strings.Contains(dest.Path, s3_constants.VersionsFolder) {
		t.Errorf("delete marker destination should not contain .versions: %s", dest.Path)
	}
}

func TestRewriteVersionedSourcePath(t *testing.T) {
	tests := []struct {
		name        string
		dir         string
		entryName   string
		wantDir     string
		wantName    string
		wantChanged bool
	}{
		{
			name:        "version file in .versions dir",
			dir:         "/buckets/bucket/path/to/file.xml" + s3_constants.VersionsFolder,
			entryName:   "v_6761c63812bd9b64704acf08a3ba5800",
			wantDir:     "/buckets/bucket/path/to",
			wantName:    "file.xml",
			wantChanged: true,
		},
		{
			name:        "regular file",
			dir:         "/buckets/bucket/path/to",
			entryName:   "file.xml",
			wantDir:     "/buckets/bucket/path/to",
			wantName:    "file.xml",
			wantChanged: false,
		},
		{
			name:        "version file at bucket root",
			dir:         "/buckets/bucket/report.pdf" + s3_constants.VersionsFolder,
			entryName:   "v_abc123",
			wantDir:     "/buckets/bucket",
			wantName:    "report.pdf",
			wantChanged: true,
		},
		{
			name:        "non-bucket path not rewritten",
			dir:         "/file.xml" + s3_constants.VersionsFolder,
			entryName:   "v_abc123",
			wantDir:     "/file.xml" + s3_constants.VersionsFolder,
			wantName:    "v_abc123",
			wantChanged: false,
		},
		{
			name:        "non-bucket mount not rewritten",
			dir:         "/mnt/remote/file.xml" + s3_constants.VersionsFolder,
			entryName:   "v_abc123",
			wantDir:     "/mnt/remote/file.xml" + s3_constants.VersionsFolder,
			wantName:    "v_abc123",
			wantChanged: false,
		},
		{
			name:        "non-version file in .versions dir",
			dir:         "/buckets/bucket/file.xml" + s3_constants.VersionsFolder,
			entryName:   "some_other_file",
			wantDir:     "/buckets/bucket/file.xml" + s3_constants.VersionsFolder,
			wantName:    "some_other_file",
			wantChanged: false,
		},
		{
			name:        "dir not ending in .versions",
			dir:         "/buckets/bucket/path/to",
			entryName:   "v_abc123",
			wantDir:     "/buckets/bucket/path/to",
			wantName:    "v_abc123",
			wantChanged: false,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			gotDir, gotName, gotChanged := rewriteVersionedSourcePath(tt.dir, versionEntry(tt.entryName, nil))
			if gotDir != tt.wantDir || gotName != tt.wantName || gotChanged != tt.wantChanged {
				t.Errorf("rewriteVersionedSourcePath(%q, %q) = (%q, %q, %v), want (%q, %q, %v)",
					tt.dir, tt.entryName, gotDir, gotName, gotChanged, tt.wantDir, tt.wantName, tt.wantChanged)
			}
		})
	}
}

func chunkedEntry(name string, remote *filer_pb.RemoteEntry, etags ...string) *filer_pb.Entry {
	entry := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}, RemoteEntry: remote}
	for i, etag := range etags {
		entry.Chunks = append(entry.Chunks, &filer_pb.FileChunk{FileId: fmt.Sprintf("3,%02x", i), Offset: int64(i) * 1024, Size: 1024, ETag: etag})
	}
	return entry
}

func TestIsMetadataOnlyUpdate(t *testing.T) {
	const dir = "/buckets/media"
	replicated := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 2048, RemoteMtime: 1786096669}

	tests := []struct {
		name     string
		dir      string
		oldEntry *filer_pb.Entry
		newEntry *filer_pb.Entry
		want     bool
	}{
		{
			name:     "same chunks",
			dir:      dir,
			oldEntry: chunkedEntry("output.pdf", replicated, "e1", "e2"),
			newEntry: chunkedEntry("output.pdf", replicated, "e1", "e2"),
			want:     true,
		},
		{
			name:     "same chunks, no RemoteEntry",
			dir:      dir,
			oldEntry: chunkedEntry("output.pdf", nil, "e1", "e2"),
			newEntry: chunkedEntry("output.pdf", nil, "e1", "e2"),
			want:     true,
		},
		{
			name:     "rewritten chunks",
			dir:      dir,
			oldEntry: chunkedEntry("output.pdf", replicated, "e1", "e2"),
			newEntry: chunkedEntry("output.pdf", replicated, "e1", "e3"),
			want:     false,
		},
		{
			name:     "first write into an empty entry",
			dir:      dir,
			oldEntry: chunkedEntry("output.pdf", nil),
			newEntry: chunkedEntry("output.pdf", nil, "e1"),
			want:     false,
		},
		{
			name:     "rename",
			dir:      dir,
			oldEntry: chunkedEntry("output.pdf", replicated, "e1"),
			newEntry: chunkedEntry("renamed.pdf", replicated, "e1"),
			want:     false,
		},
		{
			name:     "move to another directory",
			dir:      "/buckets/media/inbox",
			oldEntry: chunkedEntry("output.pdf", replicated, "e1"),
			newEntry: chunkedEntry("output.pdf", replicated, "e1"),
			want:     false,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			message := &filer_pb.EventNotification{NewParentPath: dir, OldEntry: tt.oldEntry, NewEntry: tt.newEntry}
			if got := isMetadataOnlyUpdate(tt.dir, message); got != tt.want {
				t.Errorf("isMetadataOnlyUpdate = %v, want %v", got, tt.want)
			}
		})
	}
}

// stubFilerClient serves one entry; nil means not found. A non-nil err fails
// every lookup instead. entries, when set, answers lookups by "dir/name"
// before entry is consulted.
type stubFilerClient struct {
	filer_pb.SeaweedFilerClient
	entry     *filer_pb.Entry
	entries   map[string]*filer_pb.Entry
	locations *filer_pb.Locations
	err       error
	updateErr error
	lookups   int
	updates   int
	updated   *filer_pb.UpdateEntryRequest
	deleted   []*filer_pb.DeleteEntryRequest
}

func (c *stubFilerClient) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.lookups++
	if c.err != nil {
		return nil, c.err
	}
	if c.entries != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: c.entries[req.Directory+"/"+req.Name]}, nil
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: c.entry}, nil
}

func (c *stubFilerClient) LookupVolume(_ context.Context, req *filer_pb.LookupVolumeRequest, _ ...grpc.CallOption) (*filer_pb.LookupVolumeResponse, error) {
	locationsMap := make(map[string]*filer_pb.Locations, len(req.VolumeIds))
	for _, vid := range req.VolumeIds {
		locationsMap[vid] = c.locations
	}
	return &filer_pb.LookupVolumeResponse{LocationsMap: locationsMap}, nil
}

func (c *stubFilerClient) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest, _ ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	c.updates++
	c.updated = req
	if c.updateErr != nil {
		return &filer_pb.UpdateEntryResponse{}, c.updateErr
	}
	if key := req.Directory + "/" + req.Entry.GetName(); c.entries[key] != nil {
		c.entries[key] = req.Entry
	} else if c.entry != nil && c.entry.Name == req.Entry.GetName() {
		c.entry = req.Entry
	}
	return &filer_pb.UpdateEntryResponse{}, nil
}

func (c *stubFilerClient) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest, _ ...grpc.CallOption) (*filer_pb.DeleteEntryResponse, error) {
	c.deleted = append(c.deleted, req)
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (c *stubFilerClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if c.err != nil {
		return nil, c.err
	}
	return (&lookupEntrySeaweedClient{entries: c.entries}).ListEntries(ctx, in, opts...)
}

func (c *stubFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func (c *stubFilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }

func (c *stubFilerClient) GetDataCenter() string { return "" }

// TestLiveRemoteEntry tells apart the two update events that carry no
// RemoteEntry: a file never replicated (#11139), which must be uploaded, and a
// chmod logged before the sync finished uploading the preceding write, which
// must not be uploaded again.
func TestLiveRemoteEntry(t *testing.T) {
	const dir = "/buckets/media"
	stamped := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 2048, RemoteMtime: 1786096669}

	t.Run("event carries the RemoteEntry, no lookup", func(t *testing.T) {
		filerClient := &stubFilerClient{}
		got, err := liveRemoteEntry(filerClient, dir, chunkedEntry("output.pdf", stamped, "e1"))
		if err != nil {
			t.Fatal(err)
		}
		if got != stamped {
			t.Errorf("got %+v, want the event's own RemoteEntry", got)
		}
		if filerClient.lookups != 0 {
			t.Errorf("looked up the filer %d times with the answer already in hand", filerClient.lookups)
		}
	})

	t.Run("never replicated", func(t *testing.T) {
		event := chunkedEntry("output.pdf", nil, "e1")
		if !shouldSendToRemote(event) {
			t.Fatal("an entry with no RemoteEntry should be eligible for sending")
		}
		filerClient := &stubFilerClient{entry: chunkedEntry("output.pdf", nil, "e1")}
		got, err := liveRemoteEntry(filerClient, dir, event)
		if err != nil {
			t.Fatal(err)
		}
		if got != nil {
			t.Errorf("got %+v, want nil so the update takes the write path", got)
		}
	})

	t.Run("stamped after the event was logged", func(t *testing.T) {
		filerClient := &stubFilerClient{entry: chunkedEntry("output.pdf", stamped, "e1")}
		got, err := liveRemoteEntry(filerClient, dir, chunkedEntry("output.pdf", nil, "e1"))
		if err != nil {
			t.Fatal(err)
		}
		if got != stamped {
			t.Errorf("got %+v, want the filer's current RemoteEntry so the update stays on the metadata path", got)
		}
		if filerClient.lookups != 1 {
			t.Errorf("looked up the filer %d times, want 1", filerClient.lookups)
		}
	})

	t.Run("deleted since", func(t *testing.T) {
		_, err := liveRemoteEntry(&stubFilerClient{}, dir, chunkedEntry("output.pdf", nil, "e1"))
		if !errors.Is(err, filer_pb.ErrNotFound) {
			t.Errorf("err = %v, want filer_pb.ErrNotFound so the update is skipped rather than uploaded from a deleted entry", err)
		}
	})
}

func chunk(fileId, etag string) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{FileId: fileId, Size: 1024, ETag: etag}
}

func chunkAt(fileId, etag string, offset int64) *filer_pb.FileChunk {
	return &filer_pb.FileChunk{FileId: fileId, Offset: offset, Size: 1024, ETag: etag}
}

func entryWith(name string, remote *filer_pb.RemoteEntry, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
	return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}, RemoteEntry: remote, Chunks: chunks}
}

// changingFilerClient answers its i-th lookup with seq[i], and the last one
// after that: the filer's entry changing while an event is processed.
type changingFilerClient struct {
	stubFilerClient
	seq []*filer_pb.Entry
}

func (c *changingFilerClient) LookupDirectoryEntry(_ context.Context, _ *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	i := min(c.lookups, len(c.seq)-1)
	c.lookups++
	return &filer_pb.LookupDirectoryEntryResponse{Entry: c.seq[i]}, nil
}

func (c *changingFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

// replacingRemote puts another object at path once a write completes: a
// replacement landing on a key while something else is being copied.
type replacingRemote struct {
	*recordingRemote
	path string
	with []byte
}

func (r replacingRemote) WriteFile(loc *remote_pb.RemoteStorageLocation, entry *filer_pb.Entry, reader io.Reader) (*filer_pb.RemoteEntry, error) {
	e, err := r.recordingRemote.WriteFile(loc, entry, reader)
	if err == nil {
		r.objects[r.path] = r.with
	}
	return e, err
}

// blockingFilerClient answers a lookup only when its context ends.
type blockingFilerClient struct {
	stubFilerClient
}

func (c *blockingFilerClient) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.lookups++
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *blockingFilerClient) UpdateEntry(ctx context.Context, _ *filer_pb.UpdateEntryRequest, _ ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	c.updates++
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *blockingFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func TestFilerLookupsOnTheSyncPathCarryADeadline(t *testing.T) {
	remoteSyncLookupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { remoteSyncLookupTimeout = 30 * time.Second })
	const dir = "/buckets/ingest"
	event := entryWith("lease.json", nil, chunk("3,01", "e1"))

	started := time.Now()
	current, err := currentEntry(&blockingFilerClient{}, dir, event.Name)
	if current != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("currentEntry = %v, %v; want nil, deadline exceeded", current, err)
	}
	if superseded, lookupErr := isSuperseded(&blockingFilerClient{}, dir, event); superseded || !errors.Is(lookupErr, context.DeadlineExceeded) {
		t.Errorf("isSuperseded = %v, %v on a lookup that timed out; want false, deadline exceeded (no upload starts on an unanswered lookup)", superseded, lookupErr)
	}
	if _, writeErr := retriedWriteFile(nil, &blockingFilerClient{}, dir, event, &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "b", Path: "/lease.json"}); !errors.Is(writeErr, context.DeadlineExceeded) {
		t.Errorf("retriedWriteFile = %v on an unanswered supersession lookup; want the lookup error, not an upload", writeErr)
	}
	stamp := &blockingFilerClient{}
	if stampErr := updateLocalEntry(stamp, dir, event, &filer_pb.RemoteEntry{StorageName: "b2"}, nil, nil); stamp.updates != 1 || !errors.Is(stampErr, context.DeadlineExceeded) {
		t.Errorf("updateLocalEntry = %v after %d updates on an unanswered stamp; want deadline exceeded after 1", stampErr, stamp.updates)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("four timed-out filer calls took %v; the deadline did not bound them", elapsed)
	}
}

// answerThenBlockFilerClient answers the first lookup and blocks every later
// one until its context ends.
type answerThenBlockFilerClient struct {
	stubFilerClient
	entry *filer_pb.Entry
}

func (c *answerThenBlockFilerClient) LookupDirectoryEntry(ctx context.Context, _ *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.lookups++
	if c.lookups == 1 {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: c.entry}, nil
	}
	<-ctx.Done()
	return nil, ctx.Err()
}

func (c *answerThenBlockFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func TestRetriedWriteFileStopsWhenTheLookupAfterAFailureIsUnanswered(t *testing.T) {
	remoteSyncLookupTimeout = 50 * time.Millisecond
	t.Cleanup(func() { remoteSyncLookupTimeout = 30 * time.Second })
	const dir = "/buckets/ingest"
	event := entryWith("lease.json", nil, chunk("3,01", "e1"))
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/" + event.Name}
	transient := errors.New("RequestError: send request failed\ncaused by: Put \"https://s3.example.com/tier/x\": 503 Service Unavailable")
	remote := &failingRemote{err: transient}
	filerClient := &answerThenBlockFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"))}

	started := time.Now()
	_, err := retriedWriteFile(remote, filerClient, dir, event, dest)
	if !errors.Is(err, errLookupUnanswered) || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err = %v, want the unanswered-lookup error wrapping the deadline", err)
	}
	if remote.writes != 1 {
		t.Errorf("wrote %d times, want 1: no further attempt until the filer answers", remote.writes)
	}
	if filerClient.lookups != 2 {
		t.Errorf("looked up the filer %d times, want one before the attempt and one after it failed", filerClient.lookups)
	}
	if elapsed := time.Since(started); elapsed > 5*time.Second {
		t.Fatalf("took %v; the retry loop did not stop on the unanswered lookup", elapsed)
	}
}

func TestResolveLastSyncOffsetKeepsTheSavedOffsetWhenTheLookupFails(t *testing.T) {
	saved := time.Date(2026, 11, 4, 17, 57, 10, 123_000_000, time.UTC)
	lookupFails := func() (*filer_pb.Entry, error) { return nil, context.DeadlineExceeded }
	savedOffset := func() (int64, error) { return saved.UnixNano(), nil }

	got, err := resolveLastSyncOffset("/buckets/x", 0, lookupFails, savedOffset)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(saved) {
		t.Fatalf("resolved %v, want the saved offset %v: a failed mount lookup must not start the replay at now", got, saved)
	}

	// a mount that answers resumes from the saved offset when it postdates the directory
	entry := &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{Crtime: saved.Add(-time.Hour).Unix()}}
	got, err = resolveLastSyncOffset("/buckets/x", 0, func() (*filer_pb.Entry, error) { return entry, nil }, savedOffset)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(saved) {
		t.Fatalf("resolved %v, want %v", got, saved)
	}

	// remote.unmount recreates the directory, then saves the offset in the same
	// second: starting at the creation second would replay the unmount's purge
	unmounted := &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{Crtime: saved.Unix()}}
	got, err = resolveLastSyncOffset("/buckets/x", 0, func() (*filer_pb.Entry, error) { return unmounted, nil }, savedOffset)
	if err != nil {
		t.Fatal(err)
	}
	if !got.Equal(saved) {
		t.Fatalf("resolved %v, want the saved offset %v", got, saved)
	}
}

func TestResolveLastSyncOffsetReturnsTheErrorToTheRetryLoop(t *testing.T) {
	lookupFails := func() (*filer_pb.Entry, error) { return nil, context.DeadlineExceeded }
	noOffset := func() (int64, error) { return 0, nil }
	readFails := func() (int64, error) { return 0, errors.New("filer unavailable") }

	// no saved offset to fall back on: the error goes back to the caller
	if _, err := resolveLastSyncOffset("/buckets/x", 0, lookupFails, noOffset); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("got %v, want the lookup error: without a saved offset the caller's retry loop decides, not an exit", err)
	}

	// no directory and no saved offset yet: a first run starts no later than
	// the lookup, so a bucket created while the offset is read is replayed
	started := time.Now()
	var lookedUp time.Time
	notFound := func() (*filer_pb.Entry, error) {
		lookedUp = time.Now()
		return nil, fmt.Errorf("lookup /buckets: %w", filer_pb.ErrNotFound)
	}
	slowNoOffset := func() (int64, error) { time.Sleep(10 * time.Millisecond); return 0, nil }
	if got, err := resolveLastSyncOffset("/buckets", 0, notFound, slowNoOffset); err != nil || got.Before(started) || got.After(lookedUp) {
		t.Fatalf("got %v, %v; want a start between %v and the lookup at %v", got, err, started, lookedUp)
	}

	// the mount answers but the saved offset is unreadable: never its creation time
	mount := &filer_pb.Entry{Name: "x", Attributes: &filer_pb.FuseAttributes{Crtime: 1}}
	if _, err := resolveLastSyncOffset("/buckets/x", 0, func() (*filer_pb.Entry, error) { return mount, nil }, readFails); err == nil || !strings.Contains(err.Error(), "filer unavailable") {
		t.Fatalf("got %v, want the offset read error: the creation time would replay everything already synced", err)
	}

	// -timeAgo set, the saved offset unreadable: never now minus timeAgo
	if _, err := resolveLastSyncOffset("/buckets/x", time.Hour, func() (*filer_pb.Entry, error) { return nil, nil }, readFails); err == nil || !strings.Contains(err.Error(), "filer unavailable") {
		t.Fatalf("got %v, want the offset read error", err)
	}
}

// TestSaveResumeOffsetKeepsTheStartForTheRetry: a subscription that ends
// before its first checkpoint still records where it started, so the retry's
// -timeAgo, recomputed from a later now, cannot start after it.
func TestSaveResumeOffsetKeepsTheStartForTheRetry(t *testing.T) {
	filerAddress, dialOption := startKvFiler(t)
	const dir = "/buckets/x"
	start := time.Now().Add(-time.Hour)
	processor := NewMetadataProcessor(func(*filer_pb.SubscribeMetadataResponse) error { return nil }, 1, start.UnixNano())
	saveResumeOffset(dialOption, filerAddress, dir, processor)

	got, err := resolveLastSyncOffset(dir, time.Hour, func() (*filer_pb.Entry, error) { return nil, nil }, func() (int64, error) {
		return remote_storage.GetSyncOffset(dialOption, filerAddress, dir)
	})
	if err != nil {
		t.Fatal(err)
	}
	if got.After(start) {
		t.Fatalf("the retry starts at %v, after the first subscription's start %v", got, start)
	}

	// the write fails and the retry reads no saved offset: the position
	// returned for this process still holds the start
	failingAddress, failingDialOption := startFiler(t, &failingKvFilerServer{})
	resumeTsNs := saveResumeOffset(failingDialOption, failingAddress, dir, processor)
	emptyAddress, emptyDialOption := startKvFiler(t)
	got, err = collectLastSyncOffset(&stubFilerClient{}, emptyDialOption, emptyAddress, dir, time.Hour, resumeTsNs)
	if err != nil {
		t.Fatal(err)
	}
	if got.After(start) {
		t.Fatalf("after a failed write the retry starts at %v, after the first subscription's start %v", got, start)
	}
}

func TestRemoteUploadReaderSharesOneChunkCache(t *testing.T) {
	entry := entryWith("blob.bin", nil, chunk("3,01", "e1"))
	for i := 0; i < 3; i++ {
		if _, closeFn, err := remoteUploadReader(&stubFilerClient{}, entry); err != nil {
			t.Fatal(err)
		} else if closeFn != nil {
			_ = closeFn()
		}
	}
	runtime.GC()
	before := runtime.NumGoroutine()
	for i := 0; i < 200; i++ {
		_, closeFn, err := remoteUploadReader(&stubFilerClient{}, entry)
		if err != nil {
			t.Fatal(err)
		}
		if closeFn != nil {
			_ = closeFn()
		}
	}
	runtime.GC()
	time.Sleep(100 * time.Millisecond)
	if after := runtime.NumGoroutine(); after-before > 20 {
		t.Fatalf("200 upload readers left %d goroutines behind (%d -> %d); one chunk cache per reader leaks its worker", after-before, before, after)
	}
}

// TestIsSuperseded decides what a failed upload means for its event (#11148).
// A replay from an earlier offset re-emits creates for entries the filer has
// since deleted or rewritten; their chunks are gone, so the upload can never
// succeed, and failing the event pins the offset before it forever. Those are
// skipped. A failure to upload an entry the filer still holds as described is
// a real failure and must keep failing the event so the subscription retries.
//
// Every write stores its chunks under new file ids, so the entry is compared
// by chunk identity, the way the filer itself decides which chunks an update
// leaves for deletion. Content fingerprints would miss a delete-and-recreate
// of identical bytes and fail the event forever on its dead chunks.
//
// Chunks the filer has added since count too. The event was then a snapshot
// of a write in progress: a mount flushes metadata while chunk uploads are
// still running, so the snapshot can have holes, and the stream reader stops
// at the first one on every retry.
func resized(entry *filer_pb.Entry, size uint64) *filer_pb.Entry {
	entry.Attributes.FileSize = size
	return entry
}

// A file that is too large for the remote is left out, and not tried again.
func TestFileTooLargeForTheRemoteIsLeftOut(t *testing.T) {
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/sparse"}
	refused := fmt.Errorf("upload to b2/tier/sparse: RequestError: %w", remote_storage.ErrFileTooLarge)
	for _, tc := range []struct {
		size   uint64
		writes int
	}{{1 << 50, 1}, {math.MaxUint64, 0}} {
		entry := resized(entryWith("sparse", nil, chunk("3,01", "e1")), tc.size)
		remote := &failingRemote{err: refused}
		_, err := retriedWriteFile(remote, &stubFilerClient{entry: entry}, "/buckets/b", entry, dest)
		if !errors.Is(err, errNotUploadable) || remote.writes != tc.writes {
			t.Errorf("size %d: %v after %d writes, want it left out after %d", tc.size, err, remote.writes, tc.writes)
		}
	}
}

func TestIsSuperseded(t *testing.T) {
	const dir = "/buckets/ingest"
	event := entryWith("tmpjt9req69__Alan_Doe_Resume-1.pdf", nil, chunk("3,01", "e1"), chunk("3,02", "e2"))
	stamped := &filer_pb.RemoteEntry{StorageName: "b2", RemoteMtime: 1786096669}

	tests := []struct {
		name  string
		filer *stubFilerClient
		want  bool
	}{
		{name: "deleted since", filer: &stubFilerClient{}, want: true},
		{name: "rewritten since", filer: &stubFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"), chunk("4,07", "e3"))}, want: true},
		{name: "recreated with identical content", filer: &stubFilerClient{entry: entryWith(event.Name, nil, chunk("5,11", "e1"), chunk("5,12", "e2"))}, want: true},
		{name: "recreated with other content", filer: &stubFilerClient{entry: entryWith(event.Name, nil, chunk("6,01", "e9"))}, want: true},
		{name: "truncated since", filer: &stubFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"))}, want: true},
		{name: "still as described", filer: &stubFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"), chunk("3,02", "e2"))}, want: false},
		{name: "still as described, since replicated", filer: &stubFilerClient{entry: entryWith(event.Name, stamped, chunk("3,01", "e1"), chunk("3,02", "e2"))}, want: false},
		{name: "grown since", filer: &stubFilerClient{entry: resized(entryWith(event.Name, nil, chunk("3,01", "e1"), chunk("3,02", "e2")), 1<<40)}, want: true},
		{name: "appended since", filer: &stubFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"), chunk("3,02", "e2"), chunk("3,03", "e3"))}, want: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := isSuperseded(tt.filer, dir, event)
			if err != nil || got != tt.want {
				t.Errorf("isSuperseded = %v, %v; want %v, nil", got, err, tt.want)
			}
			if tt.filer.lookups != 1 {
				t.Errorf("looked up the filer %d times, want 1", tt.filer.lookups)
			}
		})
	}

	t.Run("filer lookup failed", func(t *testing.T) {
		lookupErr := errors.New("rpc error: code = Unavailable")
		if got, err := isSuperseded(&stubFilerClient{err: lookupErr}, dir, event); got || !errors.Is(err, lookupErr) {
			t.Errorf("isSuperseded = %v, %v; want false and the lookup error", got, err)
		}
	})

	superseded := func(t *testing.T, filer *stubFilerClient, entry *filer_pb.Entry) bool {
		t.Helper()
		got, err := isSuperseded(filer, dir, entry)
		if err != nil {
			t.Fatalf("isSuperseded: %v", err)
		}
		return got
	}

	t.Run("written since: the event described an entry without data", func(t *testing.T) {
		remoteOnly := entryWith("video.mp4", &filer_pb.RemoteEntry{StorageName: "b2", RemoteSize: 20971520, RemoteMtime: 1786096669})
		if !superseded(t, &stubFilerClient{entry: entryWith("video.mp4", remoteOnly.RemoteEntry, chunk("3,09", "e9"))}, remoteOnly) {
			t.Error("isSuperseded = false, want true: the filer wrote local data to a remote-only entry")
		}
		if superseded(t, &stubFilerClient{entry: entryWith("video.mp4", remoteOnly.RemoteEntry)}, remoteOnly) {
			t.Error("isSuperseded = true, want false: the entry is still remote-only")
		}
		empty := &filer_pb.Entry{Name: "touch.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
		if !superseded(t, &stubFilerClient{entry: &filer_pb.Entry{Name: "touch.txt", Content: []byte("now")}}, empty) {
			t.Error("isSuperseded = false, want true: the empty file was written to")
		}
		if superseded(t, &stubFilerClient{entry: &filer_pb.Entry{Name: "touch.txt"}}, empty) {
			t.Error("isSuperseded = true, want false: the file is still empty")
		}
		imported := entryWith("touch.txt", &filer_pb.RemoteEntry{StorageName: "b2", RemoteSize: 4096, RemoteMtime: 1786096700})
		if !superseded(t, &stubFilerClient{entry: imported}, empty) {
			t.Error("isSuperseded = false, want true: the path now holds an object imported from the remote")
		}
	})

	t.Run("mid-write snapshot with a hole, filled in since", func(t *testing.T) {
		snapshot := entryWith("IMG_6526.mov", nil, chunkAt("222,01", "e1", 0), chunkAt("220,03", "e3", 2048))
		filled := entryWith("IMG_6526.mov", nil, chunkAt("222,01", "e1", 0), chunkAt("216,02", "e2", 1024), chunkAt("220,03", "e3", 2048))
		if !superseded(t, &stubFilerClient{entry: filled}, snapshot) {
			t.Error("isSuperseded = false, want true: the filer holds the finished write, the snapshot can never be read past its hole")
		}
		if superseded(t, &stubFilerClient{entry: filled}, filled) {
			t.Error("isSuperseded = true, want false for the event that describes the finished write")
		}
	})

	t.Run("inline content rewritten since", func(t *testing.T) {
		event := &filer_pb.Entry{Name: "note.txt", Content: []byte("v1")}
		if !superseded(t, &stubFilerClient{entry: &filer_pb.Entry{Name: "note.txt", Content: []byte("v2")}}, event) {
			t.Error("isSuperseded = false, want true for an entry whose inline content has changed")
		}
		if superseded(t, &stubFilerClient{entry: &filer_pb.Entry{Name: "note.txt", Content: []byte("v1")}}, event) {
			t.Error("isSuperseded = true, want false for an entry whose inline content is unchanged")
		}
	})
}

// failingRemote fails every WriteFile with err and counts the attempts.
type failingRemote struct {
	remote_storage.RemoteStorageClient
	err    error
	writes int
}

func (r *failingRemote) WriteFile(*remote_pb.RemoteStorageLocation, *filer_pb.Entry, io.Reader) (*filer_pb.RemoteEntry, error) {
	r.writes++
	return nil, r.err
}

// captureRemote records the bytes the upload body produced.
type captureRemote struct {
	remote_storage.RemoteStorageClient
	body []byte
}

func (r *captureRemote) WriteFile(_ *remote_pb.RemoteStorageLocation, _ *filer_pb.Entry, reader io.Reader) (*filer_pb.RemoteEntry, error) {
	var err error
	r.body, err = io.ReadAll(reader)
	if err != nil {
		return nil, err
	}
	return &filer_pb.RemoteEntry{}, nil
}

// servingFilerClient answers lookups with entry and volume lookups with a
// test HTTP server that serves the named chunk contents as raw bodies, the
// same way a volume server answers a full-chunk read.
func servingFilerClient(entry *filer_pb.Entry, chunks map[string][]byte) (*stubFilerClient, func()) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if data, ok := chunks[strings.TrimPrefix(r.URL.Path, "/")]; ok {
			_, _ = w.Write(data)
			return
		}
		http.NotFound(w, r)
	}))
	client := &stubFilerClient{
		entry:     entry,
		locations: &filer_pb.Locations{Locations: []*filer_pb.Location{{Url: strings.TrimPrefix(srv.URL, "http://")}}},
	}
	return client, srv.Close
}

// TestRetriedWriteFileZeroFillsHoles checks that an upload streams the
// entry's declared size even where no chunk covers a range: a sparse file and
// a mid-write snapshot read as zeros there, so the remote object holds the
// same bytes a read of the entry returns, instead of stopping short or
// skipping the entry's only sync event.
func TestRetriedWriteFileZeroFillsHoles(t *testing.T) {
	const dir = "/buckets/ingest"
	head := bytes.Repeat([]byte{1}, 100)
	tail := bytes.Repeat([]byte{3}, 100)

	chunked := func(name string) *filer_pb.Entry {
		entry := entryWith(name, nil,
			&filer_pb.FileChunk{FileId: "2,01", ETag: "e1", Offset: 0, Size: 100},
			&filer_pb.FileChunk{FileId: "2,03", ETag: "e3", Offset: 200, Size: 100})
		entry.Attributes.FileSize = 300
		return entry
	}
	want := append(append(append([]byte{}, head...), make([]byte, 100)...), tail...)

	t.Run("gap between chunks", func(t *testing.T) {
		entry := chunked("sparse.dat")
		filerClient, done := servingFilerClient(entry, map[string][]byte{"2,01": head, "2,03": tail})
		defer done()
		remote := &captureRemote{}
		if _, err := retriedWriteFile(remote, filerClient, dir, entry, &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/" + entry.Name}); err != nil {
			t.Fatalf("err = %v", err)
		}
		if !bytes.Equal(remote.body, want) {
			t.Errorf("body is %d bytes, want 300: data, a zero-filled hole, data", len(remote.body))
		}
	})

	t.Run("gap inside a manifest chunk", func(t *testing.T) {
		manifest, err := proto.Marshal(&filer_pb.FileChunkManifest{Chunks: []*filer_pb.FileChunk{
			{FileId: "2,01", ETag: "e1", Offset: 0, Size: 100},
			{FileId: "2,03", ETag: "e3", Offset: 200, Size: 100},
		}})
		if err != nil {
			t.Fatal(err)
		}
		entry := entryWith("sparse.dat", nil,
			&filer_pb.FileChunk{FileId: "3,0a", IsChunkManifest: true, Offset: 0, Size: 300})
		entry.Attributes.FileSize = 300
		filerClient, done := servingFilerClient(entry, map[string][]byte{"3,0a": manifest, "2,01": head, "2,03": tail})
		defer done()
		remote := &captureRemote{}
		if _, err := retriedWriteFile(remote, filerClient, dir, entry, &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/" + entry.Name}); err != nil {
			t.Fatalf("err = %v", err)
		}
		if !bytes.Equal(remote.body, want) {
			t.Errorf("body is %d bytes, want 300: data, a zero-filled hole, data", len(remote.body))
		}
	})

	t.Run("holed entry with no declared size", func(t *testing.T) {
		entry := entryWith("sparse.dat", nil,
			&filer_pb.FileChunk{FileId: "2,01", ETag: "e1", Offset: 0, Size: 100},
			&filer_pb.FileChunk{FileId: "2,03", ETag: "e3", Offset: 200, Size: 100})
		filerClient, done := servingFilerClient(entry, map[string][]byte{"2,01": head, "2,03": tail})
		defer done()
		remote := &captureRemote{}
		if _, err := retriedWriteFile(remote, filerClient, dir, entry, &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/" + entry.Name}); err != nil {
			t.Fatalf("err = %v", err)
		}
		if !bytes.Equal(remote.body, want) {
			t.Errorf("body is %d bytes, want 300: the effective size covers the chunk extent", len(remote.body))
		}
	})

	t.Run("chunkless entry uploads zeros to its declared size", func(t *testing.T) {
		entry := entryWith("truncated.dat", nil)
		entry.Attributes.FileSize = 100
		remote := &captureRemote{}
		if _, err := retriedWriteFile(remote, &stubFilerClient{entry: entry}, dir, entry, &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/" + entry.Name}); err != nil {
			t.Fatalf("err = %v", err)
		}
		if !bytes.Equal(remote.body, make([]byte, 100)) {
			t.Errorf("body is %d bytes, want 100 zeros", len(remote.body))
		}
	})
}

// TestRetriedWriteFileStopsWhenSuperseded checks that a failed upload asks the
// filer at once, and stops retrying when the entry is gone: the ~13s of backoff
// util.Retry would spend on a dead chunk buys nothing. An upload of an entry the
// filer still holds keeps the retry policy it had.
func TestRetriedWriteFileStopsWhenSuperseded(t *testing.T) {
	const dir = "/buckets/ingest"
	event := entryWith("tmpjt9req69__Alan_Doe_Resume-1.pdf", nil, chunk("3,01", "e1"))
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "tier", Path: "/" + event.Name}
	// What the S3 SDK reports when the volume server no longer has the chunk:
	// "requesterror" makes IsTransientError retry it to exhaustion.
	deadChunk := errors.New("RequestError: send request failed\ncaused by: Put \"https://s3.example.com/tier/x\": http://volume:8444/3,01?readDeleted=true: 404 Not Found: not found")

	t.Run("superseded before the first attempt, no write", func(t *testing.T) {
		remote := &failingRemote{err: deadChunk}
		filerClient := &stubFilerClient{}
		start := time.Now()
		_, err := retriedWriteFile(remote, filerClient, dir, event, dest)
		if !errors.Is(err, errSuperseded) {
			t.Errorf("err = %v, want errSuperseded", err)
		}
		if remote.writes != 0 {
			t.Errorf("wrote %d times, want 0: a superseded version is not worth uploading", remote.writes)
		}
		if filerClient.lookups != 1 {
			t.Errorf("looked up the filer %d times, want 1", filerClient.lookups)
		}
		if elapsed := time.Since(start); elapsed > 500*time.Millisecond {
			t.Errorf("took %v, want no backoff", elapsed)
		}
	})

	t.Run("superseded during the attempt, one write", func(t *testing.T) {
		remote := &failingRemote{err: deadChunk}
		filerClient := &supersedingFilerClient{live: entryWith(event.Name, nil, chunk("3,01", "e1"))}
		_, err := retriedWriteFile(remote, filerClient, dir, event, dest)
		if !errors.Is(err, errSuperseded) {
			t.Errorf("err = %v, want errSuperseded", err)
		}
		if !strings.Contains(err.Error(), "404 Not Found") {
			t.Errorf("err = %v, want it to keep the write failure", err)
		}
		if remote.writes != 1 {
			t.Errorf("wrote %d times, want 1: retrying a dead chunk cannot succeed", remote.writes)
		}
		if filerClient.lookups != 2 {
			t.Errorf("looked up the filer %d times, want one before the attempt and one after it failed", filerClient.lookups)
		}
	})

	t.Run("mid-write snapshot filled in during the attempt, one write", func(t *testing.T) {
		snapshot := entryWith("IMG_6526.mov", nil, chunkAt("222,01", "e1", 0), chunkAt("220,03", "e3", 2048))
		filled := entryWith("IMG_6526.mov", nil, chunkAt("222,01", "e1", 0), chunkAt("216,02", "e2", 1024), chunkAt("220,03", "e3", 2048))
		// What the S3 SDK reports when the stream reader stops at the hole.
		shortBody := errors.New("RequestError: send request failed\ncaused by: Put \"https://s3.example.com/tier/IMG_6526.mov?partNumber=12\": net/http: HTTP/1.x transport connection broken: http: ContentLength=8388608 with Body length 4194304")
		remote := &failingRemote{err: shortBody}
		filerClient := &supersedingFilerClient{live: snapshot, then: filled}
		_, err := retriedWriteFile(remote, filerClient, dir, snapshot, dest)
		if !errors.Is(err, errSuperseded) {
			t.Errorf("err = %v, want errSuperseded", err)
		}
		if remote.writes != 1 {
			t.Errorf("wrote %d times, want 1: the snapshot reads short on every retry", remote.writes)
		}
	})

	t.Run("mid-write snapshot still held uploads its hole as zeros", func(t *testing.T) {
		head := bytes.Repeat([]byte{1}, 1024)
		tail := bytes.Repeat([]byte{3}, 1024)
		snapshot := entryWith("IMG_6526.mov", nil, chunkAt("222,01", "e1", 0), chunkAt("220,03", "e3", 2048))
		snapshot.Attributes.FileSize = 3072
		filerClient, done := servingFilerClient(snapshot, map[string][]byte{"222,01": head, "220,03": tail})
		defer done()
		remote := &captureRemote{}
		if _, err := retriedWriteFile(remote, filerClient, dir, snapshot, dest); err != nil {
			t.Fatalf("err = %v", err)
		}
		want := append(append(append([]byte{}, head...), make([]byte, 1024)...), tail...)
		if !bytes.Equal(remote.body, want) {
			t.Errorf("body is %d bytes, want head chunk, a zero-filled hole, then the tail chunk", len(remote.body))
		}
	})

	t.Run("still as described, transient failure keeps retrying", func(t *testing.T) {
		prev := util.RetryWaitTime
		util.RetryWaitTime = 1600 * time.Millisecond // two attempts: 1s, then 1.5s
		t.Cleanup(func() { util.RetryWaitTime = prev })
		remote := &failingRemote{err: deadChunk}
		filerClient := &stubFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"))}
		_, err := retriedWriteFile(remote, filerClient, dir, event, dest)
		if errors.Is(err, errSuperseded) {
			t.Errorf("err = %v, want the write failure itself", err)
		}
		if remote.writes != 2 {
			t.Errorf("wrote %d times, want 2: a transient failure on a live entry is still retried", remote.writes)
		}
		if filerClient.lookups != 3 {
			t.Errorf("looked up the filer %d times, want one before the first attempt and one per failed attempt", filerClient.lookups)
		}
	})

	t.Run("still as described, permanent failure not retried", func(t *testing.T) {
		remote := &failingRemote{err: errors.New("AccessDenied: Access Denied")}
		filerClient := &stubFilerClient{entry: entryWith(event.Name, nil, chunk("3,01", "e1"))}
		_, err := retriedWriteFile(remote, filerClient, dir, event, dest)
		if err == nil || errors.Is(err, errSuperseded) {
			t.Errorf("err = %v, want the write failure itself", err)
		}
		if remote.writes != 1 {
			t.Errorf("wrote %d times, want 1", remote.writes)
		}
	})
}

type recordingRemote struct {
	remote_storage.RemoteStorageClient
	deletes         []*remote_pb.RemoteStorageLocation
	writes          []*remote_pb.RemoteStorageLocation
	metadataUpdates []*remote_pb.RemoteStorageLocation
	written         [][]byte
	// chunk ids of each written entry: which version of the file went up
	writtenChunks [][]string
	deleteErr     error
	writeErr      error
	// objects present on the remote, by path: StatFile and ReadFile answer
	// from it, everything else is ErrRemoteObjectNotFound.
	objects map[string][]byte
	// statETag is the ETag StatFile reports for a present object, unless
	// statETags names one for its path.
	statETag  string
	statETags map[string]string
	statMtime int64
	// metadataUpdateResult is the RemoteEntry UpdateFileMetadata reports; nil
	// means the update left the object untouched
	metadataUpdateResult *filer_pb.RemoteEntry
	bucketCreates        []string
}

// ListDirectory finds nothing: the gateway asks it of a new bucket.
func (r *recordingRemote) ListDirectory(context.Context, *remote_pb.RemoteStorageLocation, remote_storage.VisitFunc) error {
	return nil
}

func (r *recordingRemote) WriteFile(loc *remote_pb.RemoteStorageLocation, entry *filer_pb.Entry, reader io.Reader) (*filer_pb.RemoteEntry, error) {
	if r.writeErr != nil {
		return nil, r.writeErr
	}
	r.writes = append(r.writes, loc)
	var ids []string
	for _, c := range entry.GetChunks() {
		ids = append(ids, c.GetFileIdString())
	}
	r.writtenChunks = append(r.writtenChunks, ids)
	// A chunked upload's reader walks volume servers the stub filer cannot
	// name, so it is not read; the copy path hands over the old object's
	// stream for a chunkless entry, which is drained.
	var body []byte
	if rc, ok := reader.(io.ReadCloser); ok && len(entry.GetChunks()) == 0 && r.objects != nil {
		body, _ = io.ReadAll(rc)
	}
	r.written = append(r.written, body)
	return &filer_pb.RemoteEntry{StorageName: loc.Name, RemoteETag: "etag", RemoteSize: int64(len(entry.Content)), RemoteMtime: entry.Attributes.GetMtime()}, nil
}

func (r *recordingRemote) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	body, ok := r.objects[loc.Path]
	if !ok {
		return nil, remote_storage.ErrRemoteObjectNotFound
	}
	etag := r.statETag
	if e, ok := r.statETags[loc.Path]; ok {
		etag = e
	}
	return &filer_pb.RemoteEntry{StorageName: loc.Name, RemoteSize: int64(len(body)), RemoteETag: etag, RemoteMtime: r.statMtime}, nil
}

func (r *recordingRemote) ReadFile(loc *remote_pb.RemoteStorageLocation, offset int64, size int64) ([]byte, error) {
	body, ok := r.objects[loc.Path]
	if !ok {
		return nil, remote_storage.ErrRemoteObjectNotFound
	}
	return body[offset : offset+size], nil
}

func (r *recordingRemote) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	r.deletes = append(r.deletes, loc)
	if r.deleteErr == nil && r.objects != nil {
		// the object is gone for a later copy or read, as on a real remote
		delete(r.objects, loc.Path)
	}
	return r.deleteErr
}

func (r *recordingRemote) CreateBucket(name string) error {
	r.bucketCreates = append(r.bucketCreates, name)
	return nil
}

func (r *recordingRemote) UpdateFileMetadata(loc *remote_pb.RemoteStorageLocation, oldEntry, newEntry *filer_pb.Entry) (*filer_pb.RemoteEntry, error) {
	r.metadataUpdates = append(r.metadataUpdates, loc)
	return r.metadataUpdateResult, nil
}

// TestRenameWithInheritedRemoteEntryWritesNewKey reproduces #11261: a rename
// arrives as an update whose NewEntry carries the RemoteEntry inherited from
// the source. shouldSendToRemote returns false for it (the sync stamp covers
// the entry's mtime), so the old code skipped the event and never wrote the
// new key, while the filer had already deleted the old object. A path change
// must always write.
func TestRenameWithInheritedRemoteEntryWritesNewKey(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}

	replicated := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 2048, RemoteMtime: 1786096669, LastLocalSyncTsNs: 1786096669*1e9 + 1}
	oldEntry := &filer_pb.Entry{Name: "probe.bin", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}, RemoteEntry: replicated}
	newEntry := &filer_pb.Entry{
		Name:        "probe.bin",
		Content:     []byte("payload"),
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669},
		RemoteEntry: replicated,
	}
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/src",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      oldEntry,
			NewParentPath: "/buckets/b/dst",
			NewEntry:      newEntry,
		},
	}

	if shouldSendToRemote(newEntry) {
		t.Fatal("precondition: inherited RemoteEntry should make shouldSendToRemote false, the bug's trigger")
	}

	remote := &recordingRemote{}
	// the filer still holds the renamed entry as the event described it
	filerClient := &stubFilerClient{entry: newEntry}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
		t.Fatal(err)
	}

	wantDelete := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/src/probe.bin"}
	if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
		t.Errorf("deletes = %+v, want the old key %s deleted", remote.deletes, remote_storage.FormatLocation(wantDelete))
	}
	wantWrite := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/dst/probe.bin"}
	if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) {
		t.Errorf("writes = %+v, want the new key %s written", remote.writes, remote_storage.FormatLocation(wantWrite))
	}
}

// TestRenameRemoteOnlyEntrySkipsEmptyUpload guards the edge case from the
// review of #11261: a remote-only entry (no local chunks, content lives only
// on the remote object the filer already deleted) must not be re-uploaded,
// since NewFileReader would supply EOF and create a zero-byte object.
func TestRenameRemoteOnlyEntrySkipsEmptyUpload(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}

	remoteOnly := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 20971520, RemoteMtime: 1786096669}
	oldEntry := &filer_pb.Entry{Name: "video.mp4", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}, RemoteEntry: remoteOnly}
	newEntry := &filer_pb.Entry{
		Name:        "video.mp4",
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669},
		RemoteEntry: remoteOnly,
	}
	if !newEntry.IsInRemoteOnly() {
		t.Fatal("precondition: entry should be remote-only")
	}
	if filer.HasData(newEntry) {
		t.Fatal("precondition: remote-only entry should have no local data")
	}

	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/src",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      oldEntry,
			NewParentPath: "/buckets/b/dst",
			NewEntry:      newEntry,
		},
	}

	remote := &recordingRemote{}
	filerClient := &stubFilerClient{}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
		t.Fatal(err)
	}
	if len(remote.writes) != 0 {
		t.Errorf("writes = %+v, want none: a remote-only rename must not upload an empty object", remote.writes)
	}
}

// TestRenameDeleteOldKeyFailureReturnsError checks that a failed delete of the
// old key on a rename is returned so MetadataProcessor retries the event,
// instead of silently continuing and leaving both keys on the remote.
func TestRenameDeleteOldKeyFailureReturnsError(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}

	newEntry := &filer_pb.Entry{
		Name:       "probe.bin",
		Content:    []byte("payload"),
		Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669},
	}
	oldEntry := &filer_pb.Entry{Name: "probe.bin", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/src",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      oldEntry,
			NewParentPath: "/buckets/b/dst",
			NewEntry:      newEntry,
		},
	}

	deleteErr := errors.New("AccessDenied: Access Denied")
	remote := &recordingRemote{deleteErr: deleteErr}
	filerClient := &stubFilerClient{}
	err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp)
	if !errors.Is(err, deleteErr) {
		t.Errorf("err = %v, want the delete failure returned so the event is retried", err)
	}
	if len(remote.writes) != 0 {
		t.Errorf("writes = %+v, want none: must not write the new key when the old key delete failed", remote.writes)
	}
}

// TestRenameDeleteOldKeyNotFoundStillWrites checks that an already-deleted old
// key (the filer deletes the source object synchronously during rename) does
// not block the destination write. GCS reports a missing object as
// ErrRemoteObjectNotFound, unlike S3/Azure whose deletes are idempotent, so
// treating it as a real error would pin the sync offset and never write the
// new key.
func TestRenameDeleteOldKeyNotFoundStillWrites(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/"}

	newEntry := &filer_pb.Entry{
		Name:       "probe.bin",
		Content:    []byte("payload"),
		Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669},
	}
	oldEntry := &filer_pb.Entry{Name: "probe.bin", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/src",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      oldEntry,
			NewParentPath: "/buckets/b/dst",
			NewEntry:      newEntry,
		},
	}

	remote := &recordingRemote{deleteErr: remote_storage.ErrRemoteObjectNotFound}
	// the filer still holds the renamed entry as the event described it
	filerClient := &stubFilerClient{entry: newEntry}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
		t.Fatalf("err = %v, want nil: an already-deleted old key must not block the write", err)
	}
	wantWrite := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/b/dst/probe.bin"}
	if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) {
		t.Errorf("writes = %+v, want the new key %s written", remote.writes, remote_storage.FormatLocation(wantWrite))
	}
}

func TestIfEntryEqualCarriesTheEventEntry(t *testing.T) {
	entry := &filer_pb.Entry{
		Name:    "f",
		Content: []byte("inline"),
		Chunks: []*filer_pb.FileChunk{
			{FileId: "3,01a"},
			{Fid: &filer_pb.FileId{VolumeId: 4, FileKey: 0x2b, Cookie: 0x0c}},
		},
	}
	cond := ifEntryEqual(entry)
	if len(cond.Clauses) != 1 || cond.Clauses[0].Kind != filer_pb.WriteCondition_IF_ENTRY_EQUAL {
		t.Fatalf("condition = %v, want one IF_ENTRY_EQUAL clause", cond)
	}
	if got := cond.Clauses[0].ExpectedEntry; !proto.Equal(got, entry) {
		t.Fatalf("expected_entry = %v, want %v", got, entry)
	}
}

// The remote-bound entry loses (or gains) the storage class attribute while
// the event entry keeps it, so IF_ENTRY_EQUAL still sees the entry the filer
// stored — otherwise every stamp on an S3-written object reads as stale.
func TestRemoteWriteEntryLeavesEventEntryUntouched(t *testing.T) {
	entry := &filer_pb.Entry{
		Name:       "f",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1},
		Extended:   map[string][]byte{s3_constants.AmzStorageClass: []byte("STANDARD")},
	}

	stripped := remoteWriteEntry(entry, "")
	if _, ok := stripped.Extended[s3_constants.AmzStorageClass]; ok {
		t.Fatalf("remote entry still carries %s", s3_constants.AmzStorageClass)
	}
	if string(entry.Extended[s3_constants.AmzStorageClass]) != "STANDARD" {
		t.Fatalf("event entry Extended mutated: %v", entry.Extended)
	}

	overridden := remoteWriteEntry(entry, "GLACIER")
	if got := string(overridden.Extended[s3_constants.AmzStorageClass]); got != "GLACIER" {
		t.Fatalf("override = %q, want GLACIER", got)
	}
	if string(entry.Extended[s3_constants.AmzStorageClass]) != "STANDARD" {
		t.Fatalf("event entry Extended mutated: %v", entry.Extended)
	}

	bare := &filer_pb.Entry{Name: "g", Attributes: &filer_pb.FuseAttributes{Mtime: 1}}
	if got := string(remoteWriteEntry(bare, "GLACIER").Extended[s3_constants.AmzStorageClass]); got != "GLACIER" {
		t.Fatalf("override on nil Extended = %q, want GLACIER", got)
	}
}

func TestIsFailedPrecondition(t *testing.T) {
	refused := status.Error(codes.FailedPrecondition, "precondition failed: /buckets/b/f")
	cases := []struct {
		name string
		err  error
		want bool
	}{
		{"nil", nil, false},
		{"status", refused, true},
		{"wrapped status", fmt.Errorf("update entry: %w", refused), true},
		{"message only", errors.New("rpc error: code = FailedPrecondition desc = precondition failed: /f"), false},
		{"other", status.Error(codes.Unavailable, "filer down"), false},
	}
	for _, c := range cases {
		if got := isFailedPrecondition(c.err); got != c.want {
			t.Errorf("%s: isFailedPrecondition = %v, want %v", c.name, got, c.want)
		}
	}
}

// supersedingFilerClient answers the first lookup with the live entry and
// every later one with "not found": the entry is deleted while the upload is
// in flight.
type supersedingFilerClient struct {
	filer_pb.SeaweedFilerClient
	live    *filer_pb.Entry
	then    *filer_pb.Entry // returned after the first lookup; nil means deleted
	lookups int
}

func (c *supersedingFilerClient) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest, ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.lookups++
	if c.lookups == 1 {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: c.live}, nil
	}
	if c.then != nil {
		return &filer_pb.LookupDirectoryEntryResponse{Entry: c.then}, nil
	}
	return nil, filer_pb.ErrNotFound
}

func (c *supersedingFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func (c *supersedingFilerClient) AdjustedUrl(location *filer_pb.Location) string { return location.Url }

func (c *supersedingFilerClient) GetDataCenter() string { return "" }

// TestDeleteEventAbsentRemoteObjectIsSuccess: an entry created and deleted
// before the sync uploaded it has no remote object. GCS reports the delete as
// ErrRemoteObjectNotFound; the event has nothing left to do, so it must not
// fail (a failed event pins the sync offset and is replayed on every restart).
func TestDeleteEventAbsentRemoteObjectIsSuccess(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/"}
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/vol",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:     &filer_pb.Entry{Name: "state.db.tmp", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}},
			DeleteChunks: true,
		},
	}
	wantDelete := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/b/vol/state.db.tmp"}

	t.Run("absent object", func(t *testing.T) {
		remote := &recordingRemote{deleteErr: remote_storage.ErrRemoteObjectNotFound}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil: deleting an absent object is complete", err)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
			t.Errorf("deletes = %+v, want %s", remote.deletes, remote_storage.FormatLocation(wantDelete))
		}
	})

	t.Run("metadata-only delete keeps the remote object", func(t *testing.T) {
		marked := proto.Clone(resp).(*filer_pb.SubscribeMetadataResponse)
		marked.EventNotification.OldEntry.Extended = map[string][]byte{filer.ExtKeepRemoteObjectKey: []byte("true")}
		remote := &recordingRemote{}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, marked); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none", remote.deletes)
		}
	})

	t.Run("a remote-only entry that took the path keeps the object", func(t *testing.T) {
		// deleted, then a remote-only file renamed onto the path: the rename
		// copied its content to this key before the sync got to the delete
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: &filer_pb.Entry{
			Name:        "state.db.tmp",
			Attributes:  &filer_pb.FuseAttributes{FileSize: 10},
			RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 10},
		}}
		if err := processDeleteEvent(filerClient, remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none", remote.deletes)
		}
	})

	t.Run("a replaced object is kept", func(t *testing.T) {
		// the delete recorded the old object's etag; a rename copied another
		// entry's content onto the key since, and it must not go with it
		deleted := proto.Clone(resp).(*filer_pb.SubscribeMetadataResponse)
		deleted.EventNotification.OldEntry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: `"orig"`, RemoteSize: 10}
		remote := &recordingRemote{objects: map[string][]byte{"/b/vol/state.db.tmp": []byte("copied")}, statETag: `"copy"`}
		filerClient := &stubFilerClient{entry: &filer_pb.Entry{Name: "state.db.tmp", Content: []byte("copied")}}
		if err := processDeleteEvent(filerClient, remote, mountedDir, mountLoc, deleted); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none", remote.deletes)
		}
	})

	t.Run("a changed object with no entry at the path yet is kept", func(t *testing.T) {
		// a directory rename copies a child onto the key before its new entry
		// becomes visible; the copy may be the content's only remaining home
		deleted := proto.Clone(resp).(*filer_pb.SubscribeMetadataResponse)
		deleted.EventNotification.OldEntry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: `"orig"`, RemoteSize: 10}
		remote := &recordingRemote{objects: map[string][]byte{"/b/vol/state.db.tmp": []byte("copied")}, statETag: `"copy"`}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, deleted); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none", remote.deletes)
		}
	})

	t.Run("an unchanged object still goes", func(t *testing.T) {
		deleted := proto.Clone(resp).(*filer_pb.SubscribeMetadataResponse)
		deleted.EventNotification.OldEntry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: `"orig"`, RemoteSize: 3}
		remote := &recordingRemote{objects: map[string][]byte{"/b/vol/state.db.tmp": []byte("old")}, statETag: `"orig"`}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, deleted); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 1 {
			t.Errorf("deletes = %+v, want one", remote.deletes)
		}
	})

	t.Run("a copy that landed before its entry is kept", func(t *testing.T) {
		// the deleted entry was never replicated, so its event records no
		// stamp to match the fresh rename copy waiting for its filer entry
		remote := &recordingRemote{objects: map[string][]byte{"/b/vol/state.db.tmp": []byte("copied")}, statETag: `"copy"`}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none", remote.deletes)
		}
	})

	t.Run("an unverifiable object is kept", func(t *testing.T) {
		// the delete recorded an etag the live stat does not report; the
		// object cannot be confirmed as the one the delete meant
		deleted := proto.Clone(resp).(*filer_pb.SubscribeMetadataResponse)
		deleted.EventNotification.OldEntry.RemoteEntry = &filer_pb.RemoteEntry{RemoteETag: `"orig"`, RemoteSize: 3}
		remote := &recordingRemote{objects: map[string][]byte{"/b/vol/state.db.tmp": []byte("old")}}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, deleted); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none", remote.deletes)
		}
	})

	t.Run("an entry with local data at the path does not stop the delete", func(t *testing.T) {
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: &filer_pb.Entry{
			Name:        "state.db.tmp",
			Content:     []byte("local"),
			RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 10},
		}}
		if err := processDeleteEvent(filerClient, remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.deletes) != 1 {
			t.Errorf("deletes = %+v, want one", remote.deletes)
		}
	})

	t.Run("other failure still fails", func(t *testing.T) {
		remote := &recordingRemote{deleteErr: errors.New("AccessDenied: Access Denied")}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, resp); err == nil {
			t.Fatal("err = nil, want the delete failure")
		}
	})

	t.Run("delete marker, absent object", func(t *testing.T) {
		remote := &recordingRemote{deleteErr: remote_storage.ErrRemoteObjectNotFound}
		filerClient := &stubFilerClient{}
		markerDelete := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/b/vol/state.db"}
		message := &filer_pb.EventNotification{
			NewParentPath: "/buckets/b/vol",
			NewEntry:      &filer_pb.Entry{Name: "state.db", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}},
		}
		if err := syncDeleteMarker(remote, filerClient, message, markerDelete); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], markerDelete) {
			t.Errorf("deletes = %+v, want %s", remote.deletes, remote_storage.FormatLocation(markerDelete))
		}
		if filerClient.updates != 1 {
			t.Errorf("stamped %d times, want 1: the marker is recorded locally so a replay is a no-op", filerClient.updates)
		}
	})
}

// TestUpdateLocalEntryLeavesTheEventEntryAlone: a transient stamp failure
// retries the same event in place, so the event must still read as unsynced
// and keep its rename source, or the retry skips the upload and the stamp.
func TestUpdateLocalEntryLeavesTheEventEntryAlone(t *testing.T) {
	const dir = "/buckets/b/vol"
	event := entryWith("state.db", nil, chunk("3,01", "e1"))
	event.Extended = map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte("src")}
	filerClient := &stubFilerClient{updateErr: status.Error(codes.Unavailable, "filer is shutting down")}
	if err := updateLocalEntry(filerClient, dir, event, &filer_pb.RemoteEntry{StorageName: "gcs", RemoteSize: 7}, nil, nil); err == nil {
		t.Fatal("err = nil, want the transient failure")
	}
	if event.RemoteEntry != nil || len(event.Extended[filer.ExtRemoteRenameSourceKey]) == 0 {
		t.Errorf("event entry = %v, want it untouched by the failed stamp", event)
	}
	if !shouldSendToRemote(event) {
		t.Error("shouldSendToRemote = false after a failed stamp: the in-place retry would skip the upload")
	}
	if sent := filerClient.updated.GetEntry(); sent.GetRemoteEntry() == nil || len(sent.GetExtended()[filer.ExtRemoteRenameSourceKey]) > 0 {
		t.Errorf("stamp request entry = %v, want the remote entry set and the rename source dropped", sent)
	}
}

// TestUpdateLocalEntrySkipsDeletedEntry: the stamp that follows an upload lands
// on an entry a later event already deleted. The filer answers "not found"; the
// delete's own event follows in the log, so the stamp is skipped rather than
// failed.
func TestUpdateLocalEntrySkipsDeletedEntry(t *testing.T) {
	const dir = "/buckets/b/vol"
	remoteEntry := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteSize: 7}

	t.Run("plain not found from the filer", func(t *testing.T) {
		filerClient := &stubFilerClient{updateErr: fmt.Errorf("not found %s: %w", dir+"/state.db", filer_pb.ErrNotFound)}
		if err := updateLocalEntry(filerClient, dir, entryWith("state.db", nil, chunk("3,01", "e1")), remoteEntry, nil, nil); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})

	t.Run("not found over grpc", func(t *testing.T) {
		filerClient := &stubFilerClient{updateErr: status.Error(codes.Unknown, "not found "+dir+"/state.db: "+filer_pb.ErrNotFound.Error())}
		if err := updateLocalEntry(filerClient, dir, entryWith("state.db", nil, chunk("3,01", "e1")), remoteEntry, nil, nil); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})

	t.Run("typed not found from the filer", func(t *testing.T) {
		filerClient := &stubFilerClient{updateErr: status.Errorf(codes.NotFound, "not found %s/state.db: %v", dir, filer_pb.ErrNotFound)}
		if err := updateLocalEntry(filerClient, dir, entryWith("state.db", nil, chunk("3,01", "e1")), remoteEntry, nil, nil); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})

	t.Run("the sentinel inside the path is not a missing entry", func(t *testing.T) {
		name := filer_pb.ErrNotFound.Error()
		filerClient := &stubFilerClient{updateErr: status.Error(codes.Unknown, "not found "+dir+"/"+name+": database unavailable")}
		if err := updateLocalEntry(filerClient, dir, entryWith(name, nil, chunk("3,01", "e1")), remoteEntry, nil, nil); err == nil {
			t.Error("err = nil, want the store failure: the stamp must be retried, not dropped")
		}
	})

	t.Run("other failure still fails", func(t *testing.T) {
		filerClient := &stubFilerClient{updateErr: status.Error(codes.Unavailable, "filer is shutting down")}
		if err := updateLocalEntry(filerClient, dir, entryWith("state.db", nil, chunk("3,01", "e1")), remoteEntry, nil, nil); err == nil {
			t.Error("err = nil, want the update failure")
		}
	})
}

// TestUpdateLocalEntryReleasesTheObjectOfADeletedEntry: an entry deleted
// while its upload was in flight takes no stamp, and its delete's event then
// carries none, so that delete keeps the object (StillCurrent of a nil stamp)
// and it outlives the entry for good. The upload's own stamp still describes
// the object, so the stamp step deletes it, unless the object at the key has
// changed since.
func TestUpdateLocalEntryReleasesTheObjectOfADeletedEntry(t *testing.T) {
	const dir = "/buckets/b/vol"
	dest := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/vol/state.db"}
	uploaded := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteETag: `"e1"`, RemoteSize: 7, RemoteMtime: 100}
	gone := status.Errorf(codes.NotFound, "not found %s/state.db: %v", dir, filer_pb.ErrNotFound)
	remoteWith := func(etag string, mtime int64) *recordingRemote {
		return &recordingRemote{objects: map[string][]byte{dest.Path: []byte("content")}, statETag: etag, statMtime: mtime}
	}
	mountTable := func(mappings map[string]*remote_pb.RemoteStorageLocation) map[string]*filer_pb.Entry {
		content, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: mappings})
		if err != nil {
			t.Fatal(err)
		}
		return map[string]*filer_pb.Entry{
			filer.DirectoryEtcRemote + "/" + filer.REMOTE_STORAGE_MOUNT_FILE: {Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: content},
		}
	}
	mounted := mountTable(map[string]*remote_pb.RemoteStorageLocation{"/buckets/b": {Name: "gcs", Bucket: "bucket", Path: "/"}})
	stampIn := func(filerClient *stubFilerClient, remote *recordingRemote) error {
		return updateLocalEntry(filerClient, dir, entryWith("state.db", nil, chunk("3,01", "e1")), uploaded, remote, dest)
	}
	stamp := func(remote *recordingRemote, updateErr error) error {
		return stampIn(&stubFilerClient{entries: mounted, updateErr: updateErr}, remote)
	}

	t.Run("the uploaded object of a deleted entry is deleted", func(t *testing.T) {
		remote := remoteWith(`"e1"`, 100)
		if err := stamp(remote, gone); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 1 || remote.deletes[0].Path != dest.Path {
			t.Errorf("deletes = %v, want %s", remote.deletes, dest.Path)
		}
	})

	t.Run("the same bytes restamped by the remote's write-back are deleted", func(t *testing.T) {
		// rclone serve s3 over Google Drive reports the time the object
		// reached Drive, seconds after the upload the stamp read back
		remote := remoteWith(`"e1"`, 200)
		if err := stamp(remote, gone); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 1 || remote.deletes[0].Path != dest.Path {
			t.Errorf("deletes = %v, want %s", remote.deletes, dest.Path)
		}
	})

	t.Run("an object written over the key since is kept", func(t *testing.T) {
		for name, remote := range map[string]*recordingRemote{
			"other content, newer": remoteWith(`"e2"`, 200),
			"other content":        remoteWith(`"e2"`, 100),
		} {
			if err := stamp(remote, gone); err != nil {
				t.Fatalf("%s: err = %v, want nil", name, err)
			}
			if len(remote.deletes) != 0 {
				t.Errorf("%s: deletes = %v, want the object kept", name, remote.deletes)
			}
		}
	})

	t.Run("an object already gone is no failure", func(t *testing.T) {
		remote := &recordingRemote{objects: map[string][]byte{}}
		if err := stamp(remote, gone); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})

	t.Run("an entry purged by remote.unmount keeps its object", func(t *testing.T) {
		for name, entries := range map[string]map[string]*filer_pb.Entry{
			"unmounted":         mountTable(map[string]*remote_pb.RemoteStorageLocation{}),
			"no mount table":    {},
			"mounted elsewhere": mountTable(map[string]*remote_pb.RemoteStorageLocation{"/buckets/b": {Name: "gcs", Bucket: "other", Path: "/"}}),
		} {
			remote := remoteWith(`"e1"`, 100)
			if err := stampIn(&stubFilerClient{entries: entries, updateErr: gone}, remote); err != nil {
				t.Fatalf("%s: err = %v, want nil", name, err)
			}
			if len(remote.deletes) != 0 {
				t.Errorf("%s: deletes = %v, want the object kept", name, remote.deletes)
			}
		}
	})

	t.Run("an unreadable mount table deletes nothing", func(t *testing.T) {
		remote := remoteWith(`"e1"`, 100)
		if err := stampIn(&stubFilerClient{err: status.Error(codes.Unavailable, "filer is shutting down"), updateErr: gone}, remote); err == nil {
			t.Error("err = nil, want the mount table read failure")
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %v, want none", remote.deletes)
		}
	})

	t.Run("a stale stamp deletes nothing", func(t *testing.T) {
		// the entry was rewritten: the event that superseded this one
		// uploads over the key
		remote := remoteWith(`"e1"`, 100)
		if err := stamp(remote, status.Error(codes.FailedPrecondition, "precondition failed: "+dir+"/state.db")); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %v, want none", remote.deletes)
		}
	})

	t.Run("a filer failure deletes nothing", func(t *testing.T) {
		remote := remoteWith(`"e1"`, 100)
		if err := stamp(remote, status.Error(codes.Unavailable, "filer is shutting down")); err == nil {
			t.Error("err = nil, want the update failure")
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %v, want none", remote.deletes)
		}
	})

	t.Run("a remote-only entry keeps its object", func(t *testing.T) {
		// a rename-in copy whose entry was renamed on before its stamp: the
		// new name's marker still reads the content this copy holds
		remote := remoteWith(`"e1"`, 100)
		pending := entryWith("state.db", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteSize: 7})
		pending.Extended = map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte("/buckets/b/vol/old.db")}
		if err := updateLocalEntry(&stubFilerClient{entries: mounted, updateErr: gone}, dir, pending, uploaded, remote, dest); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %v, want the object kept", remote.deletes)
		}
	})

	t.Run("a stamp with no client releases nothing", func(t *testing.T) {
		if err := updateLocalEntry(&stubFilerClient{updateErr: gone}, dir, entryWith("state.db", nil, chunk("3,01", "e1")), uploaded, nil, nil); err != nil {
			t.Errorf("err = %v, want nil", err)
		}
	})
}

// TestSupersededRenameUploadsCurrentEntry: a rename A -> B queued behind a
// rewrite of B. The rename's snapshot is superseded (B's chunks changed) and
// the old key A is already deleted. The rewrite's own event uploads B unless
// the entry already reads synced (the stamp covers its mtime, or the remote
// is newer); only then does the rename upload what the filer holds now, so
// the content goes up exactly once.
func TestSupersededRenameUploadsCurrentEntry(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/"}
	eventEntry := entryWith("b.txt", nil, chunk("3,01", "e1"))
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      entryWith("a.txt", nil, chunk("3,01", "e1")),
			NewParentPath: "/buckets/b/dir",
			NewEntry:      eventEntry,
		},
	}
	wantDelete := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/b/dir/a.txt"}
	wantWrite := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/b/dir/b.txt"}

	t.Run("rewrite already synced: upload once here", func(t *testing.T) {
		// The stamp covers the rewrite's mtime, so its own event skips.
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 1024, LastLocalSyncTsNs: 1786096669*1e9 + 1}, chunk("3,02", "e2"))
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
			t.Errorf("deletes = %+v, want the old key %s deleted", remote.deletes, remote_storage.FormatLocation(wantDelete))
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) {
			t.Fatalf("writes = %+v, want the new key %s written once with the current entry", remote.writes, remote_storage.FormatLocation(wantWrite))
		}
		if filerClient.updates != 1 {
			t.Errorf("stamped %d times, want 1: the current entry is stamped", filerClient.updates)
		}
	})

	t.Run("rewrite newer than the stamp: its own event uploads, not this one", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096000, RemoteSize: 1024}, chunk("3,02", "e2"))
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.deletes) != 1 {
			t.Errorf("deletes = %+v, want the old key deleted", remote.deletes)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none: the rewrite event behind this one uploads b.txt", remote.writes)
		}
	})

	t.Run("deleted meanwhile: nothing to upload", func(t *testing.T) {
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none: the delete event follows", remote.writes)
		}
	})

	t.Run("uncached meanwhile, old object present: copied to the destination, stamped, old key deleted", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7})
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload")}}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) || string(remote.written[0]) != "payload" {
			t.Fatalf("writes = %+v (%q), want the old object's bytes written at %s", remote.writes, remote.written, remote_storage.FormatLocation(wantWrite))
		}
		if filerClient.updates != 1 {
			t.Errorf("stamped %d times, want 1: the entry now points at the destination object", filerClient.updates)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
			t.Errorf("deletes = %+v, want the old key deleted after the copy", remote.deletes)
		}
	})

	t.Run("uncached after an earlier run completed the rename: destination present, old key deleted, nothing written", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7})
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload"), "/b/dir/b.txt": []byte("payload")}}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil: the replayed rename is already complete", err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none", remote.writes)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
			t.Errorf("deletes = %+v, want the old key deleted", remote.deletes)
		}
	})

	t.Run("uncached and neither object exists: the event fails and holds the offset", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7})
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: current}
		err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp)
		if err == nil || !strings.Contains(err.Error(), "neither") {
			t.Fatalf("err = %v, want the lost-content failure", err)
		}
		if len(remote.writes) != 0 || len(remote.deletes) != 0 {
			t.Errorf("writes = %+v deletes = %+v, want none", remote.writes, remote.deletes)
		}
	})

	t.Run("destination holds an object of another size: replaced from the old key", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7})
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload"), "/b/dir/b.txt": []byte("something else")}}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.writes) != 1 || string(remote.written[0]) != "payload" {
			t.Fatalf("writes = %+v (%q), want the old object copied over the destination", remote.writes, remote.written)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
			t.Errorf("deletes = %+v, want the old key deleted after the copy", remote.deletes)
		}
	})

	t.Run("snapshot remote-only but rewritten since: the rewrite's own event uploads", func(t *testing.T) {
		remoteOnly := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7}
		snapshot := &filer_pb.SubscribeMetadataResponse{
			Directory: "/buckets/b/dir",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      entryWith("a.txt", remoteOnly),
				NewParentPath: "/buckets/b/dir",
				NewEntry:      entryWith("b.txt", remoteOnly),
			},
		}
		// rewritten since the stamp; its own event uploads, not this one
		rewritten := proto.Clone(remoteOnly).(*filer_pb.RemoteEntry)
		rewritten.LastLocalSyncTsNs = 1
		current := entryWith("b.txt", rewritten, chunk("3,09", "e9"))
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload")}}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, snapshot); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none: the rewrite event behind this one uploads b.txt", remote.writes)
		}
		if len(remote.deletes) != 1 {
			t.Errorf("deletes = %+v, want the old key deleted", remote.deletes)
		}
	})

	t.Run("uncached between the check and the upload: copied from the old key before it goes", func(t *testing.T) {
		// remote.uncache drops the written-back entry's chunks after the
		// remote-only check and before the upload's supersession lookup: the
		// old key is where the content is copied from, so it must still be
		// there when uploadCurrentEntry runs.
		stamp := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7}
		synced := &filer_pb.SubscribeMetadataResponse{
			Directory: "/buckets/b/dir",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      entryWith("a.txt", stamp, chunk("3,01", "e1")),
				NewParentPath: "/buckets/b/dir",
				NewEntry:      entryWith("b.txt", stamp, chunk("3,01", "e1")),
			},
		}
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload")}}
		filerClient := &changingFilerClient{seq: []*filer_pb.Entry{
			entryWith("b.txt", stamp, chunk("3,01", "e1")), // the remote-only check
			entryWith("b.txt", stamp),                      // uncached since
		}}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, synced); err != nil {
			t.Fatalf("err = %v, want nil: the content is copied from the old key", err)
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) || string(remote.written[0]) != "payload" {
			t.Fatalf("writes = %+v (%q), want the old object's bytes at the new key", remote.writes, remote.written)
		}
		if _, ok := remote.objects["/b/dir/a.txt"]; ok {
			t.Errorf("the old key is still there after the rename completed")
		}
	})

	t.Run("uncached, and the old key replaced during the copy: the replacement stays", func(t *testing.T) {
		// the copy cleans up its source only while it is the object the
		// stamp describes; nothing after it may delete the old key blindly
		stamp := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7}
		synced := &filer_pb.SubscribeMetadataResponse{
			Directory: "/buckets/b/dir",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      entryWith("a.txt", stamp, chunk("3,01", "e1")),
				NewParentPath: "/buckets/b/dir",
				NewEntry:      entryWith("b.txt", stamp, chunk("3,01", "e1")),
			},
		}
		inner := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload")}}
		remote := replacingRemote{recordingRemote: inner, path: "/b/dir/a.txt", with: []byte("a newer object")}
		filerClient := &changingFilerClient{seq: []*filer_pb.Entry{
			entryWith("b.txt", stamp, chunk("3,01", "e1")),
			entryWith("b.txt", stamp),
		}}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, synced); err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(inner.writes) != 1 || string(inner.written[0]) != "payload" {
			t.Fatalf("writes = %+v (%q), want the old object copied", inner.writes, inner.written)
		}
		if got := string(inner.objects["/b/dir/a.txt"]); got != "a newer object" {
			t.Errorf("old key holds %q, want the replacement kept", got)
		}
	})

	t.Run("current entry's chunks gone: the old key stays", func(t *testing.T) {
		// the old entry carries no stamp (its upload's stamp was refused by
		// a rename in between), yet the old key holds the only copy
		withSourceGone(t, 0, 1)
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 1024, LastLocalSyncTsNs: 1786096669*1e9 + 1}, chunk("3,02", "e2"))
		filerClient, done := servingFilerClient(current, map[string][]byte{})
		defer done()
		remote := bodyReadingRemote{&recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload")}}}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
			t.Fatalf("err = %v, want nil: the gone entry is acknowledged", err)
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none: the old key holds the only copy", remote.deletes)
		}
		if got := sourceGoneCount.Load(); got != 1 {
			t.Errorf("counted %d gone entries, want 1", got)
		}
	})

	t.Run("snapshot already remote-only: completed the same way", func(t *testing.T) {
		remoteOnly := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7}
		snapshot := &filer_pb.SubscribeMetadataResponse{
			Directory: "/buckets/b/dir",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      entryWith("a.txt", remoteOnly),
				NewParentPath: "/buckets/b/dir",
				NewEntry:      entryWith("b.txt", remoteOnly),
			},
		}
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload")}}
		filerClient := &stubFilerClient{entry: entryWith("b.txt", remoteOnly)}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, snapshot); err != nil {
			t.Fatalf("err = %v, want nil", err)
		}
		if len(remote.writes) != 1 || string(remote.written[0]) != "payload" {
			t.Errorf("writes = %+v (%q), want the old object copied to the destination", remote.writes, remote.written)
		}
		if len(remote.deletes) != 1 {
			t.Errorf("deletes = %+v, want the old key deleted after the copy", remote.deletes)
		}
	})

	t.Run("uncached after the old key was deleted: the event fails and holds the offset", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 1024})
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: current}
		_, err := uploadCurrentEntry(filerClient, filerClient, remote, "/buckets/b/dir", "b.txt", renameSource{loc: wantDelete}, wantWrite, "", eventSource)
		if err == nil || !strings.Contains(err.Error(), "neither") {
			t.Errorf("err = %v, want the lost-content failure", err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none", remote.writes)
		}
	})

	t.Run("uncached with a later rename's source: copied from it, the old key deleted", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7})
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/c.txt": []byte("payload")}}
		filerClient := &stubFilerClient{entry: current}
		laterSource := renameSource{loc: &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/b/dir/c.txt"}}
		old, err := uploadCurrentEntry(filerClient, filerClient, remote, "/buckets/b/dir", "b.txt", renameSource{loc: wantDelete}, wantWrite, "", func(*filer_pb.Entry, renameSource) renameSource { return laterSource })
		if err != nil {
			t.Fatalf("err = %v", err)
		}
		if len(remote.writes) != 1 || string(remote.written[0]) != "payload" {
			t.Errorf("writes = %+v (%q), want the later source copied to the destination", remote.writes, remote.written)
		}
		if old != oldKeyDelete {
			t.Errorf("old key = %v, want oldKeyDelete: the entry no longer reads it", old)
		}
	})

	t.Run("uncached with the destination already synced: complete without a write", func(t *testing.T) {
		current := entryWith("b.txt", &filer_pb.RemoteEntry{StorageName: "gcs", RemoteMtime: 1786096669, RemoteSize: 7})
		remote := &recordingRemote{objects: map[string][]byte{"/b/dir/a.txt": []byte("payload"), "/b/dir/b.txt": []byte("payload")}}
		filerClient := &stubFilerClient{entry: current}
		if _, err := uploadCurrentEntry(filerClient, filerClient, remote, "/buckets/b/dir", "b.txt", renameSource{loc: wantDelete}, wantWrite, "", eventSource); err != nil {
			t.Fatalf("err = %v, want nil: the destination object matches the entry's stamp", err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none", remote.writes)
		}
		if len(remote.deletes) != 1 || !proto.Equal(remote.deletes[0], wantDelete) {
			t.Errorf("deletes = %+v, want the old key deleted", remote.deletes)
		}
	})
}

func TestCompleteRemoteOnlyRenameClearsThePendingSourceFirst(t *testing.T) {
	oldDest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/src/a.jpg"}
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/dst/a.jpg"}
	pending := func() *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:        "a.jpg",
			Attributes:  &filer_pb.FuseAttributes{FileSize: 4},
			RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: `"copy"`, RemoteSize: 4},
			Extended:    map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte("/buckets/b/src/a.jpg")},
		}
	}
	objects := func() map[string][]byte {
		return map[string][]byte{"/b/src/a.jpg": []byte("data"), "/b/dst/a.jpg": []byte("data")}
	}

	t.Run("stamped, then the source goes", func(t *testing.T) {
		// the destination already holds the copy; the entry still reads the
		// source until its stamp clears the marker
		current := pending()
		filerClient := &stubFilerClient{entry: current}
		remote := &recordingRemote{objects: objects(), statETag: `"copy"`}
		if err := completeRemoteOnlyRename(filerClient, remote, "/buckets/b/dst", current, renameSource{path: "/buckets/b/src/a.jpg", loc: oldDest}, dest, ""); err != nil {
			t.Fatalf("err = %v", err)
		}
		if filerClient.updates != 1 {
			t.Errorf("updates = %d, want the stamp that clears the marker", filerClient.updates)
		}
		if len(remote.deletes) != 1 || remote.deletes[0].Path != "/b/src/a.jpg" {
			t.Errorf("deletes = %+v, want the source", remote.deletes)
		}
	})

	t.Run("a marker still in place keeps the source", func(t *testing.T) {
		// the stamp did not land: the filer still has the marker
		filerClient := &stubFilerClient{entry: pending(), updateErr: status.Error(codes.FailedPrecondition, "entry changed")}
		remote := &recordingRemote{objects: objects(), statETag: `"copy"`}
		if err := completeRemoteOnlyRename(filerClient, remote, "/buckets/b/dst", pending(), renameSource{path: "/buckets/b/src/a.jpg", loc: oldDest}, dest, ""); err == nil {
			t.Fatal("err = nil, want the event retried")
		}
		if len(remote.deletes) != 0 {
			t.Errorf("deletes = %+v, want none while the entry reads the source", remote.deletes)
		}
	})
}

// eventSource resolves a rename's source to the event's old key.
func eventSource(_ *filer_pb.Entry, source renameSource) renameSource {
	return source
}

func TestRenameOfAPendingEntryFollowsItsSource(t *testing.T) {
	// A was renamed over B and B over C, both copies failing: C reads A's
	// object through the marker, and B's key holds the old target's bytes
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}
	remoteOnly := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: `"a"`, RemoteSize: 6}
	pendingC := func() *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:        "c.jpg",
			Attributes:  &filer_pb.FuseAttributes{FileSize: 6},
			RemoteEntry: remoteOnly,
			Extended:    map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte("/buckets/b/a.jpg")},
		}
	}
	event := func(oldName, newName string) *filer_pb.SubscribeMetadataResponse {
		newEntry := pendingC()
		newEntry.Name = newName
		return &filer_pb.SubscribeMetadataResponse{
			Directory: "/buckets/b",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      &filer_pb.Entry{Name: oldName, RemoteEntry: remoteOnly},
				NewParentPath: "/buckets/b",
				NewEntry:      newEntry,
			},
		}
	}
	objects := func() map[string][]byte {
		return map[string][]byte{"/b/a.jpg": []byte("data-a"), "/b/b.jpg": []byte("old-b"), "/b/c.jpg": []byte("old-c")}
	}

	t.Run("the first rename leaves the source to the entry that moved on", func(t *testing.T) {
		remote := &recordingRemote{objects: objects()}
		filerClient := &stubFilerClient{} // nothing at b.jpg any more
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, event("a.jpg", "b.jpg")); err != nil {
			t.Fatal(err)
		}
		if len(remote.deletes) != 0 || len(remote.writes) != 0 {
			t.Errorf("deletes = %+v, writes = %+v, want neither: c.jpg still reads a.jpg", remote.deletes, remote.writes)
		}
	})

	t.Run("the second rename copies from the marker's source", func(t *testing.T) {
		current := pendingC()
		remote := &recordingRemote{objects: objects(), statETag: `"a"`}
		filerClient := &stubFilerClient{entry: current}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, event("b.jpg", "c.jpg")); err != nil {
			t.Fatal(err)
		}
		if len(remote.written) != 1 || string(remote.written[0]) != "data-a" {
			t.Errorf("written = %q, want a.jpg's content", remote.written)
		}
		if len(remote.deletes) != 1 || remote.deletes[0].Path != "/b/a.jpg" {
			t.Errorf("deletes = %+v, want the source once the stamp cleared the marker", remote.deletes)
		}
	})
}

func TestPendingRenameSourceIsReleasedOnlyWhileUnchanged(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}
	// b.jpg's copy failed after it replaced a target: it read a.jpg's object
	pendingB := func() *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:        "b.jpg",
			RemoteEntry: &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: `"a"`, RemoteSize: 6},
			Extended:    map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte("/buckets/b/a.jpg")},
		}
	}
	deleted := func() *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{OldEntry: pendingB()}}
	}
	deletedPaths := func(r *recordingRemote) (paths []string) {
		for _, d := range r.deletes {
			paths = append(paths, d.Path)
		}
		return
	}

	t.Run("deleting the pending entry releases its source", func(t *testing.T) {
		remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-a")}, statETag: `"a"`}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, deleted()); err != nil {
			t.Fatal(err)
		}
		if got := deletedPaths(remote); !slices.Contains(got, "/b/a.jpg") {
			t.Errorf("deletes = %v, want the source", got)
		}
	})

	t.Run("a source replaced since is kept", func(t *testing.T) {
		// another rename copied onto a.jpg before its entry became visible
		remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-d")}, statETag: `"d"`}
		if err := processDeleteEvent(&stubFilerClient{}, remote, mountedDir, mountLoc, deleted()); err != nil {
			t.Fatal(err)
		}
		if got := deletedPaths(remote); slices.Contains(got, "/b/a.jpg") {
			t.Errorf("deletes = %v, want the replaced source kept", got)
		}
	})

	t.Run("a destination cached since releases the source too", func(t *testing.T) {
		// c.jpg was cached before the sync reached the rename: it is no
		// longer remote-only, and a.jpg is still left over
		cached := &filer_pb.Entry{Name: "c.jpg", Content: []byte("data-a"), Attributes: &filer_pb.FuseAttributes{FileSize: 6}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: `"a"`, RemoteSize: 6}}
		remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-a"), "/b/b.jpg": []byte("old-b"), "/b/c.jpg": []byte("data-a")}, statETag: `"a"`}
		event := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{
			OldEntry: pendingB(), NewParentPath: "/buckets/b", NewEntry: cached,
		}}
		filerClient := &pathFilerClient{entries: map[string]*filer_pb.Entry{"/buckets/b/c.jpg": cached}}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, event); err != nil {
			t.Fatal(err)
		}
		if got := deletedPaths(remote); !slices.Contains(got, "/b/a.jpg") {
			t.Errorf("deletes = %v, want the pending source released", got)
		}
	})

	t.Run("a cached entry still reading the source keeps it until its upload lands", func(t *testing.T) {
		// c.jpg was cached through its marker; until the upload is stamped
		// and the marker cleared, a.jpg is what remote.uncache would fall
		// back to
		marked := func() *filer_pb.Entry {
			return &filer_pb.Entry{Name: "c.jpg", Content: []byte("data-a"), Attributes: &filer_pb.FuseAttributes{FileSize: 6},
				RemoteEntry: &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: `"a"`, RemoteSize: 6},
				Extended:    map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte("/buckets/b/a.jpg")}}
		}
		for name, writeErr := range map[string]error{"upload fails": errors.New("upload failed"), "stamp does not land": nil} {
			t.Run(name, func(t *testing.T) {
				remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-a"), "/b/b.jpg": []byte("old-b")}, statETag: `"a"`, writeErr: writeErr}
				event := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{
					OldEntry: pendingB(), NewParentPath: "/buckets/b", NewEntry: marked(),
				}}
				// the filer keeps the marker: the stub does not store updates
				filerClient := &pathFilerClient{entries: map[string]*filer_pb.Entry{"/buckets/b/c.jpg": marked()}}
				_ = processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, event)
				if got := deletedPaths(remote); slices.Contains(got, "/b/a.jpg") {
					t.Errorf("deletes = %v, want the source kept while the entry reads it", got)
				}
			})
		}
	})

	t.Run("a later rename the filer copied releases the source", func(t *testing.T) {
		// b.jpg was renamed to c.jpg and the filer copied a.jpg there at once
		copied := &filer_pb.Entry{Name: "c.jpg", Attributes: &filer_pb.FuseAttributes{FileSize: 6}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: `"a"`, RemoteSize: 6}}
		remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-a"), "/b/b.jpg": []byte("old-b"), "/b/c.jpg": []byte("data-a")}, statETag: `"a"`}
		event := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b", EventNotification: &filer_pb.EventNotification{
			OldEntry: pendingB(), NewParentPath: "/buckets/b", NewEntry: copied,
		}}
		filerClient := &pathFilerClient{entries: map[string]*filer_pb.Entry{"/buckets/b/c.jpg": copied}}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, event); err != nil {
			t.Fatal(err)
		}
		if got := deletedPaths(remote); !slices.Contains(got, "/b/a.jpg") {
			t.Errorf("deletes = %v, want the pending source released", got)
		}
	})
}

// pathFilerClient serves entries by path; a path it lacks is not found.
type pathFilerClient struct {
	stubFilerClient
	entries map[string]*filer_pb.Entry
}

func (c *pathFilerClient) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return &filer_pb.LookupDirectoryEntryResponse{Entry: c.entries[req.Directory+"/"+req.Name]}, nil
}

func (c *pathFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c)
}

func TestShouldSendToRemote(t *testing.T) {
	const mtime = 1786096669

	tests := []struct {
		name    string
		mtime   int64
		mtimeNs int32
		remote  *filer_pb.RemoteEntry
		want    bool
	}{
		{name: "no RemoteEntry", mtime: mtime, want: true},
		{name: "remote older", mtime: mtime, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime - 1}, want: true},
		{name: "remote newer", mtime: mtime, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime + 1}, want: false},
		{name: "same second, no sync stamp", mtime: mtime, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime}, want: true},
		{name: "same second, synced at the second", mtime: mtime, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime, LastLocalSyncTsNs: mtime * 1e9}, want: false},
		{name: "same second, synced after", mtime: mtime, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime, LastLocalSyncTsNs: mtime*1e9 + 1}, want: false},
		{name: "same second, rewritten after the sync", mtime: mtime, mtimeNs: 337, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime, LastLocalSyncTsNs: mtime*1e9 + 100}, want: true},
		{name: "same second, rewrite synced", mtime: mtime, mtimeNs: 337, remote: &filer_pb.RemoteEntry{RemoteMtime: mtime, LastLocalSyncTsNs: mtime*1e9 + 400}, want: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			entry := &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{Mtime: tt.mtime, MtimeNs: tt.mtimeNs}, RemoteEntry: tt.remote}
			if got := shouldSendToRemote(entry); got != tt.want {
				t.Errorf("shouldSendToRemote = %v, want %v", got, tt.want)
			}
		})
	}
}

// A metadata-only update pushed to the remote must advance the sync stamp.
// Without the restamp a same-second edit stays dirty forever and every
// following event re-sends the metadata update.
func TestMetadataOnlyUpdateRestampsSyncTs(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/"}

	replicated := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteETag: "abc", RemoteSize: 2048, RemoteMtime: 1786096669, LastLocalSyncTsNs: 1}
	oldEntry := entryWith("a.txt", replicated, chunk("3,01", "e1"))
	newEntry := entryWith("a.txt", replicated, chunk("3,01", "e1"))
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/dir",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      oldEntry,
			NewParentPath: "/buckets/b/dir",
			NewEntry:      newEntry,
		},
	}

	remote := &recordingRemote{}
	filerClient := &stubFilerClient{entry: newEntry}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
		t.Fatal(err)
	}
	if len(remote.metadataUpdates) != 1 {
		t.Fatalf("metadata updates = %+v, want 1", remote.metadataUpdates)
	}
	if len(remote.writes) != 0 {
		t.Errorf("writes = %+v, want none: the content did not change", remote.writes)
	}
	if filerClient.updates != 1 {
		t.Fatalf("stamped %d times, want 1: the entry is restamped after the metadata update", filerClient.updates)
	}
	stamp := filerClient.updated.Entry.GetRemoteEntry().GetLastLocalSyncTsNs()
	if stamp <= 1 {
		t.Errorf("LastLocalSyncTsNs = %d, want it advanced past the previous stamp", stamp)
	}
	expected := filerClient.updated.Condition.Clauses[0].ExpectedEntry
	if got := expected.GetRemoteEntry().GetLastLocalSyncTsNs(); got != 1 {
		t.Errorf("precondition stamp = %d, want the stored stamp 1 or IF_ENTRY_EQUAL rejects the write", got)
	}
	if got := replicated.GetLastLocalSyncTsNs(); got != 1 {
		t.Errorf("shared RemoteEntry stamp = %d, want 1: stamping must not mutate the caller's RemoteEntry", got)
	}
	if shouldSendToRemote(filerClient.updated.Entry) {
		t.Error("the restamped entry should read synced")
	}
}

// The droppedCopy fixtures are a small synced file under a mount: a Delta log
// entry whose remote object was written in the second of its mtime, as a quick
// sync of a small file is.
const droppedCopyMtime = 1786096669

var (
	droppedCopyDir    = "/buckets/gold/sales/_delta_log"
	droppedCopyName   = "00000000000000000007.json"
	droppedCopyMount  = &remote_pb.RemoteStorageLocation{Name: "s3", Bucket: "gold", Path: "/"}
	droppedCopyDest   = &remote_pb.RemoteStorageLocation{Name: "s3", Bucket: "gold", Path: "/sales/_delta_log/" + droppedCopyName}
	droppedCopySynced = &filer_pb.RemoteEntry{StorageName: "s3", RemoteETag: `"abc"`, RemoteSize: 1024, RemoteMtime: droppedCopyMtime, LastLocalSyncTsNs: droppedCopyMtime*1e9 + 500}
)

// droppedCopyStamp is the synced stamp with LastLocalSyncTsNs cleared, as
// remote.uncache and the eviction leave it.
func droppedCopyStamp() *filer_pb.RemoteEntry {
	stamp := proto.Clone(droppedCopySynced).(*filer_pb.RemoteEntry)
	stamp.LastLocalSyncTsNs = 0
	return stamp
}

// droppedCopyEntry is the fixture file with the given stamp and chunks, sized
// as its remote object.
func droppedCopyEntry(stamp *filer_pb.RemoteEntry, chunks ...*filer_pb.FileChunk) *filer_pb.Entry {
	entry := entryWith(droppedCopyName, stamp, chunks...)
	entry.Attributes.FileSize = uint64(droppedCopySynced.RemoteSize)
	return entry
}

func droppedCopyUpdate(oldEntry, newEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
	return &filer_pb.SubscribeMetadataResponse{
		Directory:         droppedCopyDir,
		EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry, NewParentPath: droppedCopyDir, NewEntry: newEntry},
	}
}

// TestDroppedLocalCopyIsNotUploaded: remote.uncache and the filer's eviction
// under storage pressure drop a synced entry's chunks and clear its sync
// stamp; remote.meta.sync does the same when it pulls a newer remote version.
// With the remote mtime in the entry's second, shouldSendToRemote falls back
// to the cleared stamp and reads the entry as dirty. The object at the same
// key is the entry's only content, so uploading the chunkless entry would
// replace it with a zero-byte object. The update is skipped, and the stamp
// stays cleared so remote.cache and eviction still see the entry as uncached.
func TestDroppedLocalCopyIsNotUploaded(t *testing.T) {
	// the eviction's entry, built the way uncacheRemoteEntry builds it, and
	// the event the way the filer's CreateEntry emits it
	cached := &filer.Entry{
		FullPath: util.NewFullPath(droppedCopyDir, droppedCopyName),
		Attr:     filer.Attr{Mtime: time.Unix(droppedCopyMtime, 0), Mode: 0660, FileSize: 1024},
		Chunks:   []*filer_pb.FileChunk{chunk("3,01", "e1")},
		Remote:   droppedCopySynced,
	}
	evicted := cached.ShallowClone()
	evicted.Chunks = nil
	evicted.Remote = proto.Clone(cached.Remote).(*filer_pb.RemoteEntry)
	evicted.Remote.LastLocalSyncTsNs = 0

	// remote.meta.sync found a newer object: its mtime becomes the entry's
	newer := &filer_pb.RemoteEntry{StorageName: "s3", RemoteETag: `"def"`, RemoteSize: 4096, RemoteMtime: droppedCopyMtime + 60}
	pulled := &filer_pb.Entry{Name: droppedCopyName, Attributes: &filer_pb.FuseAttributes{Mtime: droppedCopyMtime + 60, FileSize: 4096}, RemoteEntry: newer}

	tests := []struct {
		name     string
		oldEntry *filer_pb.Entry
		newEntry *filer_pb.Entry
	}{
		{name: "remote.uncache", oldEntry: droppedCopyEntry(droppedCopySynced, chunk("3,01", "e1")), newEntry: droppedCopyEntry(droppedCopyStamp())},
		{name: "eviction under storage pressure", oldEntry: cached.ToProtoEntry(), newEntry: evicted.ToProtoEntry()},
		{name: "remote.meta.sync pulls a newer version", oldEntry: entryWith(droppedCopyName, droppedCopySynced, chunk("3,01", "e1")), newEntry: pulled},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			resp := droppedCopyUpdate(tt.oldEntry, tt.newEntry)
			if !shouldSendToRemote(tt.newEntry) {
				t.Fatal("precondition: the cleared stamp in the remote mtime's second reads as dirty, the bug's trigger")
			}
			if isMetadataOnlyUpdate(resp.Directory, resp.EventNotification) {
				t.Fatal("precondition: the dropped chunks make the update a content change")
			}

			remote := &recordingRemote{}
			filerClient := &stubFilerClient{entry: tt.newEntry}
			if err := processUpdateEvent(filerClient, filerClient, "", remote, "/buckets/gold", droppedCopyMount, resp); err != nil {
				t.Fatal(err)
			}
			if len(remote.writes) != 0 {
				t.Errorf("writes = %+v, want none: the remote object is the entry's content and an upload would zero it", remote.writes)
			}
			if len(remote.deletes) != 0 || len(remote.metadataUpdates) != 0 {
				t.Errorf("deletes = %+v, metadata updates = %+v, want the remote object left alone", remote.deletes, remote.metadataUpdates)
			}
			if filerClient.updates != 0 {
				t.Errorf("stamped the entry %d times, want 0: a stamp would mark the uncached entry as cached", filerClient.updates)
			}
		})
	}

	t.Run("a metadata edit of a remote-only entry still reaches the remote", func(t *testing.T) {
		tagged := droppedCopyEntry(droppedCopyStamp())
		tagged.Extended = map[string][]byte{"X-Amz-Tagging-tier": []byte("gold")}
		resp := droppedCopyUpdate(droppedCopyEntry(droppedCopyStamp()), tagged)
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: tagged}
		if err := processUpdateEvent(filerClient, filerClient, "", remote, "/buckets/gold", droppedCopyMount, resp); err != nil {
			t.Fatal(err)
		}
		if len(remote.metadataUpdates) != 1 || len(remote.writes) != 0 {
			t.Errorf("metadata updates = %+v, writes = %+v, want one metadata update and no upload", remote.metadataUpdates, remote.writes)
		}
	})
}

// TestSameSecondRewriteIsStillUploaded: a rewrite that lands in the remote
// mtime's second holds local data, so the skip for dropped local copies does
// not apply and it is uploaded and restamped (#11715).
func TestSameSecondRewriteIsStillUploaded(t *testing.T) {
	stale := proto.Clone(droppedCopySynced).(*filer_pb.RemoteEntry)
	stale.LastLocalSyncTsNs = droppedCopyMtime*1e9 + 100
	rewrite := func(stamp *filer_pb.RemoteEntry) *filer_pb.Entry {
		entry := entryWith(droppedCopyName, stamp, chunk("4,02", "e2"))
		entry.Attributes.MtimeNs = 337
		return entry
	}

	tests := []struct {
		name     string
		oldEntry *filer_pb.Entry
		newEntry *filer_pb.Entry
	}{
		// Filer.UpdateEntry clears the stamp of a content change
		{name: "synced entry, stamp cleared by the filer", oldEntry: entryWith(droppedCopyName, droppedCopySynced, chunk("3,01", "e1")), newEntry: rewrite(droppedCopyStamp())},
		{name: "synced entry, stamp older than the rewrite", oldEntry: entryWith(droppedCopyName, stale, chunk("3,01", "e1")), newEntry: rewrite(stale)},
		{name: "uncached entry", oldEntry: entryWith(droppedCopyName, droppedCopyStamp()), newEntry: rewrite(droppedCopyStamp())},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if tt.newEntry.Attributes.Mtime != tt.newEntry.RemoteEntry.RemoteMtime {
				t.Fatal("precondition: the rewrite lands in the remote mtime's second")
			}
			remote := &recordingRemote{}
			filerClient := &stubFilerClient{entry: tt.newEntry}
			if err := processUpdateEvent(filerClient, filerClient, "", remote, "/buckets/gold", droppedCopyMount, droppedCopyUpdate(tt.oldEntry, tt.newEntry)); err != nil {
				t.Fatal(err)
			}
			if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], droppedCopyDest) {
				t.Fatalf("writes = %+v, want the rewrite uploaded to %s", remote.writes, remote_storage.FormatLocation(droppedCopyDest))
			}
			if !slices.Equal(remote.writtenChunks[0], []string{"4,02"}) {
				t.Errorf("uploaded chunks %v, want the rewrite's [4,02]", remote.writtenChunks[0])
			}
			if filerClient.updates != 1 {
				t.Errorf("stamped the entry %d times, want 1 after the upload", filerClient.updates)
			}
		})
	}
}

// TestTruncateToZeroIsUploaded: a FUSE truncate of a cached file to zero
// (truncateEntry, or SetAttr with size 0) drops the chunks and keeps the
// sized RemoteEntry, so the entry looks remote-only. Its size is no longer
// the remote object's, and the empty file has to replace the object.
func TestTruncateToZeroIsUploaded(t *testing.T) {
	truncated := func(mtime int64, mtimeNs int32) *filer_pb.Entry {
		// the filer clears the stamp of a content change
		entry := entryWith(droppedCopyName, droppedCopyStamp())
		entry.Attributes.Mtime, entry.Attributes.MtimeNs = mtime, mtimeNs
		return entry
	}
	tests := []struct {
		name     string
		newEntry *filer_pb.Entry
	}{
		{name: "in a later second", newEntry: truncated(droppedCopyMtime+5, 0)},
		{name: "in the remote mtime's second", newEntry: truncated(droppedCopyMtime, 337)},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			if !isRemoteOnly(tt.newEntry) {
				t.Fatal("precondition: the truncated entry looks remote-only")
			}
			remote := &recordingRemote{}
			filerClient := &stubFilerClient{entry: tt.newEntry}
			resp := droppedCopyUpdate(droppedCopyEntry(droppedCopySynced, chunk("3,01", "e1")), tt.newEntry)
			if err := processUpdateEvent(filerClient, filerClient, "", remote, "/buckets/gold", droppedCopyMount, resp); err != nil {
				t.Fatal(err)
			}
			if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], droppedCopyDest) {
				t.Fatalf("writes = %+v, want the empty file uploaded to %s", remote.writes, remote_storage.FormatLocation(droppedCopyDest))
			}
			if len(remote.writtenChunks[0]) != 0 {
				t.Errorf("uploaded chunks %v, want none: a zero-byte object", remote.writtenChunks[0])
			}
			if filerClient.updates != 1 {
				t.Errorf("stamped the entry %d times, want 1 after the upload", filerClient.updates)
			}
		})
	}
}

func TestCompleteRemoteOnlyRenameKeepsAReusedOldKey(t *testing.T) {
	// A was renamed to B, then D to A before the sync got to the first
	// rename: the object at A is now D's, and the only copy of it
	oldDest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/a.jpg"}
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/b.jpg"}
	current := &filer_pb.Entry{Name: "b.jpg", RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: `"a"`, RemoteSize: 6}}
	remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-d"), "/b/b.jpg": []byte("data-a")}, statETag: `"a"`}
	remote.statETags = map[string]string{"/b/a.jpg": `"d"`}
	filerClient := &stubFilerClient{entry: current}
	if err := completeRemoteOnlyRename(filerClient, remote, "/buckets/b", current, renameSource{path: "/buckets/b/a.jpg", loc: oldDest}, dest, ""); err != nil {
		t.Fatal(err)
	}
	if len(remote.deletes) != 0 {
		t.Errorf("deletes = %+v, want the reused key kept", remote.deletes)
	}
}

func TestCompleteRemoteOnlyRenameRetryUsesTheSourceStamp(t *testing.T) {
	// an earlier run copied a multipart source and stamped the entry with
	// the copy's ETag, then failed to delete the source
	oldDest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/a.jpg"}
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/b/b.jpg"}
	current := &filer_pb.Entry{Name: "b.jpg", RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: `"copy"`, RemoteSize: 6}}
	remote := &recordingRemote{objects: map[string][]byte{"/b/a.jpg": []byte("data-a"), "/b/b.jpg": []byte("data-a")},
		statETags: map[string]string{"/b/a.jpg": `"a-2"`, "/b/b.jpg": `"copy"`}}
	source := renameSource{path: "/buckets/b/a.jpg", loc: oldDest, stamp: &filer_pb.RemoteEntry{RemoteETag: `"a-2"`, RemoteSize: 6}}
	if err := completeRemoteOnlyRename(&stubFilerClient{entry: current}, remote, "/buckets/b", current, source, dest, ""); err != nil {
		t.Fatal(err)
	}
	if len(remote.deletes) != 1 || remote.deletes[0].Path != "/b/a.jpg" {
		t.Errorf("deletes = %+v, want the unchanged source deleted on the retry", remote.deletes)
	}
}

// TestMetadataUpdateRestampsTheUpdatedObject: a metadata-only update can
// rewrite the remote object itself (S3 changes Content-Encoding through an
// in-place copy, minting a new ETag and mtime). The stamp saved back to the
// filer must be the one the update produced — a stat instead could fail the
// freshness comparison on the legitimately new ETag and keep the stale
// stamp, so a later delete would keep the object.
func TestMetadataUpdateRestampsTheUpdatedObject(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/"}
	stamp := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteETag: `"orig"`, RemoteSize: 3, RemoteMtime: 100}
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/vol",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 100}, RemoteEntry: stamp},
			NewParentPath: "/buckets/b/vol",
			NewEntry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 100}, RemoteEntry: stamp,
				Extended: map[string][]byte{"Content-Encoding": []byte("gzip")}},
		},
	}
	remote := &recordingRemote{
		objects:              map[string][]byte{"/b/vol/f": []byte("old")},
		metadataUpdateResult: &filer_pb.RemoteEntry{StorageName: "gcs", RemoteETag: `"new"`, RemoteSize: 3, RemoteMtime: 200},
	}
	filerClient := &stubFilerClient{}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
		t.Fatal(err)
	}
	if len(remote.metadataUpdates) != 1 {
		t.Fatalf("metadataUpdates = %+v, want one", remote.metadataUpdates)
	}
	got := filerClient.updated.Entry.RemoteEntry
	if filerClient.updates != 1 || got.RemoteMtime != 200 || got.RemoteETag != `"new"` {
		t.Fatalf("stamped RemoteEntry = %+v, want the update's result (mtime 200, etag \"new\")", got)
	}
}

// TestMetadataUpdateKeepsTheStoredStampOnNilResult: a backend that did not
// rewrite the object reports no stamp; the entry keeps its own.
func TestMetadataUpdateKeepsTheStoredStampOnNilResult(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "gcs", Bucket: "bucket", Path: "/"}
	stamp := &filer_pb.RemoteEntry{StorageName: "gcs", RemoteETag: `"orig"`, RemoteSize: 3, RemoteMtime: 100}
	resp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b/vol",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 100}, RemoteEntry: stamp},
			NewParentPath: "/buckets/b/vol",
			NewEntry: &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{Mtime: 100}, RemoteEntry: stamp,
				Extended: map[string][]byte{"Content-Encoding": []byte("gzip")}},
		},
	}
	remote := &recordingRemote{objects: map[string][]byte{"/b/vol/f": []byte("old")}}
	filerClient := &stubFilerClient{}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp); err != nil {
		t.Fatal(err)
	}
	if filerClient.updates != 1 || filerClient.updated.Entry.RemoteEntry.RemoteMtime != 100 {
		t.Fatalf("stamped RemoteEntry = %+v, want the entry's own stamp kept (mtime 100)", filerClient.updated.Entry.RemoteEntry)
	}
}

// TestTouchedEntryIsStampedOnce: a touch, or an open with O_TRUNC of an
// empty file as lock files get, moves the mtime past RemoteMtime and leaves
// the content alone. The metadata-only update stamps the entry with the same
// RemoteEntry, and the stamp is an update event of its own, which
// shouldSendToRemote still reads as dirty because the mtime is past
// RemoteMtime. Each stamp was processed into the next one, forever. An mtime
// ahead of the sync's clock stays past every stamp it takes. A file with
// chunks: the filer logs the update's old entry with FileId set beside Fid and
// its new one with Fid alone, which is the same chunk.
func TestTouchedEntryIsStampedOnce(t *testing.T) {
	const uploaded = 1786096669
	for _, tc := range []struct {
		name   string
		mtime  int64
		chunks []*filer_pb.FileChunk
	}{
		{name: "touched", mtime: uploaded + 3600},
		{name: "touched into the future", mtime: time.Now().Add(24 * time.Hour).Unix()},
		{name: "touched, with chunks", mtime: uploaded + 1, chunks: []*filer_pb.FileChunk{{
			FileId: "11,2e4fd25a1a73", SourceFileId: "29,2627f3c98cc4", Size: 4451, ETag: "e", ModifiedTsNs: uploaded * 1e9}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const mountedDir = "/buckets"
			const dir = "/buckets/b"
			mountLoc := &remote_pb.RemoteStorageLocation{Name: "s3", Bucket: "bucket", Path: "/"}
			synced := &filer_pb.RemoteEntry{StorageName: "s3", RemoteETag: `"d41d8cd98f00b204e9800998ecf8427e"`, RemoteMtime: uploaded, LastLocalSyncTsNs: uploaded*1e9 + 500}
			before := &filer_pb.Entry{Name: "app.lock", Attributes: &filer_pb.FuseAttributes{Mtime: uploaded}, RemoteEntry: synced, CommitTsNs: uploaded * 1e9, Chunks: tc.chunks}
			touched := proto.Clone(before).(*filer_pb.Entry)
			touched.Attributes.Mtime = tc.mtime
			touched.CommitTsNs++

			remote := &recordingRemote{}
			filerClient := &stubFilerClient{}
			event := &filer_pb.SubscribeMetadataResponse{
				Directory:         dir,
				EventNotification: &filer_pb.EventNotification{OldEntry: before, NewParentPath: dir, NewEntry: touched},
			}
			stamps := 0
			for round := 0; round < 5; round++ {
				filerClient.updated = nil
				if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, event); err != nil {
					t.Fatal(err)
				}
				if filerClient.updated == nil {
					break
				}
				stamps++
				stamped := proto.Clone(filerClient.updated.Entry).(*filer_pb.Entry)
				// the filer gives every stored update a new commit timestamp
				stamped.CommitTsNs++
				if !shouldSendToRemote(stamped) {
					t.Fatal("precondition: the stamped entry still reads dirty, its mtime is past RemoteMtime")
				}
				// the filer logs the stamp as the next update of the entry
				old := proto.Clone(filerClient.updated.Condition.Clauses[0].ExpectedEntry).(*filer_pb.Entry)
				filer_pb.BeforeEntrySerialization(old.Chunks)
				filer_pb.AfterEntryDeserialization(old.Chunks)
				filer_pb.BeforeEntrySerialization(stamped.Chunks)
				event = &filer_pb.SubscribeMetadataResponse{
					Directory: dir,
					EventNotification: &filer_pb.EventNotification{
						OldEntry:      old,
						NewParentPath: dir,
						NewEntry:      stamped,
					},
				}
			}
			if stamps != 1 {
				t.Errorf("stamped the entry %d times, want 1: the touch is stamped, the stamp's own event is not", stamps)
			}
			if len(remote.writes) != 0 {
				t.Errorf("writes = %+v, want none: the content did not change", remote.writes)
			}
		})
	}
}

// TestReshapeCrossMountRename covers an update event with a path outside
// the mount. The subscription delivers a rename when either path is under
// the mount, and an update of the /etc/remote directory entry itself through
// the daemon's /etc/remote prefix; processUpdateEvent then sliced the mount
// prefix off both paths, which panics on a path shorter than the mount (seen
// on a replay: "slice bounds out of range [20:11]" on the 11-byte
// /etc/remote, every restart dying on the same event) and names a key in the
// wrong tree on a longer one.
func TestReshapeCrossMountRename(t *testing.T) {
	const mount = "/buckets/mount"
	chunked := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669, FileSize: 7}, Chunks: []*filer_pb.FileChunk{{FileId: "3,01", Size: 7}}}
	}
	event := func(oldDir, oldName, newDir, newName string, oldEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		if oldEntry == nil {
			oldEntry = chunked(oldName)
		}
		return &filer_pb.SubscribeMetadataResponse{
			Directory:         oldDir,
			TsNs:              42,
			EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry, NewParentPath: newDir, NewEntry: chunked(newName), Signatures: []int32{7}},
		}
	}

	t.Run("into the mount from a shorter path is a create of the new entry", func(t *testing.T) {
		resp := event("/plain", "in.txt", mount+"/lock", "in.txt", nil)
		got, inMount := reshapeCrossMountRename(mount, resp)
		if !inMount || !filer_pb.IsCreate(got) {
			t.Fatalf("got %+v inMount=%v, want a create", got, inMount)
		}
		if got.Directory != mount+"/lock" || got.EventNotification.NewParentPath != mount+"/lock" || got.EventNotification.NewEntry.Name != "in.txt" {
			t.Errorf("create at %s/%s (dir %s), want %s/in.txt", got.EventNotification.NewParentPath, got.EventNotification.NewEntry.Name, got.Directory, mount+"/lock")
		}
		if got.TsNs != 42 || len(got.EventNotification.Signatures) != 1 {
			t.Errorf("timestamp and signatures must carry over: %+v", got)
		}
	})

	t.Run("into the mount from a longer path outside it is a create, not a key in the wrong tree", func(t *testing.T) {
		resp := event("/buckets/other/deeper/tree", "x.txt", mount, "x.txt", nil)
		got, inMount := reshapeCrossMountRename(mount, resp)
		if !inMount || !filer_pb.IsCreate(got) || got.EventNotification.NewParentPath != mount {
			t.Fatalf("got %+v inMount=%v, want a create under %s", got, inMount, mount)
		}
	})

	t.Run("out of the mount is a delete of the old entry", func(t *testing.T) {
		resp := event(mount+"/lock", "out.txt", "/plain", "out.txt", nil)
		got, inMount := reshapeCrossMountRename(mount, resp)
		if !inMount || !filer_pb.IsDelete(got) {
			t.Fatalf("got %+v inMount=%v, want a delete", got, inMount)
		}
		if got.Directory != mount+"/lock" || got.EventNotification.OldEntry.Name != "out.txt" {
			t.Errorf("delete of %s/%s, want %s/out.txt", got.Directory, got.EventNotification.OldEntry.Name, mount+"/lock")
		}
	})

	t.Run("out of the mount keeps the object of a remote-only entry", func(t *testing.T) {
		remoteOnly := &filer_pb.Entry{Name: "out.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669, FileSize: 7}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "b2", RemoteSize: 7, RemoteMtime: 1786096669}}
		resp := event(mount+"/lock", "out.txt", "/plain", "out.txt", remoteOnly)
		if got, inMount := reshapeCrossMountRename(mount, resp); inMount || got != nil {
			t.Fatalf("got %+v inMount=%v, want the event dropped", got, inMount)
		}
	})

	t.Run("both paths inside is the update itself", func(t *testing.T) {
		resp := event(mount+"/a", "x.txt", mount+"/b", "y.txt", nil)
		if got, inMount := reshapeCrossMountRename(mount, resp); !inMount || got != resp {
			t.Fatalf("got %+v inMount=%v, want the same event", got, inMount)
		}
	})

	t.Run("an update of the /etc/remote directory entry itself is not the mount's event", func(t *testing.T) {
		dirEntry := &filer_pb.Entry{Name: "remote", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
		resp := &filer_pb.SubscribeMetadataResponse{
			Directory:         "/etc",
			EventNotification: &filer_pb.EventNotification{OldEntry: dirEntry, NewParentPath: "/etc", NewEntry: dirEntry},
		}
		if got, inMount := reshapeCrossMountRename("/buckets/c4x-storage", resp); inMount || got != nil {
			t.Fatalf("got %+v inMount=%v, want the event dropped", got, inMount)
		}
	})

	t.Run("neither path inside is not the mount's event", func(t *testing.T) {
		resp := event("/plain", "x.txt", "/buckets/mounted-not", "x.txt", nil)
		if got, inMount := reshapeCrossMountRename(mount, resp); inMount || got != nil {
			t.Fatalf("got %+v inMount=%v, want the event dropped", got, inMount)
		}
	})

	t.Run("a trailing slash on the mount flag changes nothing", func(t *testing.T) {
		resp := event("/plain", "in.txt", mount, "in.txt", nil)
		if got, inMount := reshapeCrossMountRename(mount+"/", resp); !inMount || !filer_pb.IsCreate(got) {
			t.Fatalf("got %+v inMount=%v, want a create", got, inMount)
		}
	})
}

// TestRenameIntoMountUploadsDespiteTheOldStamp covers a file synced at a path
// under the mount, renamed out (which deleted its remote object), and renamed
// back in: the entry still carries the RemoteEntry the first sync stamped, so
// shouldSendToRemote would skip the create the reshape made, leaving the new
// key without an object. A reshaped create must send unconditionally.
func TestRenameIntoMountUploadsDespiteTheOldStamp(t *testing.T) {
	const mountedDir = "/buckets/mount"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}

	stamp := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 7, RemoteMtime: 1786096669, LastLocalSyncTsNs: 1786096669*1e9 + 1}
	newEntry := &filer_pb.Entry{
		Name:        "back.txt",
		Content:     []byte("payload"),
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669},
		RemoteEntry: stamp,
	}
	resp, inMount := reshapeCrossMountRename(mountedDir, &filer_pb.SubscribeMetadataResponse{
		Directory: "/plain",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "back.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}, RemoteEntry: stamp},
			NewParentPath: mountedDir + "/lock",
			NewEntry:      newEntry,
		},
	})
	if !inMount || !filer_pb.IsCreate(resp) {
		t.Fatalf("reshape = %+v inMount=%v, want a create", resp, inMount)
	}
	if shouldSendToRemote(resp.EventNotification.NewEntry) {
		t.Fatal("precondition: the stamp the rename carried should fail shouldSendToRemote")
	}

	remote := &recordingRemote{}
	filerClient := &stubFilerClient{entry: newEntry}
	if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp, true, "/plain/back.txt"); err != nil {
		t.Fatal(err)
	}
	wantWrite := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/lock/back.txt"}
	if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) {
		t.Fatalf("writes = %+v, want the new key %s written", remote.writes, remote_storage.FormatLocation(wantWrite))
	}

	// a plain create keeps trusting the stamp
	remote = &recordingRemote{}
	if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp, false, ""); err != nil {
		t.Fatal(err)
	}
	if len(remote.writes) != 0 {
		t.Errorf("writes = %+v, want the stamped create skipped", remote.writes)
	}
}

// TestRenameIntoMountWritesAnEmptyFile: a rename into the mount is reshaped
// to a create with mustSend, and an empty entry has no data for the HasData
// gate; the new key still takes a zero-byte object. A remote-only entry holds
// nothing local to send and is skipped as before.
func TestRenameIntoMountWritesAnEmptyFile(t *testing.T) {
	const mountedDir = "/buckets/mount"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}
	renameIn := func(entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		resp, inMount := reshapeCrossMountRename(mountedDir, &filer_pb.SubscribeMetadataResponse{
			Directory:         "/plain",
			EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewParentPath: mountedDir + "/lock", NewEntry: entry},
		})
		if !inMount || !filer_pb.IsCreate(resp) {
			t.Fatalf("reshape = %+v inMount=%v, want a create", resp, inMount)
		}
		return resp
	}
	wantWrite := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/lock/empty.txt"}

	t.Run("an empty entry writes a zero-byte object", func(t *testing.T) {
		entry := &filer_pb.Entry{Name: "empty.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
		if filer.HasData(entry) {
			t.Fatal("precondition: an empty entry carries no data")
		}
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: entry}
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn(entry), true, "/plain/empty.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) {
			t.Errorf("writes = %+v, want the new key %s written", remote.writes, remote_storage.FormatLocation(wantWrite))
		}
	})

	t.Run("a remote-only entry still skips", func(t *testing.T) {
		stamp := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 7, RemoteMtime: 1786096669, LastLocalSyncTsNs: 1786096669*1e9 + 1}
		entry := &filer_pb.Entry{Name: "empty.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669, FileSize: 7}, RemoteEntry: stamp}
		if !isRemoteOnly(entry) {
			t.Fatal("precondition: the entry should be remote-only")
		}
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: entry}
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn(entry), true, "/plain/empty.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none for a remote-only entry", remote.writes)
		}
	})

	// a stamped entry truncated to zero is not remote-only content: its stamp
	// describes bytes the file no longer holds, so the new key takes a
	// zero-byte object
	t.Run("a truncated stamped entry writes a zero-byte object", func(t *testing.T) {
		stamp := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 7, RemoteMtime: 1786096669, LastLocalSyncTsNs: 1786096669*1e9 + 1}
		entry := &filer_pb.Entry{Name: "empty.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}, RemoteEntry: stamp}
		if !isRemoteOnly(entry) || isDroppedLocalCopy(entry) {
			t.Fatal("precondition: a truncated stamped entry reports remote-only but is not a dropped copy")
		}
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: entry}
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn(entry), true, "/plain/empty.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], wantWrite) {
			t.Errorf("writes = %+v, want the new key %s written", remote.writes, remote_storage.FormatLocation(wantWrite))
		}
	})

	// an ordinary create of an empty entry is unchanged: no object
	t.Run("a plain empty create still writes nothing", func(t *testing.T) {
		entry := &filer_pb.Entry{Name: "empty.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{entry: entry}
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn(entry), false, ""); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want the empty create skipped", remote.writes)
		}
	})
}

// TestCreateOfAnEmptyFile: an S3 or HTTP upload of no bytes is a whole object
// and reaches the remote. A create that the data still has to follow, as a
// mount's, does not.
func TestCreateOfAnEmptyFile(t *testing.T) {
	const mountedDir = "/buckets/mount"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/"}
	emptyMd5 := util.Md5(nil)
	for name, tc := range map[string]struct {
		md5      []byte
		extended map[string][]byte
		stamp    *filer_pb.RemoteEntry
		want     int
	}{
		"S3 or HTTP upload":      {md5: emptyMd5, want: 1},
		"empty multipart upload": {extended: map[string][]byte{s3_constants.ExtETagKey: []byte("d41d8cd98f00b204e9800998ecf8427e-1")}, want: 1},
		"mount create":           {want: 0},
		"imported from remote":   {md5: emptyMd5, stamp: &filer_pb.RemoteEntry{StorageName: "b2", RemoteMtime: 1786096669}, want: 0},
	} {
		t.Run(name, func(t *testing.T) {
			entry := &filer_pb.Entry{
				Name:        "_SUCCESS",
				Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669, Md5: tc.md5},
				Extended:    tc.extended,
				RemoteEntry: tc.stamp,
			}
			remote := &recordingRemote{}
			filerClient := &stubFilerClient{entry: entry}
			resp := &filer_pb.SubscribeMetadataResponse{
				Directory:         mountedDir,
				EventNotification: &filer_pb.EventNotification{NewEntry: entry, NewParentPath: mountedDir},
			}
			if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp, false, ""); err != nil {
				t.Fatal(err)
			}
			if len(remote.writes) != tc.want {
				t.Errorf("writes = %+v, want %d", remote.writes, tc.want)
			}
		})
	}
}

// TestSupersededRenameInRecoversTheCurrentEntry covers a rename into the
// mount whose create event the sync reaches only after remote.uncache dropped
// the moved file's chunks: the upload is superseded, and skipping it leaves
// the destination object missing once the source side's delete runs.
func TestSupersededRenameInRecoversTheCurrentEntry(t *testing.T) {
	const mountedDir = "/buckets/mount"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/mnt"}
	srcMountLoc := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/plain-remote"}

	stamp := &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "abc", RemoteSize: 4, RemoteMtime: 1786096669, LastLocalSyncTsNs: 1786096669*1e9 + 1}
	// the entry as the rename logged it: local chunks plus the stamp earned
	// under the source mount
	eventEntry := &filer_pb.Entry{
		Name:        "a.txt",
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669, FileSize: 4},
		Chunks:      []*filer_pb.FileChunk{{FileId: "1,01111111", Size: 4}},
		RemoteEntry: stamp,
	}
	// the entry as remote.uncache left it: the chunks are gone and the stamp
	// still describes the source mount's object
	uncached := &filer_pb.Entry{
		Name:        "a.txt",
		Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669, FileSize: 4},
		RemoteEntry: stamp,
	}
	mappingContent, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{
		mountedDir: mountLoc,
		"/plain":   srcMountLoc,
	}})
	if err != nil {
		t.Fatal(err)
	}
	mappingEntry := &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: mappingContent}
	renameIn := &filer_pb.SubscribeMetadataResponse{
		Directory:         mountedDir + "/lock",
		EventNotification: &filer_pb.EventNotification{NewParentPath: mountedDir + "/lock", NewEntry: eventEntry},
	}
	dest := &remote_pb.RemoteStorageLocation{Name: "b2", Bucket: "bucket", Path: "/mnt/lock/a.txt"}

	newFilerClient := func(entry *filer_pb.Entry) *stubFilerClient {
		return &stubFilerClient{entries: map[string]*filer_pb.Entry{
			mountedDir + "/lock/a.txt":                                       proto.Clone(entry).(*filer_pb.Entry),
			filer.DirectoryEtcRemote + "/" + filer.REMOTE_STORAGE_MOUNT_FILE: mappingEntry,
		}}
	}

	t.Run("uncached meanwhile: the source object is copied and the entry stamped", func(t *testing.T) {
		remote := &recordingRemote{objects: map[string][]byte{"/plain-remote/a.txt": []byte("data")}}
		filerClient := newFilerClient(uncached)
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn, true, "/plain/a.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], dest) {
			t.Fatalf("writes = %+v, want the source copied to %s", remote.writes, remote_storage.FormatLocation(dest))
		}
		if string(remote.written[0]) != "data" {
			t.Errorf("written = %q, want the source object's bytes", remote.written[0])
		}
		if filerClient.updates != 1 {
			t.Errorf("updates = %d, want the entry stamped with the copy", filerClient.updates)
		}
	})

	t.Run("the destination already holds it: only a stamp", func(t *testing.T) {
		remote := &recordingRemote{objects: map[string][]byte{"/mnt/lock/a.txt": []byte("data")}, statETags: map[string]string{"/mnt/lock/a.txt": "abc"}}
		filerClient := newFilerClient(uncached)
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn, true, "/plain/a.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want none once the destination holds the content", remote.writes)
		}
		if filerClient.updates != 1 {
			t.Errorf("updates = %d, want the entry stamped", filerClient.updates)
		}
	})

	t.Run("an empty file renamed in from no mount, replaced by an import: only a stamp", func(t *testing.T) {
		empty := &filer_pb.Entry{Name: "a.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669}}
		imported := &filer_pb.Entry{
			Name:        "a.txt",
			Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096700, FileSize: 4},
			RemoteEntry: &filer_pb.RemoteEntry{StorageName: "b2", RemoteETag: "def", RemoteSize: 4, RemoteMtime: 1786096700},
		}
		remote := &recordingRemote{objects: map[string][]byte{"/mnt/lock/a.txt": []byte("data")}, statETags: map[string]string{"/mnt/lock/a.txt": "def"}}
		filerClient := newFilerClient(imported)
		resp := &filer_pb.SubscribeMetadataResponse{
			Directory:         mountedDir + "/lock",
			EventNotification: &filer_pb.EventNotification{NewParentPath: mountedDir + "/lock", NewEntry: empty},
		}
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, resp, true, "/unmounted/a.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want the imported object left alone", remote.writes)
		}
	})

	t.Run("no object on either side: the event fails", func(t *testing.T) {
		remote := &recordingRemote{objects: map[string][]byte{}}
		filerClient := newFilerClient(uncached)
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn, true, "/plain/a.txt"); err == nil {
			t.Fatal("want the event to fail and hold the offset")
		}
	})

	t.Run("a pending marker under the mount names the source", func(t *testing.T) {
		marked := proto.Clone(uncached).(*filer_pb.Entry)
		marked.Extended = map[string][]byte{filer.ExtRemoteRenameSourceKey: []byte(mountedDir + "/lock/old.txt")}
		remote := &recordingRemote{objects: map[string][]byte{"/mnt/lock/old.txt": []byte("data")}}
		filerClient := newFilerClient(marked)
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn, true, "/plain/a.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 1 || !proto.Equal(remote.writes[0], dest) {
			t.Fatalf("writes = %+v, want the marked source copied to %s", remote.writes, remote_storage.FormatLocation(dest))
		}
	})

	t.Run("rewritten since: the superseding event uploads", func(t *testing.T) {
		rewritten := &filer_pb.Entry{
			Name:        "a.txt",
			Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096700, FileSize: 4},
			Chunks:      []*filer_pb.FileChunk{{FileId: "2,02222222", Size: 4}},
			RemoteEntry: stamp,
		}
		remote := &recordingRemote{}
		filerClient := newFilerClient(rewritten)
		if err := processCreateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, renameIn, true, "/plain/a.txt"); err != nil {
			t.Fatal(err)
		}
		if len(remote.writes) != 0 {
			t.Errorf("writes = %+v, want the rewrite's own event to upload", remote.writes)
		}
	})
}

func TestIsSystemPath(t *testing.T) {
	tests := []struct {
		dir      string
		name     string
		expected bool
	}{
		{dir: "/buckets", name: ".system", expected: true},
		{dir: "/buckets/.system", name: "owners", expected: true},
		{dir: "/buckets/.system/owners", name: "alice", expected: true},
		{dir: "/buckets/.system/owners/alice", name: "mybucket", expected: true},
		{dir: "/", name: ".system", expected: true},
		{dir: "/.system", name: "config", expected: true},
		{dir: "/custom-mount", name: ".system", expected: true},
		{dir: "/custom-mount/.system/owners", name: "alice", expected: true},
		// Bucket contents should not match
		{dir: "/buckets/mybucket", name: "file.txt", expected: false},
		{dir: "/buckets/mybucket", name: ".system", expected: false},
		{dir: "/buckets/mybucket/.system", name: "data", expected: false},
		{dir: "/buckets", name: ".system-other", expected: false},
		{dir: "/buckets/.system-other", name: "sub", expected: false},
	}

	for _, tt := range tests {
		t.Run(fmt.Sprintf("%s/%s", tt.dir, tt.name), func(t *testing.T) {
			got := isSystemPath(tt.dir, tt.name)
			if got != tt.expected {
				t.Errorf("isSystemPath(%q, %q) = %v, want %v", tt.dir, tt.name, got, tt.expected)
			}
		})
	}
}

func TestRemoteSyncSkipsSystemFolder(t *testing.T) {
	const mountedDir = "/buckets"
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "azure", Bucket: "project-storage", Path: "/"}

	// Test update event on /buckets/.system/owners/... is skipped
	updateResp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/.system/owners/structify-api",
		EventNotification: &filer_pb.EventNotification{
			OldEntry:      &filer_pb.Entry{Name: "structify-copy-canary"},
			NewParentPath: "/buckets/.system/owners/structify-api",
			NewEntry:      &filer_pb.Entry{Name: "structify-copy-canary"},
		},
	}
	remote := &recordingRemote{}
	filerClient := &stubFilerClient{}
	if err := processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, updateResp); err != nil {
		t.Fatalf("processUpdateEvent failed: %v", err)
	}
	if len(remote.writes) != 0 || len(remote.metadataUpdates) != 0 {
		t.Fatalf("expected 0 remote writes or metadata updates for system path, got %d writes and %d metadata updates",
			len(remote.writes), len(remote.metadataUpdates))
	}

	// Test delete event on /buckets/.system/owners/... is skipped
	deleteResp := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/.system/owners/structify-api",
		EventNotification: &filer_pb.EventNotification{
			OldEntry: &filer_pb.Entry{Name: "structify-copy-canary"},
		},
	}
	if err := processDeleteEvent(filerClient, remote, mountedDir, mountLoc, deleteResp); err != nil {
		t.Fatalf("processDeleteEvent failed: %v", err)
	}
	if len(remote.deletes) != 0 {
		t.Fatalf("expected 0 remote deletes for system path, got %d deletes", len(remote.deletes))
	}
}

// TestSyncDeleteMarkerKeepsALockedVersion: every version uploads to the
// object's key, so deleting that object for a delete marker can remove the
// only remote copy of a version under legal hold or retention.
func TestSyncDeleteMarkerKeepsALockedVersion(t *testing.T) {
	const versionsDir = "/buckets/b/held.bin.versions"
	dest := &remote_pb.RemoteStorageLocation{Name: "azure", Bucket: "b", Path: "/held.bin"}
	marker := &filer_pb.Entry{
		Name:       "v_marker",
		Attributes: &filer_pb.FuseAttributes{Mtime: 1786096669},
		Extended:   map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")},
	}
	future := []byte(fmt.Sprint(time.Now().Add(time.Hour).Unix()))
	past := []byte(fmt.Sprint(time.Now().Add(-time.Hour).Unix()))
	for _, tc := range []struct {
		name       string
		lock       map[string][]byte
		wantDelete bool
	}{
		{"legal hold", map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}, false},
		{"retention", map[string][]byte{s3_constants.ExtObjectLockModeKey: []byte(s3_constants.RetentionModeGovernance), s3_constants.ExtRetentionUntilDateKey: future}, false},
		{"released hold", map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOff)}, true},
		{"expired retention", map[string][]byte{s3_constants.ExtObjectLockModeKey: []byte(s3_constants.RetentionModeCompliance), s3_constants.ExtRetentionUntilDateKey: past}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerClient := &stubFilerClient{entries: map[string]*filer_pb.Entry{
				versionsDir + "/v_old":    {Name: "v_old", Attributes: &filer_pb.FuseAttributes{FileSize: 8192}, Extended: tc.lock},
				versionsDir + "/v_new":    {Name: "v_new", Attributes: &filer_pb.FuseAttributes{FileSize: 16384}},
				versionsDir + "/v_marker": marker,
			}}
			remote := &recordingRemote{}
			message := &filer_pb.EventNotification{NewParentPath: versionsDir, NewEntry: marker}
			if err := syncDeleteMarker(remote, filerClient, message, dest); err != nil {
				t.Fatalf("err = %v", err)
			}
			if deleted := len(remote.deletes) == 1; deleted != tc.wantDelete || len(remote.deletes) > 1 {
				t.Errorf("deletes = %+v, want deleted=%v", remote.deletes, tc.wantDelete)
			}
			if stamped := filerClient.updates == 1; stamped != tc.wantDelete || filerClient.updates > 1 {
				t.Errorf("stamped %d times, want the marker stamped only once deleted (a kept one is retried)", filerClient.updates)
			}
		})
	}

	t.Run("listing failure", func(t *testing.T) {
		remote := &recordingRemote{}
		filerClient := &stubFilerClient{err: status.Error(codes.Unavailable, "filer is shutting down")}
		message := &filer_pb.EventNotification{NewParentPath: versionsDir, NewEntry: marker}
		if err := syncDeleteMarker(remote, filerClient, message, dest); err == nil {
			t.Fatal("err = nil, want the listing failure")
		}
		if len(remote.deletes) != 0 || filerClient.updates != 0 {
			t.Errorf("deletes = %+v, stamps = %d; want neither before the lock check answers", remote.deletes, filerClient.updates)
		}
	})
}

// TestKeptDeleteMarkerRetriesWhenTheLockIsReleased: a delete marker kept for a
// locked version is deleted once an update or delete of a version that held
// the lock leaves no lock on the key.
func TestKeptDeleteMarkerRetriesWhenTheLockIsReleased(t *testing.T) {
	const (
		mountedDir  = "/buckets/b"
		versionsDir = "/buckets/b/held.bin.versions"
	)
	mountLoc := &remote_pb.RemoteStorageLocation{Name: "azure", Bucket: "b", Path: "/"}
	held := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
	released := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOff)}
	expired := map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeGovernance),
		s3_constants.ExtRetentionUntilDateKey: []byte(fmt.Sprint(time.Now().Add(-time.Hour).Unix())),
	}
	version := versionEntry
	marker := func(stamp *filer_pb.RemoteEntry) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:        "v_marker",
			Attributes:  &filer_pb.FuseAttributes{Mtime: 1786096669},
			Extended:    map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")},
			RemoteEntry: stamp,
		}
	}
	latest := func(isMarker string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "held.bin.versions", IsDirectory: true, Extended: map[string][]byte{
			s3_constants.ExtLatestVersionFileNameKey:    []byte("v_marker"),
			s3_constants.ExtLatestVersionIsDeleteMarker: []byte(isMarker),
		}}
	}
	update := func(oldEntry, newEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: versionsDir, EventNotification: &filer_pb.EventNotification{
			OldEntry: oldEntry, NewEntry: newEntry, NewParentPath: versionsDir,
		}}
	}
	remove := func(oldEntry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: versionsDir, EventNotification: &filer_pb.EventNotification{OldEntry: oldEntry}}
	}

	for _, tc := range []struct {
		name       string
		entries    map[string]*filer_pb.Entry
		event      *filer_pb.SubscribeMetadataResponse
		wantDelete bool
	}{
		{
			name: "hold released",
			entries: map[string]*filer_pb.Entry{
				mountedDir + "/held.bin.versions": latest("true"),
				versionsDir + "/v_old":            version("v_old", released),
				versionsDir + "/v_marker":         marker(nil),
			},
			event:      update(version("v_old", held), version("v_old", released)),
			wantDelete: true,
		},
		{
			name: "expired version deleted",
			entries: map[string]*filer_pb.Entry{
				mountedDir + "/held.bin.versions": latest("true"),
				versionsDir + "/v_marker":         marker(nil),
			},
			event:      remove(version("v_old", expired)),
			wantDelete: true,
		},
		{
			name: "another version still held",
			entries: map[string]*filer_pb.Entry{
				mountedDir + "/held.bin.versions": latest("true"),
				versionsDir + "/v_old":            version("v_old", released),
				versionsDir + "/v_other":          version("v_other", held),
				versionsDir + "/v_marker":         marker(nil),
			},
			event: update(version("v_old", held), version("v_old", released)),
		},
		{
			name: "marker already synced",
			entries: map[string]*filer_pb.Entry{
				mountedDir + "/held.bin.versions": latest("true"),
				versionsDir + "/v_old":            version("v_old", released),
				versionsDir + "/v_marker":         marker(&filer_pb.RemoteEntry{StorageName: "azure"}),
			},
			event: update(version("v_old", held), version("v_old", released)),
		},
		{
			name: "a newer version is latest",
			entries: map[string]*filer_pb.Entry{
				mountedDir + "/held.bin.versions": latest("false"),
				versionsDir + "/v_old":            version("v_old", released),
				versionsDir + "/v_marker":         marker(nil),
			},
			event: update(version("v_old", held), version("v_old", released)),
		},
		{
			name: "unlocked version updated",
			entries: map[string]*filer_pb.Entry{
				mountedDir + "/held.bin.versions": latest("true"),
				versionsDir + "/v_old":            version("v_old", nil),
				versionsDir + "/v_marker":         marker(nil),
			},
			event: update(version("v_old", nil), version("v_old", map[string][]byte{s3_constants.ExtNoncurrentSinceNsKey: []byte("1")})),
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerClient := &stubFilerClient{entries: tc.entries}
			remote := &recordingRemote{}
			var err error
			if tc.event.EventNotification.NewEntry != nil {
				err = processUpdateEvent(filerClient, filerClient, "", remote, mountedDir, mountLoc, tc.event)
			} else {
				err = processDeleteEvent(filerClient, remote, mountedDir, mountLoc, tc.event)
			}
			if err != nil {
				t.Fatalf("err = %v", err)
			}
			if tc.wantDelete {
				if len(remote.deletes) != 1 || remote.deletes[0].Path != "/held.bin" {
					t.Errorf("deletes = %+v, want /held.bin", remote.deletes)
				}
				if filerClient.updates != 1 || filerClient.updated.GetEntry().GetName() != "v_marker" {
					t.Errorf("stamps = %d (%v), want the marker stamped", filerClient.updates, filerClient.updated)
				}
			} else if len(remote.deletes) != 0 || filerClient.updates != 0 {
				t.Errorf("deletes = %+v, stamps = %d; want neither", remote.deletes, filerClient.updates)
			}
		})
	}
}

func mountTableEvent(t *testing.T, tsNs int64, old, new map[string]*remote_pb.RemoteStorageLocation) *filer_pb.SubscribeMetadataResponse {
	t.Helper()
	tableEntry := func(mappings map[string]*remote_pb.RemoteStorageLocation) *filer_pb.Entry {
		if mappings == nil {
			return nil
		}
		content, err := proto.Marshal(&remote_pb.RemoteStorageMapping{Mappings: mappings})
		if err != nil {
			t.Fatal(err)
		}
		return &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE, Content: content}
	}
	message := &filer_pb.EventNotification{OldEntry: tableEntry(old), NewEntry: tableEntry(new)}
	if message.NewEntry != nil {
		message.NewParentPath = filer.DirectoryEtcRemote
	}
	return &filer_pb.SubscribeMetadataResponse{Directory: filer.DirectoryEtcRemote, TsNs: tsNs, EventNotification: message}
}

func renamedTable(resp *filer_pb.SubscribeMetadataResponse, newParent, newName string) *filer_pb.SubscribeMetadataResponse {
	resp.EventNotification.NewParentPath = newParent
	resp.EventNotification.NewEntry.Name = newName
	return resp
}

func TestMountTableEnds(t *testing.T) {
	mountedDir := "/buckets/b"
	loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "b", Path: "/"}
	elsewhere := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "other", Path: "/"}
	other := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "c", Path: "/"}
	otherRemote := &remote_pb.RemoteStorageLocation{Name: "r2", Bucket: "b", Path: "/"}
	mapped := map[string]*remote_pb.RemoteStorageLocation{mountedDir: loc}
	mappedWithOther := map[string]*remote_pb.RemoteStorageLocation{mountedDir: loc, "/buckets/c": other}

	tests := []struct {
		name      string
		resp      *filer_pb.SubscribeMetadataResponse
		wantEnded bool
		wantMoved *remote_pb.RemoteStorageLocation
	}{
		{"another mount added", mountTableEvent(t, 1, mapped, mappedWithOther), false, nil},
		{"unmounted", mountTableEvent(t, 1, mappedWithOther, map[string]*remote_pb.RemoteStorageLocation{"/buckets/c": other}), true, nil},
		{"mounted elsewhere", mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{mountedDir: elsewhere}), true, elsewhere},
		{"table deleted", mountTableEvent(t, 1, mapped, nil), true, nil},
		{"mounted on another remote", mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{mountedDir: otherRemote}), true, otherRemote},
		{"remounted here from another remote", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{mountedDir: otherRemote}, mapped), false, nil},
		{"replayed version from before the mount", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{"/buckets/c": other}, map[string]*remote_pb.RemoteStorageLocation{}), false, nil},
		{"replayed creation of the table", mountTableEvent(t, 1, nil, map[string]*remote_pb.RemoteStorageLocation{"/buckets/c": other}), false, nil},
		{"replayed deletion of the table", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{"/buckets/c": other}, nil), false, nil},
		{"the mount itself", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{"/buckets/c": other}, mappedWithOther), false, nil},
		{"replayed mount elsewhere", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{}, map[string]*remote_pb.RemoteStorageLocation{mountedDir: elsewhere}), true, elsewhere},
		{"replayed unmount from elsewhere: its purge follows", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{mountedDir: elsewhere}, map[string]*remote_pb.RemoteStorageLocation{}), true, nil},
		{"remounted here from elsewhere", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{mountedDir: elsewhere}, mapped), false, nil},
		{"table renamed away", renamedTable(mountTableEvent(t, 1, mapped, mapped), filer.DirectoryEtcRemote, filer.REMOTE_STORAGE_MOUNT_FILE+".bak"), true, nil},
		{"table moved out of the directory", renamedTable(mountTableEvent(t, 1, mapped, mapped), "/etc", filer.REMOTE_STORAGE_MOUNT_FILE), true, nil},
		{"a table-named file in a subdirectory", renamedTable(mountTableEvent(t, 1, nil, map[string]*remote_pb.RemoteStorageLocation{}), filer.DirectoryEtcRemote+"/old", filer.REMOTE_STORAGE_MOUNT_FILE), false, nil},
		{"remote conf updated", &filer_pb.SubscribeMetadataResponse{Directory: filer.DirectoryEtcRemote, EventNotification: &filer_pb.EventNotification{
			NewParentPath: filer.DirectoryEtcRemote, NewEntry: &filer_pb.Entry{Name: "r" + filer.REMOTE_STORAGE_CONF_SUFFIX}}}, false, nil},
		{"file under the mount", &filer_pb.SubscribeMetadataResponse{Directory: mountedDir, EventNotification: &filer_pb.EventNotification{
			NewParentPath: mountedDir, NewEntry: &filer_pb.Entry{Name: filer.REMOTE_STORAGE_MOUNT_FILE}}}, false, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ended, moved, err := mountTableEnds(mountedDir, mountedDir, loc, tt.resp)
			if err != nil {
				t.Fatal(err)
			}
			if ended != tt.wantEnded || !proto.Equal(moved, tt.wantMoved) {
				t.Errorf("mountTableEnds = %v, %v; want %v, %v", ended, moved, tt.wantEnded, tt.wantMoved)
			}
		})
	}

	t.Run("unreadable table", func(t *testing.T) {
		resp := mountTableEvent(t, 1, mapped, mapped)
		resp.EventNotification.NewEntry.Content = []byte{0xff, 0xff, 0xff}
		if _, _, err := mountTableEnds(mountedDir, mountedDir, loc, resp); err == nil {
			t.Error("want an error for a table that does not unmarshal")
		}
	})

	t.Run("a replaced version it cannot read counts as covering", func(t *testing.T) {
		unreadable := mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{})
		unreadable.EventNotification.OldEntry.Content = []byte{0xff, 0xff, 0xff}
		renamedOver := mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{})
		renamedOver.EventNotification.OldEntry.Name = filer.REMOTE_STORAGE_MOUNT_FILE + ".new"
		for _, resp := range []*filer_pb.SubscribeMetadataResponse{unreadable, renamedOver} {
			if ended, _, err := mountTableEnds(mountedDir, mountedDir, loc, resp); err != nil || !ended {
				t.Errorf("mountTableEnds(%s) = %v, %v; want the mount ended", resp.EventNotification.OldEntry.Name, ended, err)
			}
		}
	})
}

func TestMountTableEndsBelowAMount(t *testing.T) {
	dir, mountKey := "/buckets/b/sub", "/buckets/b"
	loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "b", Path: "/"}
	nested := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "nested", Path: "/"}
	other := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "c", Path: "/"}
	mapped := map[string]*remote_pb.RemoteStorageLocation{mountKey: loc}

	tests := []struct {
		name      string
		resp      *filer_pb.SubscribeMetadataResponse
		wantEnded bool
		wantMoved *remote_pb.RemoteStorageLocation
	}{
		{"another mount added", mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{mountKey: loc, "/buckets/c": other}), false, nil},
		{"the parent unmounted", mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{}), true, nil},
		{"the directory mounted itself", mountTableEvent(t, 1, mapped, map[string]*remote_pb.RemoteStorageLocation{mountKey: loc, dir: nested}), true, nested},
		{"replayed nested unmount from before", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{mountKey: loc, dir: nested}, mapped), false, nil},
		{"replayed version from before the mount", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{}, map[string]*remote_pb.RemoteStorageLocation{"/buckets/c": other}), false, nil},
		{"replayed unmount of an earlier parent mount", mountTableEvent(t, 1, map[string]*remote_pb.RemoteStorageLocation{mountKey: other}, map[string]*remote_pb.RemoteStorageLocation{}), true, nil},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ended, moved, err := mountTableEnds(dir, mountKey, loc, tt.resp)
			if err != nil {
				t.Fatal(err)
			}
			if ended != tt.wantEnded || !proto.Equal(moved, tt.wantMoved) {
				t.Errorf("mountTableEnds = %v, %v; want %v, %v", ended, moved, tt.wantEnded, tt.wantMoved)
			}
		})
	}
}

func TestDirRemoteLocationBelowAMount(t *testing.T) {
	tests := []struct {
		name, mountKey, dir, mountPath, want string
	}{
		{"the mount itself", "/buckets/b", "/buckets/b", "/", "/x.txt"},
		{"the mount with a trailing slash", "/buckets/b", "/buckets/b/", "/", "/x.txt"},
		{"a directory below the mount", "/buckets/b", "/buckets/b/sub", "/", "/sub/x.txt"},
		{"a directory below a mount at a remote prefix", "/buckets/b", "/buckets/b/sub/deeper", "/prefix", "/prefix/sub/deeper/x.txt"},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			mountLoc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "rb", Path: tt.mountPath}
			dirLoc := dirRemoteLocation(tt.mountKey, tt.dir, mountLoc)
			got := toRemoteStorageLocation(util.FullPath(tt.dir), util.FullPath(tt.dir).Child("x.txt"), dirLoc)
			if got.Name != "r" || got.Bucket != "rb" || got.Path != tt.want {
				t.Errorf("%s/x.txt maps to %s/%s%s; want r/rb%s", tt.dir, got.Name, got.Bucket, got.Path, tt.want)
			}
		})
	}
}

func TestStartAfterMountOffset(t *testing.T) {
	start := time.Unix(100, 5)
	later, earlier := time.Unix(200, 7), time.Unix(50, 3)
	tests := []struct {
		name        string
		dir         string
		timeAgo     time.Duration
		resumeTsNs  int64
		mountOffset time.Time
		want        time.Time
		wantRead    bool
	}{
		{"below the mount, unmounted since", "/buckets/b/sub", 0, 0, later, later, true},
		{"below the mount, mount offset older", "/buckets/b/sub", 0, 0, earlier, start, true},
		{"below the mount, no mount offset", "/buckets/b/sub", 0, 0, time.Time{}, start, true},
		{"the mount itself", "/buckets/b", 0, 0, later, start, false},
		{"the mount with a trailing slash", "/buckets/b/", 0, 0, later, start, false},
		{"a -timeAgo replay", "/buckets/b/sub", time.Hour, 0, later, start, false},
		{"a retry in this process", "/buckets/b/sub", 0, start.UnixNano(), later, start, false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			read := false
			got, err := startAfterMountOffset(start, "/buckets/b", tt.dir, tt.timeAgo, tt.resumeTsNs, func() (int64, error) {
				read = true
				if tt.mountOffset.IsZero() {
					return 0, nil
				}
				return tt.mountOffset.UnixNano(), nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !got.Equal(tt.want) || read != tt.wantRead {
				t.Errorf("startAfterMountOffset = %v (read %v); want %v (read %v)", got, read, tt.want, tt.wantRead)
			}
		})
	}

	if _, err := startAfterMountOffset(start, "/buckets/b", "/buckets/b/sub", 0, 0, func() (int64, error) {
		return 0, errors.New("filer unavailable")
	}); err == nil || !strings.Contains(err.Error(), "filer unavailable") {
		t.Errorf("an unread mount offset must fail the start, got %v", err)
	}
}

func TestAdmitUntilMountEndsDrainsBeforeTheExit(t *testing.T) {
	mountedDir := "/buckets/b"
	loc := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "b", Path: "/"}
	elsewhere := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "other", Path: "/"}
	mapped := map[string]*remote_pb.RemoteStorageLocation{mountedDir: loc}

	for _, tt := range []struct {
		name      string
		end       *filer_pb.SubscribeMetadataResponse
		wantMoved *remote_pb.RemoteStorageLocation
	}{
		{"unmount", mountTableEvent(t, 2, mapped, map[string]*remote_pb.RemoteStorageLocation{}), nil},
		{"move", mountTableEvent(t, 2, mapped, map[string]*remote_pb.RemoteStorageLocation{mountedDir: elsewhere}), elsewhere},
	} {
		t.Run(tt.name, func(t *testing.T) {
			release := make(chan struct{})
			ran := make(chan string, 4)
			processor := NewMetadataProcessor(func(resp *filer_pb.SubscribeMetadataResponse) error {
				<-release
				ran <- resp.EventNotification.NewEntry.Name
				return nil
			}, 128, 0)
			type exitCall struct {
				to       *remote_pb.RemoteStorageLocation
				jobsDone int
			}
			exits := make(chan exitCall, 1)
			defer func(exit func(string, *remote_pb.RemoteStorageLocation, *remote_pb.RemoteStorageLocation)) {
				exitAtMountEnd = exit
			}(exitAtMountEnd)
			exitAtMountEnd = func(_ string, _, to *remote_pb.RemoteStorageLocation) { exits <- exitCall{to, len(ran)} }

			admit := admitUntilMountEnds(processor, mountedDir, mountedDir, loc, exitProcessAtMountEnd(processor, mountedDir, loc))
			if err := admit(&filer_pb.SubscribeMetadataResponse{Directory: mountedDir, TsNs: 1, EventNotification: &filer_pb.EventNotification{
				NewParentPath: mountedDir, NewEntry: &filer_pb.Entry{Name: "a.txt"}}}); err != nil {
				t.Fatal(err)
			}
			done := make(chan error, 1)
			go func() { done <- admit(tt.end) }()
			select {
			case <-exits:
				t.Fatal("exited while an admitted job was still running")
			case <-time.After(100 * time.Millisecond):
			}
			close(release)
			select {
			case exit := <-exits:
				if exit.jobsDone != 1 {
					t.Errorf("exited with %d of 1 admitted jobs finished", exit.jobsDone)
				}
				if !proto.Equal(exit.to, tt.wantMoved) {
					t.Errorf("exit with %v, want %v", exit.to, tt.wantMoved)
				}
			case <-time.After(5 * time.Second):
				t.Fatal("no exit after the admitted job finished")
			}
			if err := <-done; err != nil {
				t.Fatal(err)
			}
			close(ran)
			var names []string
			for name := range ran {
				names = append(names, name)
			}
			if !slices.Equal(names, []string{"a.txt"}) {
				t.Errorf("jobs run = %v, want only the write admitted before the mount table", names)
			}
		})
	}
}

func TestCutRemoteEntryGrownBackIsNotADroppedCopy(t *testing.T) {
	entry := &filer_pb.Entry{
		Name:        "f",
		Attributes:  &filer_pb.FuseAttributes{FileSize: 0},
		RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteMtime: 1, RemoteSize: 6},
	}
	entry.MarkRemoteCut()
	entry.Attributes.FileSize = 6
	if isRemoteOnly(entry) || isDroppedLocalCopy(entry) {
		t.Fatalf("a cut entry grown back to the remote size is a dropped copy")
	}
}

// Growing a cut chunkless entry changes its content, not only its metadata,
// so the update uploads it instead of rewriting the old object's metadata.
func TestCutRemoteEntryGrowIsAContentUpdate(t *testing.T) {
	stamp := &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteMtime: 1, RemoteSize: 6, LastLocalSyncTsNs: 2e9}
	cut := &filer_pb.Entry{Name: "f", Attributes: &filer_pb.FuseAttributes{FileSize: 0, Mtime: 3}, RemoteEntry: stamp}
	cut.MarkRemoteCut()
	grown := proto.Clone(cut).(*filer_pb.Entry)
	grown.Attributes.FileSize = 6
	grown.Attributes.Mtime = 4
	message := &filer_pb.EventNotification{OldEntry: cut, NewEntry: grown, NewParentPath: "/dir"}
	if isMetadataOnlyUpdate("/dir", message) {
		t.Fatalf("a grow of a cut entry is a metadata-only update")
	}
	if !shouldSendToRemote(grown) || isDroppedLocalCopy(grown) {
		t.Fatalf("a grown cut entry is not sent to the remote")
	}
}

// uploadFolderRemote records every call that reaches the remote.
type uploadFolderRemote struct {
	remote_storage.RemoteStorageClient
	calls []string
}

func (r *uploadFolderRemote) record(op string, loc *remote_pb.RemoteStorageLocation) {
	r.calls = append(r.calls, op+" "+loc.Path)
}

func (r *uploadFolderRemote) WriteDirectory(loc *remote_pb.RemoteStorageLocation, _ *filer_pb.Entry) error {
	r.record("mkdir", loc)
	return nil
}

func (r *uploadFolderRemote) RemoveDirectory(loc *remote_pb.RemoteStorageLocation) error {
	r.record("rmdir", loc)
	return nil
}

func (r *uploadFolderRemote) WriteFile(loc *remote_pb.RemoteStorageLocation, _ *filer_pb.Entry, _ io.Reader) (*filer_pb.RemoteEntry, error) {
	r.record("write", loc)
	return &filer_pb.RemoteEntry{}, nil
}

func (r *uploadFolderRemote) StatFile(loc *remote_pb.RemoteStorageLocation) (*filer_pb.RemoteEntry, error) {
	r.record("stat", loc)
	return nil, remote_storage.ErrRemoteObjectNotFound
}

func (r *uploadFolderRemote) DeleteFile(loc *remote_pb.RemoteStorageLocation) error {
	r.record("delete", loc)
	return nil
}

type uploadFolderRemoteMaker struct{ client *uploadFolderRemote }

func (m uploadFolderRemoteMaker) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return m.client, nil
}
func (m uploadFolderRemoteMaker) HasBucket() bool { return true }

// The folder a bucket keeps its multipart uploads in is not made of objects, so
// no event under it may reach the remote: the parts were never written there,
// and a SeaweedFS remote refuses the ".uploads" key of a delete, which holds
// the sync offset on that event for good.
func TestMultipartUploadEventsStayLocal(t *testing.T) {
	const uploads, upload = "/buckets/gold/.uploads", "/buckets/gold/.uploads/id"
	folder := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{Mtime: 1786096700}}
	}
	part := &filer_pb.Entry{Name: "0001_x.part", Content: []byte("p"), Attributes: &filer_pb.FuseAttributes{Mtime: 1786096700, FileSize: 1}}
	created := func(dir string, entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{NewEntry: entry, NewParentPath: dir}}
	}
	updated := func(dir string, entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{OldEntry: entry, NewEntry: entry, NewParentPath: dir}}
	}
	deleted := func(dir string, entry *filer_pb.Entry) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: dir, EventNotification: &filer_pb.EventNotification{OldEntry: entry}}
	}
	events := map[string]*filer_pb.SubscribeMetadataResponse{
		"make the upload folder":   created("/buckets/gold", folder(".uploads")),
		"start an upload":          created(uploads, folder("id")),
		"upload a part":            created(upload, part),
		"update the upload":        updated(uploads, folder("id")),
		"delete a part":            deleted(upload, part),
		"abort or end the upload":  deleted(uploads, folder("id")),
		"delete the upload folder": deleted("/buckets/gold", folder(".uploads")),
	}
	mount := &remote_pb.RemoteStorageLocation{Name: "uploadfolder", Bucket: "gold", Path: "/"}

	remote_storage.RemoteStorageClientMakers["uploadfoldertest"] = uploadFolderRemoteMaker{client: &uploadFolderRemote{}}
	t.Cleanup(func() {
		delete(remote_storage.RemoteStorageClientMakers, "uploadfoldertest")
		remote_storage.ResetRemoteStorageClients()
	})
	gatewayRemote := remote_storage.RemoteStorageClientMakers["uploadfoldertest"].(uploadFolderRemoteMaker).client
	address, dialOption := startFiler(t, &entryFilerServer{})
	filerAddress := string(address)
	gateway := &RemoteGatewayOptions{
		filerAddress:   &filerAddress,
		grpcDialOption: dialOption,
		bucketsDir:     "/buckets",
		mappings:       &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/gold": mount}},
		remoteConfs:    map[string]*remote_pb.RemoteConf{"uploadfolder": {Name: "uploadfolder", Type: "uploadfoldertest"}},
	}
	gatewayProcess, err := gateway.makeBucketedEventProcessor(&source.FilerSource{})
	if err != nil {
		t.Fatal(err)
	}

	for name, resp := range events {
		t.Run("sync: "+name, func(t *testing.T) {
			remote := &uploadFolderRemote{}
			var err error
			switch {
			case filer_pb.IsCreate(resp):
				err = processCreateEvent(&stubFilerClient{}, &stubFilerClient{}, "", remote, "/buckets/gold", mount, resp, false, "")
			case filer_pb.IsDelete(resp):
				err = processDeleteEvent(&stubFilerClient{}, remote, "/buckets/gold", mount, resp)
			default:
				err = processUpdateEvent(&stubFilerClient{}, &stubFilerClient{}, "", remote, "/buckets/gold", mount, resp)
			}
			if err != nil || len(remote.calls) != 0 {
				t.Errorf("err = %v, remote calls = %v, want none", err, remote.calls)
			}
		})
		t.Run("gateway: "+name, func(t *testing.T) {
			gatewayRemote.calls = nil
			if err := gatewayProcess(resp); err != nil || len(gatewayRemote.calls) != 0 {
				t.Errorf("err = %v, remote calls = %v, want none", err, gatewayRemote.calls)
			}
		})
	}

	// parts stay local under a buckets folder further down too
	t.Run("a part under another buckets folder", func(t *testing.T) {
		const dir = "/buckets/tenant/gold/.uploads/id"
		tenant := &RemoteGatewayOptions{
			filerAddress: &filerAddress,
			bucketsDir:   "/buckets/tenant",
			mappings:     &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/tenant/gold": mount}},
			remoteConfs:  gateway.remoteConfs,
		}
		process, err := tenant.makeBucketedEventProcessor(&source.FilerSource{})
		if err != nil {
			t.Fatal(err)
		}
		remote := &uploadFolderRemote{}
		gatewayRemote.calls = nil
		for _, err := range []error{
			processCreateEvent(&stubFilerClient{}, &stubFilerClient{}, "", remote, "/buckets/tenant/gold", mount, created(dir, part), false, ""),
			processDeleteEvent(&stubFilerClient{}, remote, "/buckets/tenant/gold", mount, deleted(dir, part)),
			process(created(dir, part)),
			process(deleted(dir, part)),
		} {
			if err != nil {
				t.Error(err)
			}
		}
		if len(remote.calls) != 0 || len(gatewayRemote.calls) != 0 {
			t.Errorf("remote calls = %v, gateway %v, want none", remote.calls, gatewayRemote.calls)
		}
	})

	// a folder of the same name deeper in the bucket holds ordinary objects,
	// also one the remote had under the name of a part
	for dir, object := range map[string]*filer_pb.Entry{
		"/a/.uploads":      {Name: "notes.txt", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096700}},
		"/a/.uploads/2025": {Name: "report.part", Attributes: &filer_pb.FuseAttributes{Mtime: 1786096700}, RemoteEntry: &filer_pb.RemoteEntry{StorageName: "uploadfolder", RemoteSize: 1}},
	} {
		t.Run(dir+"/"+object.Name+" is deleted", func(t *testing.T) {
			remote := &uploadFolderRemote{}
			resp := deleted("/buckets/gold"+dir, object)
			want := "delete " + dir + "/" + object.Name
			if err := processDeleteEvent(&stubFilerClient{}, remote, "/buckets/gold", mount, resp); err != nil || !slices.Contains(remote.calls, want) {
				t.Errorf("err = %v, remote calls = %v, want %q", err, remote.calls, want)
			}
			gatewayRemote.calls = nil
			if err := gatewayProcess(resp); err != nil || !slices.Contains(gatewayRemote.calls, want) {
				t.Errorf("gateway err = %v, remote calls = %v, want %q", err, gatewayRemote.calls, want)
			}
		})
	}
}
