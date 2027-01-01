package command

import (
	"context"
	"fmt"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// mountedFiler holds entries by path. Like a filer with a remote mount, it
// imports the object at remoteKey when a lookup misses there, unless the lookup
// asks for stored entries only.
type mountedFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu        sync.Mutex
	entries   map[string]*filer_pb.Entry
	remoteKey string
}

func (r *recordingRemote) WriteDirectory(*remote_pb.RemoteStorageLocation, *filer_pb.Entry) error {
	return nil
}

func (r *recordingRemote) RemoveDirectory(*remote_pb.RemoteStorageLocation) error { return nil }

func (f *mountedFiler) get(path string) *filer_pb.Entry {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.entries[path]
}

func (f *mountedFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	fullPath := path.Join(req.Directory, req.Name)
	if f.entries[fullPath] == nil && fullPath == f.remoteKey && !req.SkipRemoteFetch {
		f.entries[fullPath] = entryWith(req.Name, &filer_pb.RemoteEntry{RemoteSize: 1})
	}
	if f.entries[fullPath] == nil {
		return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: f.entries[fullPath]}, nil
}

func (f *mountedFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	for path, entry := range f.entries {
		if path == req.Directory+"/"+entry.Name && req.StartFromFileName == "" {
			if err := stream.Send(&filer_pb.ListEntriesResponse{Entry: entry}); err != nil {
				return err
			}
		}
	}
	return nil
}

func (f *mountedFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.entries[req.Directory+"/"+req.Entry.Name] = req.Entry
	return &filer_pb.UpdateEntryResponse{}, nil
}

// A mounted object is the null version of its key and can have its only copy on
// the remote, at the key every version is written to. Both daemons leave it
// there while it is locked, and write the latest version once the lock is gone.
func TestLockedNullVersionKeepsItsRemoteObject(t *testing.T) {
	const (
		kind        = "nullversiontest"
		mountedDir  = "/buckets/b"
		key         = mountedDir + "/k"
		versionId   = "6761c63812bd9b64704acf08a3ba5800"
		versionFile = "v_" + versionId
		olderId     = "6861c63812bd9b64704acf08a3ba5800"
	)
	retention := func(until time.Time) map[string][]byte {
		return map[string][]byte{
			s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeCompliance),
			s3_constants.ExtRetentionUntilDateKey: []byte(fmt.Sprint(until.Unix())),
		}
	}
	held := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
	released := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOff)}
	retained, expired := retention(time.Now().Add(24*time.Hour)), retention(time.Now().Add(-time.Hour))
	unmounted := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn), filer.ExtKeepRemoteObjectKey: nil}

	null := func(extended map[string][]byte) *filer_pb.Entry {
		entry := entryWith("k", &filer_pb.RemoteEntry{StorageName: kind, RemoteETag: "null", RemoteSize: 6, RemoteMtime: 1786096669})
		entry.Attributes.FileSize = 6
		entry.Extended = extended
		return entry
	}
	version := func(isMarker bool) *filer_pb.Entry {
		entry := entryWith(versionFile, nil)
		entry.Extended = map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}
		if isMarker {
			entry.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
		} else {
			entry.Chunks = []*filer_pb.FileChunk{chunk("3,01", "e1")}
		}
		return entry
	}

	newer := func(entry *filer_pb.Entry) *filer_pb.Entry {
		entry.Attributes.Mtime++
		return entry
	}

	layouts := []struct {
		name        string
		versionsDir string
		isDirectory bool // the entry at the key
		remotePath  string
	}{
		{"file", key + ".versions", false, "/k"},
		{"other keys below it", key + ".versions", true, "/k"},
		{"key with a slash", key + "/.versions", true, "/k/"},
	}

	for _, tc := range []struct {
		name string
		null *filer_pb.Entry // what the filer holds at the key
		old  *filer_pb.Entry // the null version before the event; nil when the event is the new version
		want bool            // the version reaches the remote
		// what the versions folder says is the latest; the new version when nil
		latest map[string][]byte
	}{
		{"legal hold", null(held), nil, false, nil},
		{"retention", null(retained), nil, false, nil},
		{"no lock", null(released), nil, true, nil},
		{"expired retention", null(expired), nil, true, nil},
		{"no null version", nil, nil, true, nil},
		{"hold released", null(released), null(held), true, nil},
		{"hold released, still retained", null(retained), null(held), false, nil},
		{"deleted after its retention", nil, null(expired), true, nil},
		{"change without a lock", null(released), null(nil), false, nil},
		{"deleted by an unmount", nil, null(unmounted), false, nil},
		{"released before the folder names a version", null(released), null(held), true, map[string][]byte{}},
		{"released while the folder names an older version", null(released), null(held), true, map[string][]byte{s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + olderId)}},
		{"released, the null version is the latest", null(released), null(held), false, map[string][]byte{s3_constants.ExtNullVersionIsLatestKey: []byte("true")}},
		{"released, the null version is newer", newer(null(released)), newer(null(held)), false, map[string][]byte{}},
	} {
		for _, layout := range layouts {
			at := func(null *filer_pb.Entry) *filer_pb.Entry {
				if null == nil {
					return nil
				}
				null = proto.Clone(null).(*filer_pb.Entry)
				null.IsDirectory = layout.isDirectory
				return null
			}
			versionsDir := layout.versionsDir
			for _, isMarker := range []bool{false, true} {
				for _, daemon := range []string{"sync", "gateway"} {
					t.Run(strings.Join([]string{tc.name, layout.name, map[bool]string{false: "version", true: "marker"}[isMarker], daemon}, "/"), func(t *testing.T) {
						remote := &recordingRemote{}
						remote_storage.RemoteStorageClientMakers[kind] = recordingRemoteMaker{client: remote}
						t.Cleanup(func() {
							delete(remote_storage.RemoteStorageClientMakers, kind)
							remote_storage.ResetRemoteStorageClients()
						})
						server := &mountedFiler{remoteKey: key, entries: map[string]*filer_pb.Entry{
							versionsDir: {Name: path.Base(versionsDir), IsDirectory: true, Extended: map[string][]byte{
								s3_constants.ExtLatestVersionFileNameKey:    []byte(versionFile),
								s3_constants.ExtLatestVersionIsDeleteMarker: []byte(fmt.Sprint(isMarker)),
							}},
							versionsDir + "/" + versionFile: version(isMarker),
							versionsDir + "/v_" + olderId: {Name: "v_" + olderId, Attributes: &filer_pb.FuseAttributes{Mtime: 1786096668},
								Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(olderId)}, Chunks: []*filer_pb.FileChunk{chunk("3,02", "e2")}},
						}}
						if tc.latest != nil {
							server.entries[versionsDir].Extended = tc.latest
						}
						if tc.null != nil {
							server.entries[key] = at(tc.null)
						}
						address, dialOption := startFiler(t, server)
						filerAddress, storageClass := string(address), ""
						filerSource := &source.FilerSource{}
						require.NoError(t, filerSource.DoInitialize("", address.ToGrpcAddress(), "/", false))
						filerSource.SetGrpcDialOption(dialOption)

						conf := &remote_pb.RemoteConf{Name: kind, Type: kind}
						mount := &remote_pb.RemoteStorageLocation{Name: kind, Bucket: "data", Path: "/"}
						var process pb.ProcessMetadataFunc
						var err error
						if daemon == "sync" {
							process, err = (&RemoteSyncOptions{filerAddress: &filerAddress, grpcDialOption: dialOption, storageClass: &storageClass}).makeEventProcessor(conf, mountedDir, mount, filerSource)
						} else {
							process, err = (&RemoteGatewayOptions{filerAddress: &filerAddress, grpcDialOption: dialOption, bucketsDir: "/buckets",
								mappings:    &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{mountedDir: mount}},
								remoteConfs: map[string]*remote_pb.RemoteConf{kind: conf},
							}).makeBucketedEventProcessor(filerSource)
						}
						require.NoError(t, err)

						event := &filer_pb.SubscribeMetadataResponse{Directory: versionsDir, EventNotification: &filer_pb.EventNotification{
							NewEntry: version(isMarker), NewParentPath: versionsDir}}
						if tc.old != nil {
							event = &filer_pb.SubscribeMetadataResponse{Directory: mountedDir, EventNotification: &filer_pb.EventNotification{
								OldEntry: at(tc.old), NewEntry: at(tc.null)}}
							if tc.null != nil {
								event.EventNotification.NewParentPath = mountedDir
							}
						}
						require.NoError(t, process(event))

						var writes, deletes []string
						for i, location := range remote.writes {
							writes = append(writes, location.Path+" "+strings.Join(remote.writtenChunks[i], ","))
						}
						for _, location := range remote.deletes {
							deletes = append(deletes, location.Path)
						}
						if isMarker {
							require.Empty(t, writes)
							stamped := server.get(versionsDir+"/"+versionFile).RemoteEntry != nil
							require.Equal(t, tc.want, stamped, "marker stamped")
							if tc.want {
								require.Contains(t, deletes, layout.remotePath)
							} else {
								require.Empty(t, deletes)
							}
						} else if tc.want {
							require.Equal(t, []string{layout.remotePath + " 3,01"}, writes)
						} else {
							require.Empty(t, writes)
							require.Empty(t, deletes)
						}
						if tc.old == nil {
							require.Equal(t, tc.null != nil, server.get(key) != nil, "a new version imported the remote object")
						}
					})
				}
			}
		}
	}
}

// All versions of a key are written to one remote object, so the write-back
// admits their events one at a time, in the order of the log.
func TestWriteBackOrdersTheVersionsOfAKey(t *testing.T) {
	const bucket = "/buckets/b"
	file := func(name string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
	}
	create := func(dir, name string) *filer_pb.SubscribeMetadataResponse {
		return &filer_pb.SubscribeMetadataResponse{Directory: dir, TsNs: 2, EventNotification: &filer_pb.EventNotification{
			NewEntry: file(name), NewParentPath: dir}}
	}
	nullUpdated := &filer_pb.SubscribeMetadataResponse{Directory: bucket, TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: file("k"), NewEntry: file("k"), NewParentPath: bucket}}
	directory := func(hold string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(hold)}}
	}
	directoryReleased := &filer_pb.SubscribeMetadataResponse{Directory: bucket, TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: directory(s3_constants.LegalHoldOn), NewEntry: directory(s3_constants.LegalHoldOff), NewParentPath: bucket}}
	retained := &filer_pb.Entry{Name: "k", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{
		s3_constants.ExtObjectLockModeKey:     []byte(s3_constants.RetentionModeGovernance),
		s3_constants.ExtRetentionUntilDateKey: []byte(fmt.Sprint(time.Now().Add(time.Hour).Unix()))}}
	// its retention can end before the job looks at it
	directoryRetained := &filer_pb.SubscribeMetadataResponse{Directory: bucket, TsNs: 1, EventNotification: &filer_pb.EventNotification{
		OldEntry: retained, NewEntry: retained, NewParentPath: bucket}}
	nullDeleted := &filer_pb.SubscribeMetadataResponse{Directory: bucket, TsNs: 1, EventNotification: &filer_pb.EventNotification{OldEntry: file("k")}}

	for _, tc := range []struct {
		name   string
		active *filer_pb.SubscribeMetadataResponse
		next   *filer_pb.SubscribeMetadataResponse
		waits  bool
	}{
		{"null version updated, then a new version", nullUpdated, create(bucket+"/k.versions", "v_2"), true},
		{"null version deleted, then a new version", nullDeleted, create(bucket+"/k.versions", "v_2"), true},
		{"new version, then the null version updated", create(bucket+"/k.versions", "v_1"), nullUpdated, true},
		{"two new versions", create(bucket+"/k.versions", "v_1"), create(bucket+"/k.versions", "v_2"), true},
		{"lock of a directory entry released, then a new version", directoryReleased, create(bucket+"/k.versions", "v_2"), true},
		{"lock of a directory entry released, then a new version of k/", directoryReleased, create(bucket+"/k/.versions", "v_2"), true},
		{"directory entry under retention updated, then a new version", directoryRetained, create(bucket+"/k.versions", "v_2"), true},
		{"directory entry under retention updated, then a new version of k/", directoryRetained, create(bucket+"/k/.versions", "v_2"), true},
		{"directory entry updated, then a key below it", directoryRetained, create(bucket+"/k", "x"), false},
		{"object in a folder with the suffix, then a new version of it", create(bucket+"/k.versions", "x"), create(bucket+"/k.versions/x.versions", "v_2"), true},
		{"a version of another key", nullUpdated, create(bucket+"/other.versions", "v_2"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			finish := make(chan struct{})
			processor := newWriteBackProcessor(func(*filer_pb.SubscribeMetadataResponse) error {
				<-finish
				return nil
			}, 0)
			conflicts := func() bool {
				processor.activeJobsLock.Lock()
				defer processor.activeJobsLock.Unlock()
				return processor.conflictsWith(tc.next)
			}
			processor.AddSyncJob(tc.active)
			require.Equal(t, tc.waits, conflicts())
			close(finish)
			processor.Drain()
			require.False(t, conflicts())
		})
	}
}
