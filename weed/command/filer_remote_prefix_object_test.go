package command

import (
	"errors"
	"slices"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
)

type folderRecordingRemote struct {
	recordingRemote
	removed   []string
	updateErr error
}

func (r *folderRecordingRemote) UpdateFileMetadata(loc *remote_pb.RemoteStorageLocation, oldEntry, newEntry *filer_pb.Entry) (*filer_pb.RemoteEntry, error) {
	if r.updateErr != nil {
		return nil, r.updateErr
	}
	return r.recordingRemote.UpdateFileMetadata(loc, oldEntry, newEntry)
}

func (r *folderRecordingRemote) RemoveDirectory(loc *remote_pb.RemoteStorageLocation) error {
	r.removed = append(r.removed, loc.Path)
	return nil
}

type folderRecordingMaker struct{ client *folderRecordingRemote }

func (m folderRecordingMaker) Make(*remote_pb.RemoteConf) (remote_storage.RemoteStorageClient, error) {
	return m.client, nil
}

func (m folderRecordingMaker) HasBucket() bool { return true }

// A directory that was also the object at its key has gone, or stays without it.
func TestDeletedPrefixObjectIsWrittenBack(t *testing.T) {
	const key = "/dir/key"
	object := &filer_pb.Entry{Name: "key", Attributes: &filer_pb.FuseAttributes{}, RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteSize: 1}}
	object.MarkPrefixObject()
	marked := func(value string) *filer_pb.Entry {
		entry := proto.Clone(object).(*filer_pb.Entry)
		entry.Extended[filer.ExtKeepRemoteObjectKey] = []byte(value)
		return entry
	}
	rewritten := proto.Clone(object).(*filer_pb.Entry)
	rewritten.RemoteEntry = nil
	unmarked := proto.Clone(object).(*filer_pb.Entry)
	unmarked.Extended, unmarked.Chunks = nil, []*filer_pb.FileChunk{{FileId: "1,01", Size: 1}}
	refreshed := proto.Clone(unmarked).(*filer_pb.Entry)
	refreshed.Chunks, refreshed.RemoteEntry = nil, &filer_pb.RemoteEntry{RemoteETag: "etag"}
	plain := &filer_pb.Entry{Name: "key", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}

	for name, tt := range map[string]struct {
		oldEntry, newEntry *filer_pb.Entry
		etag               string
		deleted            bool
		removed            []string
	}{
		"empty":                        {marked("folder"), nil, "etag", true, nil},
		"empty, changed on the remote": {marked("folder"), nil, "other", false, nil},
		"empty, metadata only":         {marked("true"), nil, "etag", false, nil},
		"with what was in it":          {object, nil, "etag", false, []string{key}},
		"plain folder":                 {plain, nil, "etag", false, []string{key}},
		"folder stays":                 {object, plain, "etag", true, nil},
		"folder stays, no stamp":       {rewritten, plain, "etag", false, nil},
		"still an object":              {object, rewritten, "etag", false, nil},
		"refreshed, no mark":           {unmarked, refreshed, "etag", false, nil},
	} {
		t.Run(name, func(t *testing.T) {
			for _, daemon := range []string{"sync", "gateway"} {
				remote := &folderRecordingRemote{recordingRemote: recordingRemote{objects: map[string][]byte{key: []byte("x")}, statETag: tt.etag}}
				remote_storage.ResetRemoteStorageClients()
				remote_storage.RemoteStorageClientMakers["foldertest"] = folderRecordingMaker{remote}
				t.Cleanup(func() { delete(remote_storage.RemoteStorageClientMakers, "foldertest") })
				location := &remote_pb.RemoteStorageLocation{Name: "foldertest", Bucket: "b", Path: "/"}
				event := &filer_pb.SubscribeMetadataResponse{
					Directory:         "/buckets/b/dir",
					EventNotification: &filer_pb.EventNotification{OldEntry: tt.oldEntry, NewEntry: tt.newEntry, NewParentPath: "/buckets/b/dir"},
				}
				var err error
				switch {
				case daemon == "gateway":
					address, dialOption := startFiler(t, &entryFilerServer{})
					filerAddress := string(address)
					option := &RemoteGatewayOptions{
						filerAddress:   &filerAddress,
						grpcDialOption: dialOption,
						bucketsDir:     "/buckets",
						mappings:       &remote_pb.RemoteStorageMapping{Mappings: map[string]*remote_pb.RemoteStorageLocation{"/buckets/b": location}},
						remoteConfs:    map[string]*remote_pb.RemoteConf{"foldertest": {Name: "foldertest", Type: "foldertest"}},
					}
					process, makeErr := option.makeBucketedEventProcessor(nil)
					if makeErr != nil {
						t.Fatal(makeErr)
					}
					err = process(event)
				case tt.newEntry == nil:
					err = processDeleteEvent(&stubFilerClient{}, remote, "/buckets/b", location, event)
				default:
					err = processUpdateEvent(&stubFilerClient{}, &stubFilerClient{}, "", remote, "/buckets/b", location, event)
				}
				if err != nil {
					t.Fatalf("%s: %v", daemon, err)
				}
				if _, kept := remote.objects[key]; kept == tt.deleted {
					t.Errorf("%s: the object is kept: %v", daemon, kept)
				}
				if !slices.Equal(remote.removed, tt.removed) {
					t.Errorf("%s: removed folders %v, want %v", daemon, remote.removed, tt.removed)
				}
			}
		})
	}
}

// What filer.sync brings is not the delete of an object that only this cluster has.
func TestFolderOfAnotherClusterDeletesNoObject(t *testing.T) {
	object := &filer_pb.Entry{Name: "key", Attributes: &filer_pb.FuseAttributes{}, RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteSize: 1}}
	object.MarkPrefixObject()
	remote := &folderRecordingRemote{recordingRemote: recordingRemote{objects: map[string][]byte{"/dir/key": []byte("x")}, statETag: "etag"}}
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/buckets/b/dir", EventNotification: &filer_pb.EventNotification{
		OldEntry: object, NewEntry: &filer_pb.Entry{Name: "key", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}},
		NewParentPath: "/buckets/b/dir", IsFromOtherCluster: true}}
	if err := processUpdateEvent(&stubFilerClient{}, &stubFilerClient{}, "", remote, "/buckets/b", &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "b", Path: "/"}, event); err != nil {
		t.Fatal(err)
	}
	if len(remote.deletes) != 0 {
		t.Errorf("deletes = %v, want none", remote.deletes)
	}
}

// The folder that is mounted has no key on the remote.
func TestDeletedMountFolderHasNoObject(t *testing.T) {
	remote := &folderRecordingRemote{}
	entry := &filer_pb.Entry{Name: "mnt"}
	entry.MarkPrefixObject()
	entry.Extended[filer.ExtKeepRemoteObjectKey] = []byte("folder")
	event := &filer_pb.SubscribeMetadataResponse{Directory: "/data", EventNotification: &filer_pb.EventNotification{OldEntry: entry}}
	location := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "b", Path: "/prefix"}
	if err := processDeleteEvent(&stubFilerClient{}, remote, "/data/mnt", location, event); err != nil {
		t.Fatal(err)
	}
	if len(remote.deletes) != 0 {
		t.Errorf("deletes = %v, want none", remote.deletes)
	}
}

// The filer deletes an object on the remote itself, which can be before the daemon
// gets to an earlier change of its tags.
func TestTagsOfADeletedObjectAreNotWrittenBack(t *testing.T) {
	failed := errors.New("no such key")
	object := &filer_pb.Entry{Name: "key", Attributes: &filer_pb.FuseAttributes{Mtime: 2}, RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: "etag", RemoteSize: 1, RemoteMtime: 1}}
	tagged := proto.Clone(object).(*filer_pb.Entry)
	tagged.Extended = map[string][]byte{"X-Amz-Tagging-class": []byte("one")}
	event := &filer_pb.SubscribeMetadataResponse{
		Directory:         "/buckets/b/dir",
		EventNotification: &filer_pb.EventNotification{OldEntry: object, NewEntry: tagged, NewParentPath: "/buckets/b/dir"},
	}
	promoted := proto.Clone(tagged).(*filer_pb.Entry)
	promoted.MarkPrefixObject()
	location := &remote_pb.RemoteStorageLocation{Name: "r", Bucket: "b", Path: "/"}

	for name, tt := range map[string]struct {
		current *filer_pb.Entry
		want    error
	}{
		"gone":                      {nil, nil},
		"a folder in its place":     {&filer_pb.Entry{Name: "key", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}}, nil},
		"there":                     {tagged, failed},
		"there, with keys below it": {promoted, failed},
	} {
		t.Run(name, func(t *testing.T) {
			filerClient := &stubFilerClient{entry: tt.current}
			err := processUpdateEvent(filerClient, filerClient, "", &folderRecordingRemote{updateErr: failed}, "/buckets/b", location, event)
			if !errors.Is(err, tt.want) {
				t.Errorf("err = %v, want %v", err, tt.want)
			}
		})
	}
}
