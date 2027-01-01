package command

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// The remote object at a key holds one of its versions. When the last version is
// deleted it goes too, unless it is something else.
func TestDeleteOfTheLastVersionDeletesTheRemoteObject(t *testing.T) {
	const versionId, otherId = "6761c63812bd9b64704acf08a3ba5800", "6861c63812bd9b64704acf08a3ba5800"
	version := func(id string, extended map[string][]byte) *filer_pb.Entry {
		entry := &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: 100}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
		for k, v := range extended {
			entry.Extended[k] = v
		}
		return entry
	}
	marker := map[string][]byte{s3_constants.ExtDeleteMarkerKey: []byte("true")}
	null := func(etag string) *filer_pb.Entry {
		return &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1}, RemoteEntry: &filer_pb.RemoteEntry{RemoteETag: etag, RemoteSize: 1, RemoteMtime: 50}}
	}
	local := &filer_pb.Entry{Name: "k", Attributes: &filer_pb.FuseAttributes{FileSize: 1}, Content: []byte("x")}
	held := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}

	for _, tc := range []struct {
		name    string
		key     string
		deleted *filer_pb.Entry
		left    map[string]*filer_pb.Entry
		mtime   int64 // of the remote object; the version is from 100, its delete from 200
		want    bool  // it is deleted
	}{
		{"last version", "/k", version(versionId, nil), nil, 100, true},
		{"last version of a key with a slash", "/k/", version(versionId, nil), nil, 100, true},
		{"last version, had a legal hold", "/k", version(versionId, held), nil, 100, true},
		{"uploaded from a newer version", "/k", version(versionId, nil), nil, 200, true},
		{"written after the delete", "/k", version(versionId, nil), nil, 201, false},
		{"older than the version", "/k", version(versionId, nil), nil, 50, false},
		{"another version is left", "/k", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k.versions/v_" + otherId: version(otherId, nil)}, 100, false},
		{"a delete marker is left", "/k", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k.versions/v_" + otherId: version(otherId, marker)}, 100, false},
		{"an object below the folder is left", "/k", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k.versions/x": {Name: "x"}}, 100, true},
		{"another version of the key with a slash is left", "/k/", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k/.versions/v_" + otherId: version(otherId, nil)}, 100, false},
		{"it is the null version", "/k", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k": null("live")}, 100, false},
		{"it overwrote the null version", "/k", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k": null("old")}, 100, true},
		{"the null version has local data", "/k", version(versionId, nil), map[string]*filer_pb.Entry{"/buckets/b/k": local}, 100, false},
		{"a delete marker is deleted", "/k", version(versionId, marker), nil, 100, false},
		{"metadata is purged", "/k", version(versionId, map[string][]byte{filer.ExtKeepRemoteObjectKey: nil}), nil, 100, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			folder := "/buckets/b" + tc.key + ".versions"
			entries := map[string]*filer_pb.Entry{folder: {Name: ".versions", IsDirectory: true}}
			for path, entry := range tc.left {
				entries[path] = entry
			}
			remote := &recordingRemote{objects: map[string][]byte{tc.key: []byte("x")}, statETag: "live", statMtime: tc.mtime}
			mount := &remote_pb.RemoteStorageLocation{Name: t.Name(), Bucket: "data", Path: "/"}
			event := &filer_pb.SubscribeMetadataResponse{Directory: folder, TsNs: 200e9, EventNotification: &filer_pb.EventNotification{OldEntry: tc.deleted}}
			for range 2 { // a replay finds the object gone
				require.NoError(t, processDeleteEvent(&stubFilerClient{entries: entries}, remote, "/buckets/b", mount, event))
			}
			if !tc.want {
				require.Empty(t, remote.deletes)
				return
			}
			require.Len(t, remote.deletes, 1)
			require.Equal(t, tc.key, remote.deletes[0].Path)
		})
	}
}

// A version can be deleted during its upload, so that the remote object is from
// after the delete.
func TestDeleteOfAVersionDuringItsUpload(t *testing.T) {
	const versionId, folder = "6761c63812bd9b64704acf08a3ba5800", "/buckets/b/k.versions"
	version := &filer_pb.Entry{Name: "v_" + versionId, Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{Mtime: 100, FileSize: 1}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}}
	for etag, want := range map[string]bool{"etag": true, "another object": false} {
		t.Run(etag, func(t *testing.T) {
			client := &stubFilerClient{entries: map[string]*filer_pb.Entry{folder + "/" + version.Name: version}}
			remote := &recordingRemote{objects: map[string][]byte{"/k": []byte("x")}, statETag: etag, statMtime: 300}
			mount := &remote_pb.RemoteStorageLocation{Name: t.Name(), Bucket: "data", Path: "/"}
			require.NoError(t, processCreateEvent(client, client, "", remote, "/buckets/b", mount, &filer_pb.SubscribeMetadataResponse{Directory: folder, TsNs: 100e9,
				EventNotification: &filer_pb.EventNotification{NewEntry: version, NewParentPath: folder}}, false, ""))
			require.Len(t, remote.writes, 1)
			delete(client.entries, folder+"/"+version.Name)
			require.NoError(t, processDeleteEvent(client, remote, "/buckets/b", mount, &filer_pb.SubscribeMetadataResponse{Directory: folder, TsNs: 200e9,
				EventNotification: &filer_pb.EventNotification{OldEntry: version}}))
			require.Equal(t, want, len(remote.deletes) == 1)
		})
	}
}

func TestGatewayDeleteOfAVersionDuringItsUpload(t *testing.T) {
	const versionId, folder = "6761c63812bd9b64704acf08a3ba5800", "/buckets/gold/k.versions"
	version := &filer_pb.Entry{Name: "v_" + versionId, Content: []byte("x"), Attributes: &filer_pb.FuseAttributes{Mtime: 100, FileSize: 1}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(versionId)}}
	option, remote := gatewayTestOption("gatewaytest-last-version")
	t.Cleanup(func() {
		delete(remote_storage.RemoteStorageClientMakers, "gatewaytest-last-version")
		remote_storage.ResetRemoteStorageClients()
	})
	filerServer := &entryFilerServer{entries: map[string]*filer_pb.Entry{folder + "/" + version.Name: version}}
	address, dialOption := startFiler(t, filerServer)
	*option.filerAddress, option.grpcDialOption = string(address), dialOption
	remote.objects, remote.statETag, remote.statMtime = map[string][]byte{"/k": []byte("x")}, "etag", 300
	filerSource := &source.FilerSource{}
	require.NoError(t, filerSource.DoInitialize(string(address), address.ToGrpcAddress(), "/buckets", false))
	filerSource.SetGrpcDialOption(dialOption)
	process, err := option.makeBucketedEventProcessor(filerSource)
	require.NoError(t, err)

	require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: folder, TsNs: 100e9,
		EventNotification: &filer_pb.EventNotification{NewEntry: version, NewParentPath: folder}}))
	require.Len(t, remote.writes, 1)
	delete(filerServer.entries, folder+"/"+version.Name)
	require.NoError(t, process(&filer_pb.SubscribeMetadataResponse{Directory: folder, TsNs: 200e9,
		EventNotification: &filer_pb.EventNotification{OldEntry: version}}))
	require.Len(t, remote.deletes, 1)
	require.Equal(t, "/k", remote.deletes[0].Path)
}
