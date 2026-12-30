package s3api

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
)

// laggingFiler calls afterList when it has answered a listing, and afterRefetch
// when it has answered a lookup of a .versions directory after that.
type laggingFiler struct {
	*ambiguousPutFiler
	afterList    func()
	afterRefetch func()
	listed       atomic.Bool
}

func (f *laggingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := f.ambiguousPutFiler.LookupDirectoryEntry(ctx, req)
	if f.listed.Load() && strings.HasSuffix(req.Name, s3_constants.VersionsFolder) {
		f.afterRefetch()
	}
	return resp, err
}

func (f *laggingFiler) ListEntries(req *filer_pb.ListEntriesRequest, stream filer_pb.SeaweedFiler_ListEntriesServer) error {
	err := f.ambiguousPutFiler.ListEntries(req, stream)
	f.listed.Store(true)
	f.afterList()
	return err
}

// The pointer repair is applied on the write owner, so what a lagging filer
// misses must not decide it.
func TestLatestPointerRepairGoesByTheOwner(t *testing.T) {
	const versionsDir = "/buckets/b/obj" + s3_constants.VersionsFolder
	old := time.Now().Add(-3 * staleVersionPointerGrace)
	olderId, newerId := invertedVersionId(old), invertedVersionId(old.Add(time.Minute))
	version := func(id string) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "v_" + id,
			Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix(), FileSize: 3},
			Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)},
		}
	}
	marker := version(olderId)
	marker.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	nullMarker := version("null")
	nullMarker.Extended[s3_constants.ExtDeleteMarkerKey] = []byte("true")
	null := &filer_pb.Entry{
		Name:       "obj",
		Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix(), FileSize: 5},
		Extended:   map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")},
	}

	const (
		// refetched: a repair that asks the lagging filer once more after the
		// listing gets the owner from there on; one that does not never does.
		refetched   = "owner back after a lagging re-fetch"
		reachable   = "owner reachable"
		unreachable = "owner unreachable"
		back        = "owner back after the lagging listing"
	)
	for _, tc := range []struct {
		name      string
		pointer   string
		shared    *filer_pb.Entry
		ownerOnly *filer_pb.Entry
		ownerPath string
		// ownerPointer is a latest pointer that the lagging filer misses.
		ownerPointer string
	}{
		{name: "null object", shared: marker, ownerOnly: null, ownerPath: "/buckets/b/obj"},
		{name: "null object over a null marker", shared: nullMarker, ownerOnly: null, ownerPath: "/buckets/b/obj"},
		{name: "newer version", shared: version(olderId), ownerOnly: version(newerId), ownerPath: versionsDir + "/v_" + newerId},
		{name: "version the pointer names", pointer: newerId, shared: version(olderId), ownerOnly: version(newerId), ownerPath: versionsDir + "/v_" + newerId},
		{name: "null object and the pointer over it", shared: version(newerId), ownerOnly: null, ownerPath: "/buckets/b/obj", ownerPointer: newerId},
		{name: "nothing missed", shared: version(olderId)},
		{name: "nothing missed, stale pointer", pointer: newerId, shared: version(olderId)},
	} {
		for _, state := range []string{reachable, unreachable, back, refetched} {
			t.Run(fmt.Sprintf("%s,%s", tc.name, state), func(t *testing.T) {
				entries := func() map[string]*filer_pb.Entry {
					dir := &filer_pb.Entry{
						Name:        "obj" + s3_constants.VersionsFolder,
						IsDirectory: true,
						Attributes:  &filer_pb.FuseAttributes{},
						Extended:    map[string][]byte{"other": []byte("x")},
					}
					if tc.pointer != "" {
						dir.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(tc.pointer)
						dir.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + tc.pointer)
					}
					return map[string]*filer_pb.Entry{
						versionsDir:                        dir,
						versionsDir + "/" + tc.shared.Name: proto.Clone(tc.shared).(*filer_pb.Entry),
					}
				}
				owner := &ambiguousPutFiler{apply: true, entries: entries()}
				if tc.ownerOnly != nil {
					owner.entries[tc.ownerPath] = proto.Clone(tc.ownerOnly).(*filer_pb.Entry)
				}
				if tc.ownerPointer != "" {
					extended := owner.entries[versionsDir].Extended
					extended[s3_constants.ExtLatestVersionIdKey] = []byte(tc.ownerPointer)
					extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + tc.ownerPointer)
				}
				ownerAddr := startFakeFiler(t, owner)
				var s3a *S3ApiServer
				lagging := &laggingFiler{
					ambiguousPutFiler: &ambiguousPutFiler{
						apply:   true,
						entries: entries(),
						// a filer forwards the transaction to the owner of its route key
						afterTxn: func(req *filer_pb.ObjectTransactionRequest) { owner.ObjectTransaction(context.Background(), req) },
					},
					afterList: func() {
						if state == back {
							s3a.unreachableOwners.Delete(ownerAddr)
						}
					},
					afterRefetch: func() {
						if state == refetched {
							s3a.unreachableOwners.Delete(ownerAddr)
						}
					},
				}
				s3a = newPutTestServer(t, startFakeFiler(t, lagging))
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)
				if state != reachable {
					s3a.unreachableOwners.Store(ownerAddr, time.Now().Add(time.Hour))
				}

				got, err := s3a.getLatestObjectVersion("b", "obj")
				require.NoError(t, err)

				current := tc.ownerOnly
				if current == nil || state == unreachable || state == refetched || tc.ownerPointer != "" {
					current = tc.shared
				}
				require.Equal(t, current.Attributes.FileSize, got.Attributes.FileSize)
				require.Equal(t, string(current.Extended[s3_constants.ExtVersionIdKey]), string(got.Extended[s3_constants.ExtVersionIdKey]))

				pointer := func() string {
					owner.mu.Lock()
					defer owner.mu.Unlock()
					return string(owner.entries[versionsDir].Extended[s3_constants.ExtLatestVersionIdKey])
				}
				before := tc.pointer + tc.ownerPointer
				repaired := before
				if current != null {
					repaired = string(current.Extended[s3_constants.ExtVersionIdKey])
				}
				if state == unreachable || state == refetched || state == back && tc.ownerOnly != nil {
					require.Equal(t, before, pointer(), "a lagging read must not set the pointer")
				} else {
					require.Equal(t, repaired, pointer())
				}
				if state == back {
					_, err = s3a.getLatestObjectVersion("b", "obj")
					require.NoError(t, err)
					require.Equal(t, repaired, pointer(), "the next read goes to the owner")
				}
			})
		}
	}
}

// A lagging filer that has the .versions directory but none of its files must not
// remove it: the removal replicates and takes the owner's files with it.
func TestEmptyVersionsDirRemovalGoesByTheOwner(t *testing.T) {
	const versionsDir = "/buckets/b/obj" + s3_constants.VersionsFolder
	old := time.Now().Add(-3 * staleVersionPointerGrace)
	id := invertedVersionId(old)
	version := &filer_pb.Entry{Name: "v_" + id, Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix(), FileSize: 3}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte(id)}}
	null := &filer_pb.Entry{Name: "obj", Attributes: &filer_pb.FuseAttributes{Mtime: old.Unix(), FileSize: 5}, Extended: map[string][]byte{s3_constants.ExtVersionIdKey: []byte("null")}}

	const (
		reachable   = "owner reachable"
		unreachable = "owner unreachable"
		back        = "owner back after the lagging listing"
	)
	for _, tc := range []struct {
		name      string
		pointer   string
		ownerOnly *filer_pb.Entry
		ownerPath string
	}{
		{name: "version the pointer names", pointer: id, ownerOnly: version, ownerPath: versionsDir + "/v_" + id},
		{name: "version without a pointer", ownerOnly: version, ownerPath: versionsDir + "/v_" + id},
		{name: "null object", ownerOnly: null, ownerPath: "/buckets/b/obj"},
		{name: "nothing missed"},
		{name: "nothing missed, stale pointer", pointer: id},
	} {
		for _, state := range []string{reachable, unreachable, back} {
			t.Run(tc.name+","+state, func(t *testing.T) {
				entries := func() map[string]*filer_pb.Entry {
					dir := &filer_pb.Entry{Name: "obj" + s3_constants.VersionsFolder, IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Extended: map[string][]byte{"other": []byte("x")}}
					if tc.pointer != "" {
						dir.Extended[s3_constants.ExtLatestVersionIdKey] = []byte(tc.pointer)
						dir.Extended[s3_constants.ExtLatestVersionFileNameKey] = []byte("v_" + tc.pointer)
					}
					return map[string]*filer_pb.Entry{versionsDir: dir}
				}
				owner := &ambiguousPutFiler{apply: true, entries: entries()}
				if tc.ownerOnly != nil {
					owner.entries[tc.ownerPath] = proto.Clone(tc.ownerOnly).(*filer_pb.Entry)
				}
				ownerAddr := startFakeFiler(t, owner)
				var s3a *S3ApiServer
				var laggingDeletes atomic.Int32
				lagging := &laggingFiler{
					ambiguousPutFiler: &ambiguousPutFiler{
						apply:        true,
						entries:      entries(),
						beforeDelete: func() { laggingDeletes.Add(1) },
						afterTxn:     func(req *filer_pb.ObjectTransactionRequest) { owner.ObjectTransaction(context.Background(), req) },
					},
					afterList: func() {
						if state == back {
							s3a.unreachableOwners.Delete(ownerAddr)
						}
					},
					afterRefetch: func() {},
				}
				s3a = newPutTestServer(t, startFakeFiler(t, lagging))
				s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
				s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)
				if state != reachable {
					s3a.unreachableOwners.Store(ownerAddr, time.Now().Add(time.Hour))
				}

				got, err := s3a.getLatestObjectVersion("b", "obj")
				if tc.ownerOnly == nil || state == unreachable {
					require.ErrorIs(t, err, filer_pb.ErrNotFound)
				} else {
					require.NoError(t, err)
					require.Equal(t, tc.ownerOnly.Attributes.FileSize, got.Attributes.FileSize)
				}

				require.Zero(t, laggingDeletes.Load(), "removed on the lagging filer")
				owner.mu.Lock()
				defer owner.mu.Unlock()
				if tc.ownerOnly != nil {
					require.Contains(t, owner.entries, tc.ownerPath)
				}
				if tc.ownerOnly != nil || state == unreachable {
					dir := owner.entries[versionsDir]
					require.NotNil(t, dir, "the owner's .versions directory is gone")
					if state == unreachable {
						require.Equal(t, tc.pointer, string(dir.Extended[s3_constants.ExtLatestVersionIdKey]))
					}
				} else {
					require.NotContains(t, owner.entries, versionsDir)
				}
			})
		}
	}
}

// A repair that was skipped while the owner is away stays queued.
func TestReconcilerKeepsAPointerItCouldNotRepair(t *testing.T) {
	old := time.Now().Add(-3 * staleVersionPointerGrace)
	pointerId, presentId := invertedVersionId(old), invertedVersionId(old.Add(-time.Minute))
	s3a, f := newHealPointerServer(t, &filer_pb.Entry{Extended: map[string][]byte{
		s3_constants.ExtLatestVersionIdKey:       []byte(pointerId),
		s3_constants.ExtLatestVersionFileNameKey: []byte("v_" + pointerId),
	}}, presentId)
	owner := &ambiguousPutFiler{apply: true, entries: map[string]*filer_pb.Entry{}}
	for path, entry := range f.entries {
		owner.entries[path] = proto.Clone(entry).(*filer_pb.Entry)
	}
	ownerAddr := startFakeFiler(t, owner)
	s3a.objectWriteLockClient = cluster.NewLockClient(s3a.option.GrpcDialOption, ownerAddr)
	s3a.objectWriteLockClient.SetRing([]pb.ServerAddress{ownerAddr}, 1)
	s3a.versionsHealQueue = newVersionsHealQueue()
	s3a.versionsHealQueue.Enqueue("b", "k")

	s3a.unreachableOwners.Store(ownerAddr, time.Now().Add(time.Hour))
	s3a.drainVersionsHealQueue()
	require.Equal(t, 1, s3a.versionsHealQueue.Len())

	s3a.unreachableOwners.Delete(ownerAddr)
	for _, c := range s3a.versionsHealQueue.pending {
		c.nextRetry = time.Now()
	}
	s3a.drainVersionsHealQueue()
	require.Equal(t, 0, s3a.versionsHealQueue.Len())
	owner.mu.Lock()
	defer owner.mu.Unlock()
	require.Equal(t, presentId, string(owner.entries["/buckets/b/k"+s3_constants.VersionsFolder].Extended[s3_constants.ExtLatestVersionIdKey]))
}
