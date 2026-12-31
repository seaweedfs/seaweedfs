package s3api

import (
	"crypto/md5"
	"fmt"
	"maps"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// The PUT of a version does not take the object write lock that a delete holds, so
// it can commit before any call the delete makes to the filer. The version is not
// the one a condition was about, and stays. Without a condition it may go too, but
// not in part.
func TestDeleteOfADirectoryKeyWhileAVersionIsStored(t *testing.T) {
	first, second := largeBody(2200), largeBody(3600)
	clone := func(entries map[string]*filer_pb.Entry) map[string]*filer_pb.Entry {
		cloned := maps.Clone(entries)
		for key, entry := range cloned {
			cloned[key] = proto.Clone(entry).(*filer_pb.Entry)
		}
		return cloned
	}
	for _, d := range []deleteOf{
		{key: "dir/", ifMatch: fmt.Sprintf(`"%x"`, md5.Sum([]byte(first)))},
		{key: "dir/", size: "2200"},
		{key: "dir/"},
	} {
		for _, batch := range []bool{false, true} {
			answers := map[string]int{}
			for landOn := 1; ; landOn++ {
				s3a, f := newVersionedDirKeyServer(t)
				putDirKeyBody(t, s3a, "dir/", "small")
				putDirKeyBody(t, s3a, "dir/", first)
				f.mu.Lock()
				before := clone(f.entries)
				f.mu.Unlock()
				version := putDirKeyBody(t, s3a, "dir/", second)
				f.mu.Lock()
				stored := map[string]*filer_pb.Entry{}
				for key, entry := range f.entries {
					if key == "/buckets/b/dir/.versions" || before[key] == nil {
						stored[key] = entry
					}
				}
				require.Len(t, stored, 2, "the version and the pointer to it")
				f.entries = before
				calls := 0
				land := func() {
					if calls++; calls == landOn {
						maps.Copy(f.entries, clone(stored))
						f.ensureParents("/buckets/b/dir/.versions")
					}
				}
				f.beforeLookup = func(string) { land() }
				f.txnCheck = func(*filer_pb.ObjectTransactionRequest) { land() }
				f.beforeDelete = land
				f.mu.Unlock()

				code := d.send(t, s3a, batch)

				f.mu.Lock()
				landed := calls >= landOn
				f.beforeLookup, f.txnCheck, f.beforeDelete = nil, nil, nil
				f.mu.Unlock()
				if !landed {
					require.Empty(t, code)
					require.Equal(t, http.StatusNotFound, dirKeyRequest(t, s3a.GetObjectHandler, http.MethodGet, "dir/", "", "").Code)
					break
				}
				answers[code]++
				require.Contains(t, []string{"", "PreconditionFailed"}, code, "%+v, batch %v, before call %d", d, batch, landOn)
				if d == (deleteOf{key: "dir/"}) && dirKeyRequest(t, s3a.HeadObjectHandler, http.MethodHead, "dir/", "", "").Code == http.StatusNotFound {
					continue
				}
				requireDirKeyReads(t, s3a, "dir/", "", second, version)
			}
			require.Equal(t, d != (deleteOf{key: "dir/"}), answers["PreconditionFailed"] > 0)
			require.NotZero(t, answers[""])
		}
	}
}

// A filer without transactions takes plain deletes.
func TestDeleteOfADirectoryKeyStoredAsAVersionOnAnOlderFiler(t *testing.T) {
	for _, size := range []string{"", "2200"} {
		s3a, f := newVersionedDirKeyServer(t)
		putDirKeyBody(t, s3a, "dir/", largeBody(3600))
		putDirKeyBody(t, s3a, "dir/", largeBody(2200))
		f.mu.Lock()
		f.txnErr, f.txnNoApply = status.Error(codes.Unimplemented, "unknown method ObjectTransaction"), true
		f.mu.Unlock()
		require.Empty(t, deleteOf{key: "dir/", size: size}.send(t, s3a, false))
		f.mu.Lock()
		for key := range f.entries {
			require.NotContains(t, key, "/buckets/b/dir")
		}
		f.mu.Unlock()
	}
}
