package filer

import (
	"context"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestBucketNameIsClaimedBeforeTheBucketIsMade(t *testing.T) {
	store := newStubFilerStore()
	f := newTestFiler(t, store, nil)
	f.DirBucketsPath = "/buckets"
	taken := map[string]bool{"theirs": true}
	var claims []string
	f.ClaimBucketName = func(_ context.Context, bucket string) error {
		claims = append(claims, bucket)
		if taken[bucket] {
			return filer_pb.ErrBucketNameTaken
		}
		return nil
	}
	create := func(path string, mode os.FileMode) error {
		return f.CreateEntry(context.Background(), &Entry{FullPath: util.FullPath(path), Attr: Attr{Mode: mode}}, nil, false, false, nil, false, 255)
	}
	const dir, file = os.ModeDir | 0755, os.FileMode(0644)

	for _, path := range []string{"/buckets/theirs", "/buckets/theirs/a/b.jpg"} {
		mode := file
		if path == "/buckets/theirs" {
			mode = dir
		}
		require.ErrorIs(t, create(path, mode), filer_pb.ErrBucketNameTaken)
		require.Nil(t, store.getEntry(path), "%s was stored", path)
		require.Nil(t, store.getEntry("/buckets/theirs"))
	}

	claims = nil
	require.NoError(t, create("/buckets/ours", dir))
	require.Equal(t, []string{"ours"}, claims)
	require.NoError(t, create("/buckets/ours/a.jpg", file))
	require.NoError(t, create("/buckets/ours/b/c.jpg", file))
	require.NoError(t, create("/buckets/ours", dir))
	require.NoError(t, create("/buckets/.system/x", file))
	require.NoError(t, create("/other/theirs", dir))
	require.Equal(t, []string{"ours"}, claims, "claimed for a bucket that is there, or for none")

	require.NoError(t, create("/buckets/by-a-file/a.jpg", file))
	require.Contains(t, claims, "by-a-file")
	require.NotNil(t, store.getEntry("/buckets/by-a-file"))
}

// A mount asks to skip the parents, and a file can have the path of a bucket.
func TestBucketNameIsClaimedBeforeAnEntryBelowIt(t *testing.T) {
	const file = os.FileMode(0644)
	for _, skipParents := range []bool{false, true} {
		for _, fileThere := range []bool{false, true} {
			store := newStubFilerStore()
			f := newTestFiler(t, store, nil)
			f.DirBucketsPath = "/buckets"
			if fileThere {
				require.NoError(t, store.InsertEntry(context.Background(), &Entry{FullPath: "/buckets/docs", Attr: Attr{Mode: file}}))
			}
			taken := true
			f.ClaimBucketName = func(context.Context, string) error {
				if taken {
					return filer_pb.ErrBucketNameTaken
				}
				return nil
			}
			create := func() error {
				return f.CreateEntry(context.Background(), &Entry{FullPath: "/buckets/docs/a.jpg", Attr: Attr{Mode: file}}, nil, false, false, nil, skipParents, 255)
			}
			require.ErrorIs(t, create(), filer_pb.ErrBucketNameTaken)
			require.Nil(t, store.getEntry("/buckets/docs/a.jpg"))
			holder := &Entry{FullPath: "/buckets/docs/a.jpg", Attr: Attr{Mode: file}}
			require.ErrorIs(t, f.EnsureParentDirectories(context.Background(), holder, false), filer_pb.ErrBucketNameTaken)
			if fileThere {
				require.False(t, store.getEntry("/buckets/docs").IsDirectory())
			}

			taken = false
			require.NoError(t, create())
			require.NoError(t, f.EnsureParentDirectories(context.Background(), holder, false))
			require.True(t, store.getEntry("/buckets/docs").IsDirectory())
		}
	}
}

func TestForgetABucketThatAnotherFilerDeleted(t *testing.T) {
	f := newTestFiler(t, newStubFilerStore(), nil)
	f.DirBucketsPath = "/buckets"
	f.knownBuckets.Store("b", true)
	f.onBucketEvents(&filer_pb.SubscribeMetadataResponse{Directory: "/buckets", EventNotification: &filer_pb.EventNotification{OldEntry: &filer_pb.Entry{Name: "b", IsDirectory: true}}})
	_, known := f.knownBuckets.Load("b")
	require.False(t, known)
}
