//go:build !freebsd

package mount

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var storedContentMd5 = []byte("0123456789abcdef")

// stampContentDigests gives the entry the digests an S3 PUT leaves: the
// whole-content MD5, the S3 ETag (which S3 reports ahead of the MD5) and a
// checksum.
func stampContentDigests(entry *filer_pb.Entry) {
	entry.Attributes.Md5 = storedContentMd5
	if entry.Extended == nil {
		entry.Extended = map[string][]byte{}
	}
	entry.Extended[s3_constants.ExtETagKey] = []byte("30313233343536373839616263646566")
	entry.Extended[s3_constants.ExtChecksumAlgorithm] = []byte("CRC32")
	entry.Extended[s3_constants.ExtChecksumValue] = []byte("AAAAAA==")
	entry.Extended[s3_constants.ExtChecksumType] = []byte("FULL_OBJECT")
	entry.Extended["Seaweed-X-Amz-Owner"] = []byte("admin")
}

func requireContentDigestsCleared(t *testing.T, entry *filer_pb.Entry) {
	t.Helper()
	require.Nil(t, entry.Attributes.Md5)
	for _, key := range filer_pb.S3ContentDigestKeys {
		require.NotContains(t, entry.Extended, key)
	}
	// metadata that does not describe the bytes stays
	require.Equal(t, []byte("admin"), entry.Extended["Seaweed-X-Amz-Owner"])
}

// requireResizedDigest checks a size change without new bytes: the cut or
// padded chunks still name the bytes before, so the entry has an ETag of its
// own in the multipart form, and no other digest.
func requireResizedDigest(t *testing.T, entry *filer_pb.Entry) {
	t.Helper()
	require.Regexp(t, `^[0-9a-f]{32}-\d+$`, string(entry.Extended[s3_constants.ExtETagKey]))
	delete(entry.Extended, s3_constants.ExtETagKey)
	requireContentDigestsCleared(t, entry)
}

func requireContentDigestsKept(t *testing.T, entry *filer_pb.Entry) {
	t.Helper()
	require.Equal(t, storedContentMd5, entry.Attributes.Md5)
	for _, key := range filer_pb.S3ContentDigestKeys {
		require.Contains(t, entry.Extended, key)
	}
}

func openHandleWithMd5(t *testing.T, fileSize uint64) (*WFS, *FileHandle) {
	t.Helper()
	wfs, fh := newOpenFileHandle(t, fileSize)
	t.Cleanup(fh.dirtyPages.Destroy)
	stampContentDigests(fh.GetEntry().GetEntry())
	return wfs, fh
}

// The filer reports Attributes.Md5 as the content's MD5 (S3 and WebDAV
// ETags, oc:checksums) and S3 reports its stored ETag ahead of it: a change of
// the bytes through the mount drops both, and the stored S3 checksum.
func TestContentChangeClearsMd5(t *testing.T) {
	t.Run("write", func(t *testing.T) {
		wfs, fh := openHandleWithMd5(t, 10)
		in := &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 2, Size: 3}
		_, status := wfs.Write(nil, in, []byte("abc"))
		require.Equal(t, fuse.OK, status)
		requireContentDigestsCleared(t, fh.GetEntry().GetEntry())
	})
	t.Run("fallocate past the end", func(t *testing.T) {
		wfs, fh := openHandleWithMd5(t, 10)
		require.Equal(t, fuse.OK, wfs.Fallocate(nil, &fuse.FallocateIn{Fh: uint64(fh.fh), Offset: 4096, Length: 4096}))
		requireResizedDigest(t, fh.GetEntry().GetEntry())
	})
	t.Run("fallocate inside the file", func(t *testing.T) {
		wfs, fh := openHandleWithMd5(t, 10)
		require.Equal(t, fuse.OK, wfs.Fallocate(nil, &fuse.FallocateIn{Fh: uint64(fh.fh), Offset: 0, Length: 1}))
		requireContentDigestsKept(t, fh.GetEntry().GetEntry())
	})
	t.Run("copy_file_range into the file", func(t *testing.T) {
		wfs, dst := openHandleWithMd5(t, 10)
		srcInode := wfs.inodeToPath.Lookup(util.FullPath("/src.txt"), 1, false, false, 0, true)
		src, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, srcInode, &filer_pb.Entry{
			Name:       "src.txt",
			Attributes: &filer_pb.FuseAttributes{FileMode: 0100644, FileSize: 5, Inode: srcInode},
			Content:    []byte("hello"),
		}, 0, 0)
		_, status := wfs.CopyFileRange(make(chan struct{}), &fuse.CopyFileRangeIn{
			FhIn: uint64(src.fh), FhOut: uint64(dst.fh), OffIn: 1, OffOut: 0, Len: 4,
		})
		require.Equal(t, fuse.OK, status)
		requireContentDigestsCleared(t, dst.GetEntry().GetEntry())
	})
}

// getxattr reads an open handle's Extended map under the entry lock alone,
// while a write or fallocate drops the S3 digests from it.
func TestContentDigestClearRacesGetXAttr(t *testing.T) {
	wfs, fh := openHandleWithMd5(t, 10)
	header := &fuse.InHeader{NodeId: fh.inode}
	done := make(chan struct{})
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		dest := make([]byte, 64)
		for {
			select {
			case <-done:
				return
			default:
				wfs.GetXAttr(nil, header, "user.k", dest)
			}
		}
	}()
	for i := uint64(0); i < 200; i++ {
		_, status := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: i, Size: 1}, []byte("x"))
		require.Equal(t, fuse.OK, status)
		require.Equal(t, fuse.OK, wfs.Fallocate(nil, &fuse.FallocateIn{Fh: uint64(fh.fh), Offset: 4096 * (i + 1), Length: 1}))
	}
	close(done)
	wg.Wait()
	requireResizedDigest(t, fh.GetEntry().GetEntry())
}

// A write after a resize drops the ETag the resize stored.
func TestWriteDropsResizedETag(t *testing.T) {
	wfs, fh := openHandleWithMd5(t, 10)
	filer.ResetResizedDigest(fh.GetEntry().GetEntry())
	require.Contains(t, fh.GetEntry().GetEntry().Extended, s3_constants.ExtETagKey)
	_, status := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 2, Size: 3}, []byte("abc"))
	require.Equal(t, fuse.OK, status)
	requireContentDigestsCleared(t, fh.GetEntry().GetEntry())
}

func TestTruncateClearsMd5(t *testing.T) {
	for _, tc := range []struct {
		name    string
		size    uint64
		keepMd5 bool
		oTrunc  bool
		remote  bool
	}{
		{name: "shorter", size: 300},
		{name: "longer", size: 4096},
		{name: "same size", size: 768, keepMd5: true},
		{name: "open with O_TRUNC", size: 0, oTrunc: true},
		{name: "to zero, remote copy ahead of the clock", size: 0, remote: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			current := attributeAppendEntry(3)
			stampContentDigests(current)
			if tc.remote {
				current.RemoteEntry = &filer_pb.RemoteEntry{RemoteMtime: time.Now().Add(time.Hour).Unix(), RemoteSize: 768}
			}
			fake := &attributeCASFiler{entry: proto.Clone(current).(*filer_pb.Entry)}
			startFakeFiler(t, wfs, fake)
			path := util.FullPath("/dir/file")
			wfs.inodeToPath.Lookup(util.FullPath("/dir"), 1, true, false, 0, false)
			wfs.inodeToPath.Lookup(path, 1, false, false, 42, true)
			wfs.inodeToPath.MarkChildrenCached(util.FullPath("/dir"))
			require.NoError(t, wfs.metaCache.InsertEntry(context.Background(), filer.FromPbEntry("/dir", current), 1))
			local := proto.Clone(current).(*filer_pb.Entry)
			wfs.mapPbIdFromFilerToLocal(local)
			fh, _, _, _ := wfs.fhMap.AcquireFileHandle(wfs, 42, local, 0, 0)
			fh.baseEntry.Store(proto.Clone(local).(*filer_pb.Entry))
			fh.RememberPath(path)
			t.Cleanup(fh.dirtyPages.Destroy)

			if tc.oTrunc {
				require.Equal(t, fuse.OK, wfs.truncateEntry(context.Background(), path, proto.Clone(current).(*filer_pb.Entry), fh))
			} else {
				in := &fuse.SetAttrIn{}
				in.NodeId, in.Valid, in.Size = 42, fuse.FATTR_SIZE, tc.size
				require.Equal(t, fuse.OK, wfs.SetAttr(nil, in, &fuse.AttrOut{}))
			}

			fake.mu.Lock()
			defer fake.mu.Unlock()
			require.Equal(t, tc.size, fake.entry.Attributes.FileSize)
			if tc.keepMd5 {
				requireContentDigestsKept(t, fake.entry)
			} else if tc.size != 0 {
				requireResizedDigest(t, fake.entry)
			} else {
				requireContentDigestsCleared(t, fake.entry)
			}
		})
	}
}

// A rebase installs the digest of the merged entry, but not over bytes the
// handle wrote that are still on their way to chunks: the merge did not see
// them.
func TestRebaseKeepsDigestOfBufferedWrite(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		wfs, fh := newOpenFileHandle(t, 3)
		t.Cleanup(fh.dirtyPages.Destroy)
		if buffered {
			_, status := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 0, Size: 3}, []byte("abc"))
			require.Equal(t, fuse.OK, status)
		}
		sent := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
		merged := proto.Clone(sent).(*filer_pb.Entry)
		merged.Attributes.FileSize = 4096
		filer.ResetResizedDigest(merged)
		fh.rebaseEntry(merged, sent)
		entry := fh.GetEntry().GetEntry()
		require.EqualValues(t, 4096, entry.Attributes.FileSize)
		if buffered {
			require.NotContains(t, entry.Extended, s3_constants.ExtETagKey)
		} else {
			require.Equal(t, merged.Extended[s3_constants.ExtETagKey], entry.Extended[s3_constants.ExtETagKey])
		}
	}
}

// The handle's resize ETag names its own size: a peer's grow merged in over
// the handle's own bytes gets a new ETag, and none while writes are still on
// their way to chunks, where one made from the chunks would repeat the peer's.
func TestRebaseReplacesHandleDigestOfOtherContent(t *testing.T) {
	for _, buffered := range []bool{false, true} {
		wfs, fh := newOpenFileHandle(t, 3)
		t.Cleanup(fh.dirtyPages.Destroy)
		if buffered {
			_, status := wfs.Write(nil, &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 0, Size: 3}, []byte("abc"))
			require.Equal(t, fuse.OK, status)
		}
		fh.UpdateEntry(func(e *filer_pb.Entry) {
			e.Attributes.FileSize, e.Attributes.Mtime = 4096, 100
			filer.ResetResizedDigest(e)
		})
		sent := proto.Clone(fh.GetEntry().GetEntry()).(*filer_pb.Entry)
		if !buffered {
			fh.AddChunks([]*filer_pb.FileChunk{{Fid: &filer_pb.FileId{VolumeId: 1, FileKey: 7, Cookie: 1}, ETag: "MTIzNDU2Nzg5MGFiY2RlZg==", Offset: 0, Size: 3, ModifiedTsNs: 7}})
		}
		merged := proto.Clone(sent).(*filer_pb.Entry)
		merged.Attributes.FileSize, merged.Attributes.Mtime = 8192, 200
		filer.ResetResizedDigest(merged)

		fh.rebaseEntry(merged, sent)
		entry := fh.GetEntry().GetEntry()
		require.EqualValues(t, 8192, entry.Attributes.FileSize)
		etag := entry.Extended[s3_constants.ExtETagKey]
		if buffered {
			require.Nil(t, etag)
			continue
		}
		require.Regexp(t, `^[0-9a-f]{32}-\d+$`, string(etag))
		require.NotEqual(t, sent.Extended[s3_constants.ExtETagKey], etag)
		require.NotEqual(t, merged.Extended[s3_constants.ExtETagKey], etag)
	}
}
