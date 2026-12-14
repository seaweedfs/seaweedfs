package mount

import (
	"bytes"
	"context"
	"syscall"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestNativeReadSSES3(t *testing.T) {
	content := []byte("test payload")
	header := s3_constants.AmzServerSideEncryption
	key := s3_constants.SeaweedFSSSES3Key
	kmsKey := s3_constants.SeaweedFSSSEKMSKey
	customer := s3_constants.AmzServerSideEncryptionCustomerAlgorithm
	iv := s3_constants.SeaweedFSSSEIV
	for _, tc := range []struct {
		name     string
		extended map[string][]byte
		chunks   []*filer_pb.FileChunk
		reader   bool
		want     fuse.Status
	}{
		{name: "plain", want: fuse.OK},
		{name: "stale algorithm header", extended: map[string][]byte{header: []byte("AES256")}, want: fuse.OK},
		{name: "native cipher key", chunks: []*filer_pb.FileChunk{{CipherKey: []byte("native test key")}}, want: fuse.OK},
		{name: "object metadata", extended: map[string][]byte{header: []byte("AES256"), key: []byte("test metadata")}, want: fuse.ENOTSUP},
		{name: "multipart chunk metadata", chunks: []*filer_pb.FileChunk{{}, {SseType: filer_pb.SSEType_SSE_S3, SseMetadata: []byte("test metadata")}}, want: fuse.ENOTSUP},
		{name: "stale kms header", extended: map[string][]byte{header: []byte("aws:kms")}, want: fuse.OK},
		{name: "kms object metadata", extended: map[string][]byte{header: []byte("aws:kms"), kmsKey: []byte("test metadata")}, reader: true, want: fuse.ENOTSUP},
		{name: "kms chunk metadata", chunks: []*filer_pb.FileChunk{{SseType: filer_pb.SSEType_SSE_KMS, SseMetadata: []byte("test metadata")}}, reader: true, want: fuse.ENOTSUP},
		{name: "sse-c object metadata", extended: map[string][]byte{customer: []byte("AES256"), iv: []byte("test iv")}, reader: true, want: fuse.ENOTSUP},
		{name: "sse-c chunk metadata", chunks: []*filer_pb.FileChunk{{SseType: filer_pb.SSEType_SSE_C, SseMetadata: []byte("test metadata")}}, reader: true, want: fuse.ENOTSUP},
		{name: "sse-s3 object with a kms part", extended: map[string][]byte{header: []byte("AES256"), key: []byte("test metadata")}, chunks: []*filer_pb.FileChunk{{SseType: filer_pb.SSEType_SSE_S3}, {SseType: filer_pb.SSEType_SSE_KMS}}, reader: true, want: fuse.ENOTSUP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.openMtimeCache = make(map[uint64][2]int64)
			if tc.reader {
				wfs.option.SSES3Reader = gatewayReader(t, "")
			}
			inode := wfs.inodeToPath.Lookup(util.FullPath("/file"), 1, false, false, 0, false)
			entry := &filer_pb.Entry{Name: "file", Attributes: &filer_pb.FuseAttributes{FileSize: uint64(len(content)), FileMode: 0o644}, Content: content}
			fh, id, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, entry, 0, 0)
			defer wfs.ReleaseHandle(id)

			read := &fuse.ReadIn{InHeader: fuse.InHeader{NodeId: inode}, Fh: uint64(id), Offset: 1, Size: 4}
			buf := make([]byte, read.Size)
			if _, status := wfs.Read(nil, read, buf); status != fuse.OK {
				t.Fatalf("initial read: %v", status)
			}
			// A reader may already hold the inode when S3 replaces the object.
			fh.SetEntry(&filer_pb.Entry{Name: "file", Attributes: entry.Attributes, Content: content, Extended: tc.extended, Chunks: tc.chunks})
			clear(buf)
			data, status := wfs.Read(nil, read, buf)
			if status != tc.want {
				t.Fatalf("read status = %v, want %v", status, tc.want)
			}
			if tc.want == fuse.OK {
				if !bytes.Equal(buf, content[1:5]) {
					t.Errorf("read = %q, want %q", buf, content[1:5])
				}
			} else if data != nil || !bytes.Equal(buf, make([]byte, len(buf))) {
				t.Error("unsupported read returned file bytes")
			}

			out := &fuse.OpenOut{}
			status = wfs.Open(nil, &fuse.OpenIn{InHeader: read.InHeader, Flags: syscall.O_RDONLY}, out)
			if status == fuse.OK {
				defer wfs.ReleaseHandle(FileHandleId(out.Fh))
			}
			if status != tc.want {
				t.Errorf("open status = %v, want %v", status, tc.want)
			}
			if tc.want == fuse.ENOTSUP {
				copyRange := &fuse.CopyFileRangeIn{InHeader: read.InHeader, FhIn: uint64(id), FhOut: uint64(id), Len: 1}
				if n, status := wfs.CopyFileRange(nil, copyRange); n != 0 || status != fuse.ENOTSUP {
					t.Errorf("copy = (%d, %v), want (0, ENOTSUP)", n, status)
				}
			}
		})
	}
}

func TestTruncateClearsS3Encryption(t *testing.T) {
	for _, tc := range []struct {
		size   uint64
		status fuse.Status
		want   filer_pb.SSEType
	}{
		// A new size would cut the ciphertext or pad it with plain zeros.
		{size: 4, status: fuse.ENOTSUP, want: filer_pb.SSEType_SSE_KMS},
		{size: 12, status: fuse.ENOTSUP, want: filer_pb.SSEType_SSE_KMS},
		// the current size changes nothing
		{size: 8, status: fuse.OK, want: filer_pb.SSEType_SSE_KMS},
		{size: 0, status: fuse.OK, want: filer_pb.SSEType_NONE},
	} {
		wfs, inode, fh := newUnlinkedOpenFile(t)
		fh.entry.SetEntry(sseKMSEntry())
		if got := fh.GetEntry().sseType(); got != filer_pb.SSEType_SSE_KMS {
			t.Fatalf("before truncate: sse = %v", got)
		}
		if status := truncateTo(wfs, inode, tc.size); status != tc.status {
			t.Fatalf("truncate to %d: %v, want %v", tc.size, status, tc.status)
		}
		if got := fh.GetEntry().sseType(); got != tc.want {
			t.Errorf("truncate to %d: sse = %v, want %v", tc.size, got, tc.want)
		}
	}
}

func sseKMSEntry() *filer_pb.Entry {
	return &filer_pb.Entry{
		Name:       "file",
		Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: 8},
		Extended:   map[string][]byte{s3_constants.AmzServerSideEncryption: []byte("aws:kms"), s3_constants.SeaweedFSSSEKMSKey: []byte("test metadata")},
		Chunks:     []*filer_pb.FileChunk{{FileId: "1,01", Size: 8, SseType: filer_pb.SSEType_SSE_KMS}},
	}
}

func truncateTo(wfs *WFS, inode, size uint64) fuse.Status {
	in := &fuse.SetAttrIn{}
	in.NodeId = inode
	in.Valid = fuse.FATTR_SIZE
	in.Size = size
	return wfs.SetAttr(nil, in, &fuse.AttrOut{})
}

// Writes into an S3 object's ciphertext corrupt it: S3 keeps the key
// metadata and decrypts the plain bytes into garbage. So writes, growing
// fallocates and copies into it are refused until a truncate to zero has
// dropped the encryption with the content.
func TestWritesIntoS3EncryptedObjectsRefused(t *testing.T) {
	wfs, inode, fh := newUnlinkedOpenFile(t)
	fh.entry.SetEntry(sseKMSEntry())

	write := &fuse.WriteIn{Fh: uint64(fh.fh), Offset: 2, Size: 2}
	if n, status := wfs.Write(nil, write, []byte("xx")); n != 0 || status != fuse.ENOTSUP {
		t.Errorf("write = (%d, %v), want (0, ENOTSUP)", n, status)
	}
	if status := wfs.Fallocate(nil, &fuse.FallocateIn{Fh: uint64(fh.fh), Length: 16}); status != fuse.ENOTSUP {
		t.Errorf("growing fallocate = %v, want ENOTSUP", status)
	}

	// a plain source in the same mount, copied into the encrypted file
	src := &FileHandle{fh: 2, inode: 43, wfs: wfs, entry: &LockedEntry{Entry: &filer_pb.Entry{Name: "src", Attributes: &filer_pb.FuseAttributes{FileMode: 0o644, FileSize: 4}, Content: []byte("data")}}}
	wfs.fhMap.inode2fh[src.inode] = src
	wfs.fhMap.fh2inode[src.fh] = src.inode
	copyIn := &fuse.CopyFileRangeIn{FhIn: uint64(src.fh), FhOut: uint64(fh.fh), Len: 4}
	copyIn.NodeId = src.inode
	if n, status := wfs.CopyFileRange(nil, copyIn); n != 0 || status != fuse.ENOTSUP {
		t.Errorf("copy into = (%d, %v), want (0, ENOTSUP)", n, status)
	}
	if fh.dirtyPages.HasWrites() || fh.GetEntry().GetEntry().Attributes.FileSize != 8 {
		t.Fatal("a refused write changed the file")
	}

	if status := truncateTo(wfs, inode, 0); status != fuse.OK {
		t.Fatalf("truncate to 0: %v", status)
	}
	if n, status := wfs.Write(nil, write, []byte("xx")); n != 2 || status != fuse.OK {
		t.Errorf("write after truncate = (%d, %v), want (2, OK)", n, status)
	}
}

// With -writebackCache the kernel answers write() from its page cache and
// sends the write later, so a refused write would look written. Opening an
// encrypted file for writing bypasses the cache, through open and through
// create of a name that exists, which also refuses reads as open does.
func TestOpenOfS3EncryptedObject(t *testing.T) {
	for _, tc := range []struct {
		name   string
		create bool
		flags  uint32
		want   fuse.Status
	}{
		{name: "open write-only", flags: syscall.O_WRONLY, want: fuse.OK},
		{name: "create write-only", create: true, flags: syscall.O_WRONLY | syscall.O_APPEND, want: fuse.OK},
		{name: "open read-write", flags: syscall.O_RDWR, want: fuse.ENOTSUP},
		{name: "create read-write", create: true, flags: syscall.O_RDWR, want: fuse.ENOTSUP},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wfs := newInvalidateTestWFS(t)
			wfs.openMtimeCache = make(map[uint64][2]int64)
			entry := sseKMSEntry()
			inode := wfs.inodeToPath.Lookup(util.FullPath("/file"), entry.Attributes.Crtime, false, false, 0, true)
			_, id, _, _ := wfs.fhMap.AcquireFileHandle(wfs, inode, entry, 0, 0)
			defer wfs.ReleaseHandle(id)

			var status fuse.Status
			var fh uint64
			var openFlags uint32
			if tc.create {
				out := &fuse.CreateOut{}
				status = wfs.openExistingForCreate(context.Background(), &fuse.CreateIn{Flags: tc.flags}, util.FullPath("/file"), entry, out)
				fh, openFlags = out.Fh, out.OpenFlags
			} else {
				out := &fuse.OpenOut{}
				status = wfs.Open(nil, &fuse.OpenIn{InHeader: fuse.InHeader{NodeId: inode}, Flags: tc.flags}, out)
				fh, openFlags = out.Fh, out.OpenFlags
			}
			if status != tc.want {
				t.Fatalf("status = %v, want %v", status, tc.want)
			}
			if status != fuse.OK {
				// a refused create gives the kernel no entry to forget
				if got := wfs.inodeToPath.inode2path[inode].nlookup; got != 1 {
					t.Errorf("nlookup = %d after a refusal, want 1", got)
				}
				return
			}
			defer wfs.ReleaseHandle(FileHandleId(fh))
			if openFlags&fuse.FOPEN_DIRECT_IO == 0 {
				t.Errorf("open flags = %#x, want FOPEN_DIRECT_IO", openFlags)
			}
		})
	}
}
