package sftpd

import (
	"bytes"
	"context"
	"crypto/md5"
	"crypto/sha1"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"testing"
	"testing/iotest"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse/ssetest"
)

// sseS3Objects stores SSE-S3 objects in every layout S3 writes, plus one
// written in ranges, and returns their plaintext by name.
func sseS3Objects(t *testing.T, rw *rwTest) map[string][]byte {
	t.Helper()
	vol := ssetest.NewVolume(t)
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	single, parts := ssetest.Random(t, 5000), [][]byte{ssetest.Random(t, 2100), ssetest.Random(t, 999)}
	small := ssetest.Random(t, 45)
	overlapping, overlappingPlain := vol.Overlapping(t)
	entries := map[string]*filer_pb.Entry{
		"single":      vol.SinglePart(t, single, 1024, false),
		"multipart":   vol.Multipart(t, parts, 1024),
		"inline":      ssetest.Inline(t, small),
		"empty":       ssetest.Empty(t),
		"manifest":    vol.Manifest(t, vol.SinglePart(t, single, 1024, false)),
		"cipher":      vol.SinglePart(t, single, 1024, true),
		"overlapping": overlapping,
	}
	plain := map[string][]byte{
		"single":      single,
		"multipart":   append(bytes.Clone(parts[0]), parts[1]...),
		"inline":      small,
		"empty":       {},
		"manifest":    single,
		"cipher":      single,
		"overlapping": overlappingPlain,
	}
	rw.fake.mu.Lock()
	rw.fake.volume = vol.Addr()
	for name, e := range entries {
		e.Name = name
		e.Attributes.Md5 = []byte("not the plaintext") // must not be reported
		rw.fake.entries["/buckets/b/"+name] = e
	}
	rw.fake.mu.Unlock()
	return plain
}

// With SSE enabled from [s3.sse], SFTP reads the plaintext of SSE-S3 objects
// S3 stored, whole and in any range, and md5sum and sha1sum hash the plaintext.
func TestSSES3ReadsWithSSE(t *testing.T) {
	km := ssetest.UseKEK(t)
	rw := newRWTest(t, PermAll)
	rw.fs.sseKeyManager = km
	for name, want := range sseS3Objects(t, rw) {
		t.Run(name, func(t *testing.T) {
			p := "/b/" + name
			f, err := rw.client.Open(p)
			if err != nil {
				t.Fatalf("open: %v", err)
			}
			defer f.Close()
			got, err := io.ReadAll(f)
			if err != nil || !bytes.Equal(got, want) {
				t.Fatalf("download = %d bytes (err %v), want the %d plaintext bytes", len(got), err, len(want))
			}
			// ranges that start and end inside AES blocks and cross chunks
			for _, r := range [][2]int64{{0, 1}, {1, 31}, {1000, 50}, {1023, 2}, {2047, 1030}, {17, 4000}, {int64(len(want)) - 3, 10}} {
				off, n := r[0], r[1]
				if off < 0 || off >= int64(len(want)) {
					continue
				}
				buf := make([]byte, n)
				m, err := f.ReadAt(buf, off)
				end := min(off+n, int64(len(want)))
				if !bytes.Equal(buf[:m], want[off:end]) || err != nil && err != io.EOF {
					t.Fatalf("range [%d,+%d) = %d bytes (err %v), want plaintext", off, n, m, err)
				}
			}
			if len(want) < 100 {
				got, err := io.ReadAll(iotest.OneByteReader(io.NewSectionReader(f, 0, 1<<20)))
				if err != nil || !bytes.Equal(got, want) {
					t.Fatalf("one-byte reads = %q (err %v)", got, err)
				}
			}
			md5sum, sha1sum := md5.Sum(want), sha1.Sum(want)
			for cmd, sum := range map[string][]byte{"md5sum": md5sum[:], "sha1sum": sha1sum[:]} {
				var out bytes.Buffer
				if err := rw.fs.execCommand(context.Background(), &out, cmd+" "+p); err != nil {
					t.Fatalf("%s: %v", cmd, err)
				}
				if want := fmt.Sprintf("%s  %s\n", hex.EncodeToString(sum), p); out.String() != want {
					t.Fatalf("%s = %q, want %q", cmd, out.String(), want)
				}
			}
		})
	}
}

// 32 KiB reads that start deep inside MiB chunks, as SFTP clients send them,
// decrypt from the middle of the chunk. (s3_sse's tests check that each
// read fetches only its own range.)
func TestSSES3ReadsInsideLargeChunks(t *testing.T) {
	km := ssetest.UseKEK(t)
	rw := newRWTest(t, PermAll)
	rw.fs.sseKeyManager = km
	vol := ssetest.NewVolume(t)
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	plain := ssetest.Random(t, 3<<20)
	e := vol.SinglePart(t, plain, 1<<20, false)
	rw.fake.mu.Lock()
	rw.fake.volume = vol.Addr()
	rw.fake.mu.Unlock()
	ra, size, err := rw.fs.newFileReaderAt(context.Background(), "/f", e)
	if err != nil {
		t.Fatal(err)
	}
	if size != int64(len(plain)) {
		t.Fatalf("size = %d, want %d", size, len(plain))
	}
	defer ra.(io.Closer).Close()
	buf := make([]byte, 32<<10)
	for _, off := range []int64{(1 << 20) + 12345, (2 << 20) - 7, 5} {
		n, err := ra.ReadAt(buf, off)
		if err != nil || !bytes.Equal(buf[:n], plain[off:off+int64(n)]) {
			t.Fatalf("read at %d: %d bytes, %v", off, n, err)
		}
	}
}

// Without SSE enabled from [s3.sse], a KEK that S3 in the same process loaded
// changes nothing: SFTP keeps refusing SSE-S3 reads and hashes.
func TestSSES3RefusedWithoutSSE(t *testing.T) {
	ssetest.UseKEK(t)
	rw := newRWTest(t, PermAll)
	for name := range sseS3Objects(t, rw) {
		p := "/b/" + name
		if f, err := rw.client.Open(p); err == nil {
			f.Close()
			t.Errorf("%s: open succeeded without SSE enabled", name)
		} else if !isOpUnsupported(err) {
			t.Errorf("%s: open: %v, want OP_UNSUPPORTED", name, err)
		}
		for _, cmd := range []string{"md5sum", "sha1sum"} {
			var out bytes.Buffer
			if err := rw.fs.execCommand(context.Background(), &out, cmd+" "+p); !errors.Is(err, errEncryptedContent) {
				t.Errorf("%s %s = %q, %v, want it refused", cmd, name, out.String(), err)
			}
		}
	}
}

// SSE-S3 read support covers SSE-S3 reads only. SSE-KMS and SSE-C objects stay
// refused, and so do writes that keep part of an SSE-S3 object and size
// changes: SFTP does not encrypt what it writes yet, so they would replace the
// encrypted object with plaintext.
func TestSSEReadOnlyForSSES3(t *testing.T) {
	km := ssetest.UseKEK(t)
	rw := newRWTest(t, PermAll)
	rw.fs.sseKeyManager = km
	plain := sseS3Objects(t, rw)
	others := sseEntries()
	rw.fake.mu.Lock()
	for _, name := range []string{"sse-kms.bin", "sse-c.bin"} {
		rw.fake.entries["/buckets/b/"+name] = others[name]
	}
	rw.fake.mu.Unlock()
	for _, name := range []string{"sse-kms.bin", "sse-c.bin"} {
		if _, err := rw.client.Open("/b/" + name); !isOpUnsupported(err) {
			t.Errorf("%s: open: %v, want OP_UNSUPPORTED", name, err)
		}
		var out bytes.Buffer
		if err := rw.fs.execCommand(context.Background(), &out, "md5sum /b/"+name); !errors.Is(err, errEncryptedContent) {
			t.Errorf("%s: md5sum = %v, want it refused", name, err)
		}
	}

	for _, name := range []string{"single", "inline"} {
		p := "/b/" + name
		for _, c := range []struct {
			what  string
			flags int
		}{
			{"read-write", os.O_RDWR},
			{"write without truncate", os.O_WRONLY},
			{"append", os.O_WRONLY | os.O_APPEND},
		} {
			if f, err := rw.client.OpenFile(p, c.flags); err == nil {
				f.Close()
				t.Errorf("%s: %s open succeeded", name, c.what)
			} else if !isOpUnsupported(err) {
				t.Errorf("%s: %s open: %v, want OP_UNSUPPORTED", name, c.what, err)
			}
		}
		if err := rw.client.Truncate(p, 3); !isOpUnsupported(err) {
			t.Errorf("%s: setstat size: %v, want OP_UNSUPPORTED", name, err)
		}
		f, err := rw.client.Open(p)
		if err != nil {
			t.Fatalf("%s: open after refused writes: %v", name, err)
		}
		got, err := io.ReadAll(f)
		f.Close()
		if err != nil || !bytes.Equal(got, plain[name]) {
			t.Fatalf("%s: refused writes changed the object", name)
		}
	}
	if got := rw.uploads(); len(got) != 0 {
		t.Fatalf("refused writes uploaded %d bodies", len(got))
	}
}

// If a remote-only SSE-S3 entry is replaced with a larger SSE-S3 object while
// CacheRemoteObjectToLocalCluster runs, md5sum and sha1sum hash the full
// replacement plaintext rather than truncating to the initial entry's size.
func TestSSES3HashUsesResolvedRemoteReplacementSize(t *testing.T) {
	km := ssetest.UseKEK(t)
	rw := newRWTest(t, PermAll)
	rw.fs.sseKeyManager = km
	rw.fs.downloads = newDownloads(&SFTPServiceOptions{Filer: rw.fs.filerAddr, GrpcDialOption: rw.fs.grpcDialOption})
	vol := ssetest.NewVolume(t)

	initial := ssetest.Inline(t, ssetest.Random(t, 12))
	initial.Name = "obj"
	initial.Content = nil
	initial.RemoteEntry = &filer_pb.RemoteEntry{StorageName: "r", RemoteSize: 12}
	initial.Attributes.FileSize = 12

	replacementPlain := ssetest.Random(t, 50)
	replacement := vol.SinglePart(t, replacementPlain, 1024, false)
	replacement.Name = "obj"

	rw.fake.mu.Lock()
	rw.fake.volume = vol.Addr()
	rw.fake.entries["/buckets/b/obj"] = initial
	rw.fake.remote = map[string]*filer_pb.Entry{"/buckets/b/obj": replacement}
	rw.fake.mu.Unlock()

	md5sum, sha1sum := md5.Sum(replacementPlain), sha1.Sum(replacementPlain)
	for cmd, sum := range map[string][]byte{"md5sum": md5sum[:], "sha1sum": sha1sum[:]} {
		var out bytes.Buffer
		if err := rw.fs.execCommand(context.Background(), &out, cmd+" /b/obj"); err != nil {
			t.Fatalf("%s: %v", cmd, err)
		}
		if want := fmt.Sprintf("%s  /b/obj\n", hex.EncodeToString(sum)); out.String() != want {
			t.Fatalf("%s = %q, want %q", cmd, out.String(), want)
		}
		// reset to remote-only initial entry for the next hash command
		rw.fake.mu.Lock()
		rw.fake.entries["/buckets/b/obj"] = initial
		rw.fake.mu.Unlock()
	}
}
