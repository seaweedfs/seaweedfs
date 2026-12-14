package sftpd

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"testing"

	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// sseEntries are objects the S3 gateway stored encrypted. Their stored bytes
// are ciphertext, here "CIPHER".
func sseEntries() map[string]*filer_pb.Entry {
	attrs := func() *filer_pb.FuseAttributes { return &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644} }
	return map[string]*filer_pb.Entry{
		"sse-s3.bin": {Name: "sse-s3.bin", Content: []byte("CIPHER"), Attributes: attrs(), Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmAES256),
			s3_constants.SeaweedFSSSES3Key:       []byte("key"),
		}},
		"sse-kms.bin": {Name: "sse-kms.bin", Content: []byte("CIPHER"), Attributes: attrs(), Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryption: []byte(s3_constants.SSEAlgorithmKMS),
			s3_constants.SeaweedFSSSEKMSKey:      []byte("key"),
		}},
		"sse-c.bin": {Name: "sse-c.bin", Content: []byte("CIPHER"), Attributes: attrs(), Extended: map[string][]byte{
			s3_constants.AmzServerSideEncryptionCustomerAlgorithm: []byte("AES256"),
			s3_constants.SeaweedFSSSEIV:                           []byte("iv"),
		}},
	}
}

func isOpUnsupported(err error) bool {
	var status *sftp.StatusError
	return errors.As(err, &status) && status.FxCode() == sftp.ErrSSHFxOpUnsupported
}

// SFTP must not serve the ciphertext of an S3-encrypted object, and must not
// start a write from it: storing those bytes as plain data drops the key
// metadata, so not even S3 could read the object afterwards. A truncating
// write replaces the object, as an S3 PUT would; metadata changes other than
// the size stay allowed. A mount refuses the same reads.
func TestEncryptedObjectsRefused(t *testing.T) {
	for name, entry := range sseEntries() {
		t.Run(name, func(t *testing.T) {
			rw := newRWTest(t, PermAll)
			rw.fake.mu.Lock()
			rw.fake.entries["/buckets/b/"+name] = entry
			rw.fake.mu.Unlock()
			p := "/b/" + name

			for _, c := range []struct {
				what  string
				flags int
			}{
				{"read", os.O_RDONLY},
				{"read-write", os.O_RDWR},
				{"write without truncate", os.O_WRONLY},
				{"append", os.O_WRONLY | os.O_APPEND},
			} {
				f, err := rw.client.OpenFile(p, c.flags)
				if err == nil {
					_ = f.Close()
					t.Fatalf("%s open succeeded", c.what)
				}
				if !isOpUnsupported(err) {
					t.Fatalf("%s open: %v, want OP_UNSUPPORTED", c.what, err)
				}
			}
			if got := rw.uploads(); len(got) != 0 {
				t.Fatalf("refused opens uploaded %q", got)
			}
			rw.fake.mu.Lock()
			kept := rw.fake.entries["/buckets/b/"+name]
			rw.fake.mu.Unlock()
			if kept.SSEType() == filer_pb.SSEType_NONE || string(kept.Content) != "CIPHER" {
				t.Fatalf("refused opens changed the object: %v", kept)
			}

			for _, size := range []int64{0, 3, 12} {
				if err := rw.client.Truncate(p, size); !isOpUnsupported(err) {
					t.Fatalf("setstat size %d: %v, want OP_UNSUPPORTED", size, err)
				}
			}
			rw.fake.mu.Lock()
			updates := rw.fake.updates
			rw.fake.mu.Unlock()
			if updates != 0 {
				t.Fatalf("refused setstat sent %d updates", updates)
			}
			if err := rw.client.Chmod(p, 0o600); err != nil {
				t.Fatalf("chmod: %v", err)
			}
			rw.fake.mu.Lock()
			sent := rw.fake.lastUpdate.GetEntry()
			rw.fake.mu.Unlock()
			if sent.SSEType() != entry.SSEType() || sent.Attributes.FileSize != 6 || os.FileMode(sent.Attributes.FileMode).Perm() != 0o600 {
				t.Fatalf("chmod sent %v, want the same encrypted object with mode 0600", sent)
			}

			// md5sum would otherwise answer from the stored MD5
			rw.fake.mu.Lock()
			entry.Attributes.Md5 = []byte("0123456789abcdef")
			rw.fake.mu.Unlock()
			for _, cmd := range []string{"md5sum", "sha1sum"} {
				var out bytes.Buffer
				if err := rw.fs.execCommand(context.Background(), &out, cmd+" "+p); !errors.Is(err, errEncryptedContent) {
					t.Fatalf("%s = %q, %v, want it refused", cmd, out.String(), err)
				}
			}

			f, err := rw.client.OpenFile(p, os.O_WRONLY|os.O_TRUNC)
			if err != nil {
				t.Fatalf("truncating open: %v", err)
			}
			if _, err := f.Write([]byte("plain")); err != nil {
				t.Fatalf("write: %v", err)
			}
			if err := f.Close(); err != nil {
				t.Fatalf("close: %v", err)
			}
			if got := rw.uploads(); len(got) != 1 || got[0] != "plain" {
				t.Fatalf("truncating write uploaded %q, want %q", got, "plain")
			}
			r, err := rw.client.Open(p)
			if err != nil {
				t.Fatalf("open the replaced object: %v", err)
			}
			defer r.Close()
			if got, err := io.ReadAll(r); err != nil || string(got) != "plain" {
				t.Fatalf("replaced object reads %q, %v", got, err)
			}
		})
	}
}

// The filer answers a remote download with the path's current entry. If S3
// replaced the remote-only file with an encrypted object in the meantime,
// SFTP must refuse it instead of reading its ciphertext.
func TestEncryptedReplacementOfRemoteOnlyRefused(t *testing.T) {
	rw := newRWTest(t, PermAll)
	remote := &filer_pb.RemoteEntry{RemoteSize: 6}
	replaced := sseEntries()["sse-s3.bin"]
	replaced.Name = "remote"
	rw.fake.mu.Lock()
	rw.fake.entries["/buckets/b/remote"] = &filer_pb.Entry{Name: "remote", Attributes: &filer_pb.FuseAttributes{FileSize: 6, FileMode: 0o644}, RemoteEntry: remote}
	rw.fake.remote = map[string]*filer_pb.Entry{"/buckets/b/remote": replaced}
	rw.fake.mu.Unlock()
	f, err := rw.client.Open("/b/remote")
	if err == nil {
		got, _ := io.ReadAll(f)
		_ = f.Close()
		t.Fatalf("open succeeded and read %q, want OP_UNSUPPORTED", got)
	}
	if !isOpUnsupported(err) {
		t.Fatalf("open: %v, want OP_UNSUPPORTED", err)
	}
}
