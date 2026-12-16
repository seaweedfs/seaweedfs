//go:build integration

package mount

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"golang.org/x/sys/unix"
)

// Upload through a separate S3 client so the mount has never seen the plaintext.
// The disposable prefix needs S3 PUT, HEAD and DELETE even on a read-only mount.
// The test user also needs Unix read permission on files created through S3.
func TestMountedSSES3ReadExistingObject(t *testing.T) {
	dir, endpoint := os.Getenv("WEED_TEST_MOUNT_DIR"), os.Getenv("WEED_TEST_S3_ENDPOINT")
	bucket, prefix := os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX")
	if dir == "" {
		t.Skip("set WEED_TEST_MOUNT_DIR to a disposable mounted S3 prefix")
	}
	if bucket == "" || prefix == "" || endpoint == "" {
		t.Fatal("set WEED_TEST_S3_BUCKET, WEED_TEST_S3_PREFIX and WEED_TEST_S3_ENDPOINT")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil {
		t.Fatal(err)
	}
	if fs.Type != unix.FUSE_SUPER_MAGIC {
		t.Fatal("WEED_TEST_MOUNT_DIR must be on a FUSE filesystem")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	cfg, err := config.LoadDefaultConfig(ctx, config.WithDefaultRegion("us-east-1"))
	if err != nil {
		t.Fatal(err)
	}
	client := s3.NewFromConfig(cfg, func(o *s3.Options) {
		o.BaseEndpoint, o.UsePathStyle = &endpoint, true
	})
	name := "sse-read-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	key := prefix + "/" + name
	payload := make([]byte, 16<<20+317)
	rand.Read(payload)
	want := sha256.Sum256(payload)
	put, err := client.PutObject(ctx, &s3.PutObjectInput{
		Bucket: &bucket, Key: &key, Body: bytes.NewReader(payload),
		ServerSideEncryption: types.ServerSideEncryptionAes256, IfNoneMatch: aws.String("*"),
	})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 15*time.Second)
		defer stop()
		if _, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key, IfMatch: put.ETag}); err != nil {
			t.Errorf("clean up S3 fixture: %v", err)
		}
	}()
	head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: &bucket, Key: &key, IfMatch: put.ETag})
	if err != nil {
		t.Fatal(err)
	}
	if head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatal("expected an SSE-S3 object")
	}

	file := filepath.Join(dir, name)
	f, err := os.Open(file)
	if err != nil {
		var st unix.Stat_t
		if os.IsPermission(err) && unix.Stat(file, &st) == nil {
			t.Logf("reader uid=%d gid=%d, object uid=%d gid=%d mode=%#o", os.Geteuid(), os.Getegid(), st.Uid, st.Gid, st.Mode&0o777)
		}
		t.Fatal(err)
	}
	defer f.Close()
	const off = 16<<20 - 13
	buf := make([]byte, 128)
	if _, err := f.ReadAt(buf, off); err != nil || !bytes.Equal(buf, payload[off:off+len(buf)]) {
		t.Fatalf("FUSE range mismatch across 16 MiB boundary (err=%v)", err)
	}
	hash := sha256.New()
	n, err := io.Copy(hash, f)
	if err != nil || n != int64(len(payload)) || !bytes.Equal(hash.Sum(nil), want[:]) {
		t.Fatalf("FUSE read mismatch: %d bytes, err=%v", n, err)
	}
}

// A new file has an encrypted empty revision before the first data write.
// A failed first write must leave no name once FUSE delivers RELEASE.
func TestMountedSSES3FailedFirstWrite(t *testing.T) {
	dir := os.Getenv("WEED_TEST_SSE_QUOTA_DIR")
	if dir == "" {
		t.Skip("requires a separate disposable 4 MiB SSE-S3 mount")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil || fs.Type != unix.FUSE_SUPER_MAGIC {
		t.Fatalf("expected a FUSE mount: %v", err)
	}
	f, err := os.CreateTemp(dir, "failed-first-write-")
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.WriteAt([]byte{1}, 4<<20)
	syncErr := f.Sync()
	closeErr := f.Close()
	if !errors.Is(writeErr, unix.ENOSPC) || !errors.Is(syncErr, unix.ENOSPC) || !errors.Is(closeErr, unix.ENOSPC) {
		t.Fatalf("expected ENOSPC on write, sync and close: %v, %v, %v", writeErr, syncErr, closeErr)
	}
	deadline := time.Now().Add(15 * time.Second)
	for {
		_, err := os.Stat(f.Name())
		if errors.Is(err, os.ErrNotExist) {
			return
		}
		if err != nil || time.Now().After(deadline) {
			t.Fatalf("expected ENOENT after failed first write, got %v", err)
		}
		time.Sleep(50 * time.Millisecond)
	}
}

// Use a dedicated, otherwise empty collection with -collectionQuotaMB=4.
// A second dirty handle consumes space temporarily, so the last write
// would fit again if the first handle forgot its failed middle write.
func TestMountedSSES3FailedMiddleWrite(t *testing.T) {
	dir := os.Getenv("WEED_TEST_SSE_QUOTA_DIR")
	if dir == "" {
		t.Skip("requires a separate disposable 4 MiB SSE-S3 mount")
	}
	var fs unix.Statfs_t
	if err := unix.Statfs(dir, &fs); err != nil || fs.Type != unix.FUSE_SUPER_MAGIC {
		t.Fatalf("expected a FUSE mount: %v", err)
	}
	create := func() *os.File {
		f, err := os.CreateTemp(dir, "failed-write-")
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			f.Close()
			if err := os.Remove(f.Name()); err != nil {
				t.Error(err)
			}
		})
		return f
	}
	file := create()
	original := make([]byte, 64<<10)
	rand.Read(original)
	if _, err := file.Write(original); err != nil {
		t.Fatal(err)
	}
	if err := file.Sync(); err != nil {
		t.Fatal(err)
	}
	other := create()
	if _, err := other.Write(make([]byte, 3<<20)); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt([]byte{original[0] ^ 1}, 0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(original, 1200<<10); !errors.Is(err, unix.ENOSPC) {
		t.Fatalf("expected middle write to fail with ENOSPC: %v", err)
	}
	if err := other.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := other.WriteAt(original, 1400<<10); err != nil {
		t.Fatalf("control write did not fit after quota release: %v", err)
	}
	if err := other.Truncate(0); err != nil {
		t.Fatal(err)
	}
	if _, err := file.WriteAt(original, 1400<<10); err == nil {
		t.Fatal("extended file across a failed write")
	}
	if err := file.Sync(); err == nil {
		t.Error("fsync forgot the failure")
	}
	if err := file.Close(); err == nil {
		t.Error("close forgot the failure")
	}
	got, err := os.ReadFile(file.Name())
	if err != nil || sha256.Sum256(got) != sha256.Sum256(original) {
		t.Fatalf("reopen lost the committed file: %v, size %d", err, len(got))
	}
}
