//go:build integration

package mount

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path"
	"path/filepath"
	"strconv"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// Run against a disposable SSE-S3 bucket. The supplied identity needs
// GetObject and PutObject on the prefix, and DeleteObject for cleanup.
func TestGatewayEncryptedReplacement(t *testing.T) {
	endpoint, bucket, prefix := os.Getenv("WEED_TEST_S3_ENDPOINT"), os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX")
	if endpoint == "" || bucket == "" || prefix == "" {
		t.Skip("set WEED_TEST_S3_ENDPOINT, WEED_TEST_S3_BUCKET and WEED_TEST_S3_PREFIX")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	root := "/buckets/" + bucket
	reader := gatewayReader(t, root, endpoint)
	client, _, err := reader.gatewayClient(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	key := prefix + "/fuse-writer-test-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	original, changed := make([]byte, 131077), make([]byte, 131119)
	rand.Read(original)
	rand.Read(changed)
	write := func(payload []byte, etag string) (string, error) {
		return reader.putFileWithPlacement(ctx, root+"/"+prefix, root+"/"+key, etag, "", 0, bytes.NewReader(payload), int64(len(payload)))
	}
	base, err := write(original, "")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			t.Errorf("clean up test object: %v", err)
		}
	}()
	if _, err := write(changed, ""); err == nil {
		t.Fatal("exclusive create replaced existing object")
	}
	if _, err := write(changed, base); err != nil {
		t.Fatal(err)
	}
	if _, err := write(original, base); err == nil {
		t.Fatal("stale writer replaced new content")
	}
	got, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		t.Fatal(err)
	}
	defer got.Body.Close()
	data, err := io.ReadAll(got.Body)
	if err != nil || got.ServerSideEncryption != types.ServerSideEncryptionAes256 || !bytes.Equal(data, changed) {
		t.Fatalf("round trip mismatch: %s, %d bytes, %v", got.ServerSideEncryption, len(data), err)
	}
	t.Logf("SSE-S3 replacement retained %d bytes", len(data))
}

// TestMountedSSES3Write exercises the filesystem interface from a consumer.
// Use a disposable authenticated bucket mount with a default of AES256.
// The S3 client is an independent verifier; all mutations use the mount.
func TestMountedSSES3Write(t *testing.T) {
	mountDir := os.Getenv("WEED_TEST_MOUNT_DIR")
	bucket, prefix, endpoint := os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX"), os.Getenv("WEED_TEST_S3_ENDPOINT")
	if mountDir == "" || endpoint == "" || bucket == "" || prefix == "" {
		t.Skip("requires WEED_TEST_MOUNT_DIR and the gateway integration settings")
	}
	reader := gatewayReader(t, "/buckets/"+bucket, endpoint)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	client, _, err := reader.gatewayClient(ctx, "")
	if err != nil {
		t.Fatal(err)
	}

	for _, length := range []int{0, 65539, 5<<20 + 65553, 16 << 20, 16<<20 + 1, 32<<20 + 317} {
		t.Run(strconv.Itoa(length), func(t *testing.T) {
			payload := make([]byte, length)
			rand.Read(payload)
			f, err := os.CreateTemp(mountDir, "fuse-encrypted-write-")
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				if err := os.Remove(f.Name()); err != nil {
					t.Errorf("remove temporary file: %v", err)
				}
			})
			if _, err := f.Write(payload); err != nil {
				f.Close()
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				f.Close()
				t.Fatal(err)
			}
			if err := f.Close(); err != nil {
				t.Fatal(err)
			}
			key := prefix + "/" + filepath.Base(f.Name())
			head, err := client.HeadObject(ctx, &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: &key})
			if err != nil {
				t.Fatal(err)
			}
			if head.ServerSideEncryption != types.ServerSideEncryptionAes256 {
				t.Errorf("S3 HEAD encryption = %q, want AES256", head.ServerSideEncryption)
			}
			obj, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: aws.String(bucket), Key: &key})
			if err != nil {
				t.Fatal(err)
			}
			defer obj.Body.Close()
			s3Bytes, err := io.ReadAll(obj.Body)
			if err != nil {
				t.Fatal(err)
			}
			pvcBytes, err := os.ReadFile(f.Name())
			if err != nil {
				t.Fatal(err)
			}
			want := sha256.Sum256(payload)
			if sha256.Sum256(pvcBytes) != want || sha256.Sum256(s3Bytes) != want {
				t.Fatalf("FUSE or S3 returned different data; source SHA-256 %x", want)
			}
		})
	}
}

func TestGatewayEncryptedWriteSizes(t *testing.T) {
	endpoint, bucket, prefix := os.Getenv("WEED_TEST_S3_ENDPOINT"), os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX")
	if endpoint == "" || bucket == "" || prefix == "" {
		t.Skip("requires the disposable encrypted gateway fixture")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	root := "/buckets/" + bucket
	reader := gatewayReader(t, root, endpoint)
	client, _, err := reader.gatewayClient(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	for _, length := range []int{0, 65539, 5<<20 + 65553, 16 << 20, 16<<20 + 1, 32<<20 + 317} {
		t.Run(strconv.Itoa(length), func(t *testing.T) {
			key := prefix + "/fuse-writer-size-" + strconv.Itoa(length) + "-" + strconv.FormatInt(time.Now().UnixNano(), 10)
			object := &s3.HeadObjectInput{Bucket: aws.String(bucket), Key: &key}
			payload := make([]byte, length)
			rand.Read(payload)
			etag, err := reader.putFileWithPlacement(ctx, root+"/"+prefix, root+"/"+key, "", "", 0, bytes.NewReader(payload), int64(length))
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if _, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: object.Bucket, Key: object.Key}); err != nil {
					t.Errorf("clean up test object: %v", err)
				}
			})
			h, err := client.HeadObject(ctx, object)
			if err != nil {
				t.Fatal(err)
			}
			if h.ContentLength == nil || *h.ContentLength != int64(length) || h.ServerSideEncryption != types.ServerSideEncryptionAes256 || aws.ToString(h.ETag) != etag {
				t.Fatalf("object metadata differs: length=%v, encryption=%q", aws.ToInt64(h.ContentLength), h.ServerSideEncryption)
			}
			got, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: object.Bucket, Key: object.Key, IfMatch: aws.String(etag)})
			if err != nil {
				t.Fatal(err)
			}
			defer got.Body.Close()
			actual, err := io.ReadAll(got.Body)
			if err != nil || !bytes.Equal(payload, actual) {
				t.Fatalf("object content differs: bytes=%d, err=%v", len(actual), err)
			}
		})
	}
}

func TestGatewayMountedCollectionWrite(t *testing.T) {
	endpoint, bucket, prefix := os.Getenv("WEED_TEST_S3_ENDPOINT"), os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX")
	collection := os.Getenv("WEED_TEST_S3_COLLECTION")
	if endpoint == "" || bucket == "" || prefix == "" || collection == "" {
		t.Skip("requires a disposable gateway configured with the prefix's collection")
	}
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	root := "/buckets/" + bucket
	reader := gatewayReader(t, root, endpoint)
	client, _, err := reader.gatewayClient(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	key := prefix + "/collection-client-" + strconv.FormatInt(time.Now().UnixNano(), 10)
	data := make([]byte, 65539)
	rand.Read(data)
	if _, err = reader.putFileWithPlacement(ctx, root+"/"+prefix, root+"/"+key, "", collection, 0, bytes.NewReader(data), int64(len(data))); err != nil {
		t.Fatal(err)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key}); err != nil {
			t.Error(err)
		}
	}()
	got, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		t.Fatal(err)
	}
	defer got.Body.Close()
	body, err := io.ReadAll(got.Body)
	if err != nil || !bytes.Equal(body, data) || got.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("collection-bound write returned wrong data or encryption: %d bytes, expected %d, %v %v", len(body), len(data), got.ServerSideEncryption, err)
	}
}

// Hold only the first creator's gateway response. The second client unlinks and
// publishes a new file at the same name through the real mounted filesystem.
// Both creates, the conditional cleanup, and the peer's bytes use the live filer.
func TestMountedSSES3FailedCreatePreservesPeer(t *testing.T) {
	mountDir, filerAddr := os.Getenv("WEED_TEST_MOUNT_DIR"), os.Getenv("WEED_TEST_FILER")
	bucket, prefix := os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX")
	if mountDir == "" || filerAddr == "" || bucket == "" || prefix == "" {
		t.Skip("requires a disposable writable mount and its filer address, bucket and prefix")
	}
	dir, err := os.MkdirTemp(mountDir, "fuse-race-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.RemoveAll(dir); err != nil {
			t.Error(err)
		}
	})
	root := path.Join("/buckets", bucket, prefix, filepath.Base(dir))
	started, resume := make(chan struct{}), make(chan struct{})
	notifyStarted := sync.OnceFunc(func() { close(started) })
	unblock := sync.OnceFunc(func() { close(resume) })
	gate := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "expected mount publication", http.StatusBadRequest)
			return
		}
		notifyStarted()
		select {
		case <-resume:
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusForbidden)
		io.WriteString(w, "<Error><Code>AccessDenied</Code></Error>")
	}))
	t.Cleanup(gate.Close)
	t.Cleanup(unblock)
	reader, err := NewSSES3ReaderForMount(t.Context(), "/buckets", root, gate.URL)
	if err != nil {
		t.Fatal(err)
	}
	reader.cfg.HTTPClient = gate.Client()
	wfs, _ := newCreateTestWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.ServerAddress(filerAddr)}
	wfs.option.FilerMountRootPath = root
	wfs.option.Collection = "test-placeholder"
	wfs.option.SSES3CSIWrite, wfs.option.EagerFilerCreate, wfs.option.DefaultPermissions = true, true, true
	wfs.option.SSES3Reader = reader
	wfs.inodeToPath = NewInodeToPath(util.FullPath(root), 0)
	wfs.inodeToPath.MarkChildrenCached(util.FullPath(root))
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	done := make(chan fuse.Status, 1)
	go func() {
		var out fuse.CreateOut
		done <- wfs.Create(ctx.Done(), createIn(syscall.O_CREAT|syscall.O_EXCL|syscall.O_RDWR), "peer", &out)
	}()
	select {
	case <-started:
	case result := <-done:
		t.Fatalf("create returned before gateway publication: %v", result)
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	name := filepath.Join(dir, "peer")
	for {
		err = os.Remove(name)
		if !os.IsNotExist(err) {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal(ctx.Err())
		case <-time.After(10 * time.Millisecond):
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	want := make([]byte, 65539)
	rand.Read(want)
	f, err := os.OpenFile(name, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
	if err != nil {
		t.Fatal(err)
	}
	_, writeErr := f.Write(want)
	closeErr := f.Close()
	if writeErr != nil || closeErr != nil {
		t.Fatalf("peer publication: write %v, close %v", writeErr, closeErr)
	}
	unblock()
	select {
	case result := <-done:
		if result != fuse.EACCES {
			t.Fatalf("failed create = %v, want EACCES", result)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	got, err := os.ReadFile(name)
	if err != nil || sha256.Sum256(got) != sha256.Sum256(want) {
		t.Fatalf("peer file did not survive conditional cleanup: %v", err)
	}
}

// Measure one sequential write and its durable publication on a real mount.
// The fixed input buffer and unlink are outside the timed interval.
func BenchmarkMountedSSES3SequentialWrite(b *testing.B) {
	dir := os.Getenv("WEED_TEST_MOUNT_DIR")
	if dir == "" {
		b.Skip("set WEED_TEST_MOUNT_DIR to a disposable writable SSE-S3 mount")
	}
	block := make([]byte, 1<<20)
	rand.Read(block)
	for _, mib := range []int{8, 16, 32, 64, 128} {
		b.Run(strconv.Itoa(mib)+"MiB", func(b *testing.B) {
			b.SetBytes(int64(mib) << 20)
			for range b.N {
				f, err := os.CreateTemp(dir, "fuse-bench-")
				if err != nil {
					b.Fatal(err)
				}
				for range mib {
					if _, err = f.Write(block); err != nil {
						break
					}
				}
				if err == nil {
					err = f.Sync()
				}
				closeErr := f.Close()
				b.StopTimer()
				removeErr := os.Remove(f.Name())
				if err != nil || closeErr != nil || removeErr != nil {
					b.Fatalf("write/sync %v, close %v, cleanup %v", err, closeErr, removeErr)
				}
				b.StartTimer()
			}
		})
	}
}
