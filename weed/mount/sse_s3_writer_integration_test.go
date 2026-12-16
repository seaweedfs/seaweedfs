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
	"slices"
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
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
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
		return reader.putMountFile(ctx, root+"/"+prefix, root+"/"+key, etag, "", 0, bytes.NewReader(payload), int64(len(payload)), nil)
	}
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		_, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
		if err != nil {
			t.Errorf("clean up test object: %v", err)
		}
	}()
	base, err := write(original, "")
	if err != nil {
		t.Fatal(err)
	}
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

// Run only on an explicitly opted-in, disposable Linux mount. The Filer
// and gateway are independent observers of the actual filesystem writes.
func TestMountedSSES3IncrementalWrite(t *testing.T) {
	if os.Getenv("WEED_TEST_S3_INCREMENTAL") != "1" {
		t.Skip("requires -sseS3Write.incremental")
	}
	dir, addr := os.Getenv("WEED_TEST_MOUNT_DIR"), os.Getenv("WEED_TEST_FILER")
	bucket, prefix, endpoint := os.Getenv("WEED_TEST_S3_BUCKET"), os.Getenv("WEED_TEST_S3_PREFIX"), os.Getenv("WEED_TEST_S3_ENDPOINT")
	if dir == "" || addr == "" || bucket == "" || prefix == "" || endpoint == "" {
		t.Fatal("missing disposable mount, Filer or S3 settings")
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	f, err := os.CreateTemp(dir, "incremental-*")
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := os.Remove(f.Name()); err != nil {
			t.Error(err)
		}
	}()
	defer f.Close()
	key := path.Join(prefix, filepath.Base(f.Name()))
	wfs, _ := newCreateTestWFS(t)
	wfs.option.FilerAddresses = []pb.ServerAddress{pb.ServerAddress(addr)}
	lookup := func() []*filer_pb.FileChunk {
		t.Helper()
		entry, _, err := wfs.lookupFilerEntry(ctx, util.FullPath(path.Join("/buckets", bucket, key)))
		if err != nil {
			t.Fatal(err)
		}
		for _, c := range entry.Chunks {
			if c.SseType != filer_pb.SSEType_SSE_S3 || len(c.SseMetadata) == 0 || c.IsChunkManifest {
				t.Fatal("expected flat SSE-S3 chunks")
			}
		}
		return entry.Chunks
	}
	body := make([]byte, 17<<20+33)
	rand.Read(body)
	syncWrite := func(b []byte, off int64) {
		t.Helper()
		if _, err := f.WriteAt(b, off); err != nil {
			t.Fatal(err)
		}
		if err := f.Sync(); err != nil {
			t.Fatal(err)
		}
	}
	syncWrite(body, 0)
	before := lookup()
	if len(before) < 3 || before[1].Size < 8192 {
		t.Fatal("use -filer.maxMB=4 or 8")
	}
	start := before[1].Offset + 123
	rand.Read(body[start : start+4096])
	syncWrite(body[start:start+4096], start)
	edited := lookup()
	if len(edited) != len(before) {
		t.Fatal("edit changed chunk count")
	}
	for i, c := range before {
		if (c.GetFileIdString() != edited[i].GetFileIdString()) != (i == 1) {
			t.Fatalf("wrong file ID change at chunk %d", i)
		}
	}
	tail := make([]byte, 1<<20)
	rand.Read(tail)
	syncWrite(tail, int64(len(body)))
	body = append(body, tail...)
	appended := lookup()
	if len(appended) != len(edited)+1 {
		t.Fatal("expected a single new chunk")
	}
	for i, c := range edited {
		if c.GetFileIdString() != appended[i].GetFileIdString() {
			t.Fatalf("append replaced chunk %d", i)
		}
	}
	// The first 63 small appends should fold into a single 4 MiB tail
	// with the 64th. All previous file IDs must survive the fold.
	block := make([]byte, 64<<10)
	for range 64 {
		rand.Read(block)
		syncWrite(block, int64(len(body)))
		body = append(body, block...)
	}
	folded := lookup()
	if len(folded) != len(appended)+1 || folded[len(appended)].Size != 4<<20 {
		t.Fatal("small append tail was not coalesced")
	}
	for i, c := range appended {
		if c.GetFileIdString() != folded[i].GetFileIdString() {
			t.Fatalf("tail coalescing replaced chunk %d", i)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	expected := sha256.Sum256(body)
	if local, err := os.ReadFile(f.Name()); err != nil || sha256.Sum256(local) != expected {
		t.Fatalf("mount SHA-256 mismatch: %v", err)
	}
	client, _, err := gatewayReader(t, "/buckets/"+bucket, endpoint).gatewayClient(ctx, "")
	if err != nil {
		t.Fatal(err)
	}
	res, err := client.GetObject(ctx, &s3.GetObjectInput{Bucket: &bucket, Key: &key})
	if err != nil {
		t.Fatal(err)
	}
	defer res.Body.Close()
	h := sha256.New()
	if _, err := io.Copy(h, res.Body); err != nil || !bytes.Equal(h.Sum(nil), expected[:]) || res.ServerSideEncryption != types.ServerSideEncryptionAes256 {
		t.Fatalf("gateway SHA-256 or encryption mismatch: %v", err)
	}
}

// Opt in only with two disposable PVCs on the same gateway. Compare
// medians rather than imposing a machine-specific throughput threshold.
func TestMountedSSES3AppendThroughput(t *testing.T) {
	dirs := []string{os.Getenv("WEED_TEST_MOUNT_DIR"), os.Getenv("WEED_TEST_FULL_MOUNT_DIR")}
	if os.Getenv("WEED_TEST_S3_INCREMENTAL") != "1" || dirs[0] == "" || dirs[1] == "" {
		t.Skip("set incremental and full-upload test mount directories")
	}
	if filepath.Clean(dirs[0]) == filepath.Clean(dirs[1]) {
		t.Fatal("need different mounts")
	}
	const step = 64 << 10
	data := make([]byte, 128*step)
	rand.Read(data)
	expected := sha256.Sum256(data)
	measure := func(dir string) time.Duration {
		t.Helper()
		f, err := os.CreateTemp(dir, "sync-append-*")
		if err != nil {
			t.Fatal(err)
		}
		defer os.Remove(f.Name())
		defer f.Close()
		start := time.Now()
		for off := 0; off < len(data); off += step {
			if _, err := f.Write(data[off : off+step]); err != nil {
				t.Fatal(err)
			}
			if err := f.Sync(); err != nil {
				t.Fatal(err)
			}
		}
		if err := f.Close(); err != nil {
			t.Fatal(err)
		}
		elapsed := time.Since(start)
		if got, err := os.ReadFile(f.Name()); err != nil || sha256.Sum256(got) != expected {
			t.Fatalf("reopened append result: %v", err)
		}
		return elapsed
	}
	var samples [2][]time.Duration
	for round := range 3 {
		for j := range 2 {
			i := (round + j) % 2
			samples[i] = append(samples[i], measure(dirs[i]))
		}
	}
	for i, mode := range []string{"incremental", "full"} {
		slices.Sort(samples[i])
		t.Logf("%s: 128 synced writes, median %v (%.2f MiB/s)", mode, samples[i][1], 8/samples[i][1].Seconds())
	}
	if samples[0][1] >= samples[1][1] {
		t.Fatal("incremental append was no faster than full upload")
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
			t.Cleanup(func() {
				cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
				defer stop()
				if _, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: object.Bucket, Key: object.Key}); err != nil {
					t.Errorf("clean up test object: %v", err)
				}
			})
			etag, err := reader.putMountFile(ctx, root+"/"+prefix, root+"/"+key, "", "", 0, bytes.NewReader(payload), int64(length), nil)
			if err != nil {
				t.Fatal(err)
			}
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
	defer func() {
		cleanup, stop := context.WithTimeout(context.Background(), 10*time.Second)
		defer stop()
		if _, err := client.DeleteObject(cleanup, &s3.DeleteObjectInput{Bucket: &bucket, Key: &key}); err != nil {
			t.Error(err)
		}
	}()
	if _, err = reader.putMountFile(ctx, root+"/"+prefix, root+"/"+key, "", collection, 0, bytes.NewReader(data), int64(len(data)), nil); err != nil {
		t.Fatal(err)
	}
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
