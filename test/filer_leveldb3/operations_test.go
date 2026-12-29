package filer_leveldb3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"net/url"
	"os"
	"path"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	s3types "github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func (c *cluster) lookup(p string) (*filer_pb.Entry, error) {
	resp, err := filer_pb.LookupEntry(context.Background(), c.client, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(p), Name: path.Base(p)})
	if err != nil {
		return nil, err
	}
	return resp.Entry, nil
}

func (c *cluster) list(t *testing.T, dir string) map[string]*filer_pb.Entry {
	t.Helper()
	entries := map[string]*filer_pb.Entry{}
	require.NoError(t, filer_pb.SeaweedList(context.Background(), c.client, dir, "", func(entry *filer_pb.Entry, _ bool) error {
		entries[entry.Name] = entry
		return nil
	}, "", false, 100000))
	return entries
}

func (c *cluster) update(p string, entry *filer_pb.Entry) error {
	return filer_pb.UpdateEntry(context.Background(), c.client, &filer_pb.UpdateEntryRequest{Directory: path.Dir(p), Entry: entry})
}

// link does what a mount does for link(2).
func (c *cluster) link(from, to string) error {
	entry, err := c.lookup(from)
	if err != nil {
		return err
	}
	if len(entry.HardLinkId) == 0 {
		entry.HardLinkId, entry.HardLinkCounter = filer.NewHardLinkId(), 1
	}
	entry.HardLinkCounter++
	if err = c.update(from, entry); err != nil {
		return err
	}
	return c.addName(entry, to)
}

func (c *cluster) addName(entry *filer_pb.Entry, to string) error {
	resp, err := c.client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{
		Directory: path.Dir(to), OExcl: true, SkipCheckParentDirectory: true,
		Entry: &filer_pb.Entry{Name: path.Base(to), Attributes: entry.Attributes, Chunks: entry.Chunks, Content: entry.Content,
			HardLinkId: entry.HardLinkId, HardLinkCounter: entry.HardLinkCounter},
	})
	if err == nil && resp.Error != "" {
		err = errors.New(resp.Error)
	}
	return err
}

func (c *cluster) rename(from, to string) error {
	_, err := c.client.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
		OldDirectory: path.Dir(from), OldName: path.Base(from), NewDirectory: path.Dir(to), NewName: path.Base(to)})
	return err
}

func (c *cluster) remove(p string) error {
	return filer_pb.DoRemove(context.Background(), c.client, path.Dir(p), path.Base(p), true, true, true, false, nil)
}

func content(seed byte, size int) []byte {
	data := make([]byte, size)
	_, _ = rand.NewChaCha8([32]byte{seed}).Read(data)
	for i := range data {
		data[i] = 'a' + data[i]%26
	}
	return data
}

func TestOperations(t *testing.T) {
	testOperations(t, startCluster(t, "leveldb3"), func() {})
}

// testOperations calls ready once the buckets are made.
func testOperations(t *testing.T, c *cluster, ready func()) {
	ctx := context.Background()
	one := c.only(c.filers[0])
	for _, bucket := range []string{"one", "two"} {
		_, err := c.s3.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: aws.String(bucket)})
		require.NoError(t, err)
	}
	ready()
	const root, other = "/buckets/one", "/buckets/two"
	restarts := map[string]func(){
		"running":   func() {},
		"restarted": func() { c.restartFilers(syscall.SIGTERM) },
		"killed":    func() { c.restartFilers(os.Kill) },
	}

	small, large := string(content(1, 100)), string(content(2, 5<<20))
	require.NoError(t, c.tryPut(root+"/dir/small", []byte(small)))
	require.NoError(t, c.tryPut(root+"/dir/large", []byte(large)))
	require.NoError(t, one.tryPut("/plain/file", []byte(small)))
	require.NoError(t, c.tryPut(root+"/dir/gone", []byte(small)))
	require.NoError(t, c.remove(root+"/dir/gone"))
	require.NoError(t, c.tryPut(root+"/dir/moving", []byte(small)))
	require.NoError(t, c.tryPut(root+"/http/removed", []byte(small)))

	entry, err := c.lookup(root + "/dir/small")
	require.NoError(t, err)
	entry.Extended = map[string][]byte{"xattr-user.k": []byte("v")}
	entry.Attributes.FileMode = 0600
	require.NoError(t, c.update(root+"/dir/small", entry))

	for i := range 300 {
		require.NoError(t, c.tryPut(fmt.Sprintf("%s/tree/sub%d/f%03d", root, i%3, i), []byte(fmt.Sprint(i))))
	}
	require.NoError(t, c.rename(root+"/tree", root+"/moved"))
	require.Error(t, c.rename(root+"/moved", other+"/moved"))

	send := func(on *cluster, method, path string, data []byte, headers ...string) http.Header {
		header, err := on.send(method, path, data, headers...)
		require.NoError(t, err)
		return header
	}
	send(c, http.MethodPost, other+"/copied?cp.from="+root+"/dir/large", nil)
	send(c, http.MethodPost, root+"/http/moved?mv.from="+root+"/dir/moving", nil)
	send(c, http.MethodPut, root+"/http/moved?tagging", nil, "Seaweed-Color", "blue")
	send(c, http.MethodPut, root+"/http/appended?op=append", []byte("one"))
	send(c, http.MethodPut, root+"/http/appended?op=append", []byte("two"))
	send(c, http.MethodDelete, root+"/http/removed", nil)
	tus := send(one, http.MethodPost, "/.tus"+root+"/http/resumed", nil, "Tus-Resumable", "1.0.0", "Upload-Length", "6")
	upload, err := url.Parse(tus.Get("Location"))
	require.NoError(t, err)
	for i, part := range []string{"abc", "def"} {
		send(one, http.MethodPatch, upload.Path, []byte(part), "Tus-Resumable", "1.0.0", "Upload-Offset", fmt.Sprint(3*i),
			"Content-Type", "application/offset+octet-stream")
	}

	require.NoError(t, c.link(root+"/dir/large", root+"/dir/second"))
	require.NoError(t, c.link(root+"/dir/second", root+"/links/third"))
	require.NoError(t, c.rename(root+"/dir/second", root+"/links/renamed"))
	linked, err := c.lookup(root + "/dir/large")
	require.NoError(t, err)
	require.Equal(t, codes.PermissionDenied, status.Code(c.addName(linked, other+"/fourth")))
	require.NoError(t, one.link("/plain/file", "/plain/again"))

	for _, stage := range []string{"running", "restarted", "killed"} {
		restarts[stage]()
		t.Run(stage, func(t *testing.T) {
			require.Equal(t, small, c.read(t, root+"/dir/small"))
			require.Equal(t, small, one.read(t, "/plain/again"))
			entry, err := c.lookup(root + "/dir/small")
			require.NoError(t, err)
			require.Equal(t, "v", string(entry.Extended["xattr-user.k"]))
			require.Equal(t, uint32(0600), entry.Attributes.FileMode&0777)
			_, err = c.lookup(root + "/dir/gone")
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			_, err = c.lookup(root + "/tree")
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			_, err = c.lookup(other + "/fourth")
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			for sub := range 3 {
				require.Len(t, c.list(t, fmt.Sprintf("%s/moved/sub%d", root, sub)), 100)
			}
			require.Equal(t, "299", c.read(t, root+"/moved/sub2/f299"))
			require.Equal(t, large, c.read(t, other+"/copied"))
			require.Equal(t, "onetwo", c.read(t, root+"/http/appended"))
			require.Equal(t, "abcdef", c.read(t, root+"/http/resumed"))
			require.Len(t, c.list(t, root+"/http"), 3)
			batch, err := c.client.LookupDirectoryEntries(ctx, &filer_pb.LookupDirectoryEntriesRequest{Requests: []*filer_pb.LookupDirectoryEntryRequest{
				{Directory: root + "/dir", Name: "small"}, {Directory: other, Name: "copied"}, {Directory: root + "/dir", Name: "gone"}}})
			require.NoError(t, err)
			require.Equal(t, []bool{true, true, false}, []bool{batch.Results[0].Found, batch.Results[1].Found, batch.Results[2].Found}, batch.Results)
			require.Empty(t, batch.Results[2].Error)
			tags, err := c.send(http.MethodHead, root+"/http/moved", nil)
			require.NoError(t, err)
			require.Equal(t, "blue", tags.Get("Seaweed-Color"))
			for _, name := range []string{"/dir/large", "/links/third", "/links/renamed"} {
				entry, err := c.lookup(root + name)
				require.NoError(t, err)
				require.Equal(t, int32(3), entry.HardLinkCounter, name)
				require.Equal(t, large, c.read(t, root+name))
			}
			resp, err := c.client.KvGet(ctx, &filer_pb.KvGetRequest{Key: linked.HardLinkId})
			require.NoError(t, err)
			require.NotEmpty(t, resp.Value, "a mount asks for the link by its id alone")
		})
	}

	require.NoError(t, c.remove(root+"/dir/large"))
	require.NoError(t, c.remove(root+"/links/third"))
	require.Equal(t, large, c.read(t, root+"/links/renamed"))
	require.NoError(t, c.remove(root+"/links/renamed"))
	resp, err := c.client.KvGet(ctx, &filer_pb.KvGetRequest{Key: linked.HardLinkId})
	require.NoError(t, err)
	require.Empty(t, resp.Value)

	require.NoError(t, c.remove(other+"/copied"))
	_, err = c.s3.DeleteBucket(ctx, &s3.DeleteBucketInput{Bucket: aws.String("two")})
	require.NoError(t, err)
	_, err = c.lookup(other)
	require.ErrorIs(t, err, filer_pb.ErrNotFound)
}

func TestS3Operations(t *testing.T) {
	testS3Operations(t, startCluster(t, "leveldb3"), func() {})
}

func testS3Operations(t *testing.T, c *cluster, ready func()) {
	ctx := context.Background()
	bucket := aws.String("objects")
	_, err := c.s3.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: bucket})
	require.NoError(t, err)
	ready()
	put := func(key string, data []byte) {
		_, err := c.s3.PutObject(ctx, &s3.PutObjectInput{Bucket: bucket, Key: aws.String(key), Body: bytes.NewReader(data)})
		require.NoError(t, err, key)
	}
	get := func(key string) []byte {
		out, err := c.s3.GetObject(ctx, &s3.GetObjectInput{Bucket: bucket, Key: aws.String(key)})
		require.NoError(t, err, key)
		defer out.Body.Close()
		data, err := io.ReadAll(out.Body)
		require.NoError(t, err)
		return data
	}
	for i := range 20 {
		put(fmt.Sprintf("a/%02d", i), content(byte(i), 1000))
	}
	put("a/00", content(9, 2000))
	_, err = c.s3.CopyObject(ctx, &s3.CopyObjectInput{Bucket: bucket, Key: aws.String("copy"), CopySource: aws.String("objects/a/00")})
	require.NoError(t, err)
	_, err = c.s3.DeleteObject(ctx, &s3.DeleteObjectInput{Bucket: bucket, Key: aws.String("a/19")})
	require.NoError(t, err)

	upload, err := c.s3.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: bucket, Key: aws.String("parts")})
	require.NoError(t, err)
	part := func(number int32) s3types.CompletedPart {
		out, err := c.s3.UploadPart(ctx, &s3.UploadPartInput{Bucket: bucket, Key: aws.String("parts"), UploadId: upload.UploadId,
			PartNumber: aws.Int32(number), Body: bytes.NewReader(content(byte(number), 5<<20))})
		require.NoError(t, err)
		return s3types.CompletedPart{ETag: out.ETag, PartNumber: aws.Int32(number)}
	}
	parts := []s3types.CompletedPart{part(1)}
	c.restartFilers(os.Kill)
	parts = append(parts, part(2))
	_, err = c.s3.CompleteMultipartUpload(ctx, &s3.CompleteMultipartUploadInput{Bucket: bucket, Key: aws.String("parts"), UploadId: upload.UploadId,
		MultipartUpload: &s3types.CompletedMultipartUpload{Parts: parts}})
	require.NoError(t, err)

	require.True(t, bytes.Equal(append(content(1, 5<<20), content(2, 5<<20)...), get("parts")))
	require.Equal(t, content(9, 2000), get("copy"))
	listed, err := c.s3.ListObjectsV2(ctx, &s3.ListObjectsV2Input{Bucket: bucket, Prefix: aws.String("a/")})
	require.NoError(t, err)
	require.Len(t, listed.Contents, 19)
}

// Files are created, linked, renamed and unlinked while the filer is killed.
// No acknowledged change is lost, and a file's link count is never lower than
// the number of its names.
func TestFilerKilledUnderWrites(t *testing.T) {
	for _, store := range []string{"leveldb2", "leveldb3"} {
		t.Run(store, func(t *testing.T) { testFilerKilledUnderWrites(t, startCluster(t, store)) })
	}
}

func testFilerKilledUnderWrites(t *testing.T, c *cluster) {
	_, err := c.s3.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String("crash")})
	require.NoError(t, err)

	const workers = 8
	for round := range 2 {
		dir := fmt.Sprintf("/buckets/crash/%d", round)
		expected := make([]map[string]string, workers)
		unsure := make([]string, workers)
		removed := make([][]string, workers)
		var wg sync.WaitGroup
		for w := range workers {
			names := map[string]string{}
			expected[w] = names
			wg.Go(func() {
				for i := 0; ; i++ {
					base := fmt.Sprintf("w%d-%06d", w, i)
					data := strings.Repeat(base, 3)
					file := func(suffix string) string { return dir + "/" + base + suffix }
					unsure[w] = base
					if c.tryPut(file("a"), []byte(data)) != nil {
						return
					}
					names[base+"a"] = data
					if c.link(file("a"), file("b")) != nil || c.rename(file("b"), file("c")) != nil {
						return
					}
					names[base+"c"] = data
					if i%2 == 0 {
						delete(names, base+"a")
						if c.remove(file("a")) != nil {
							return
						}
						removed[w] = append(removed[w], base+"a")
					}
				}
			})
		}
		time.Sleep(3 * time.Second)
		c.filers[0].stop(os.Kill)
		wg.Wait()
		c.startFiler(c.filers[0])

		listed := c.list(t, dir)
		links := map[string]int32{}
		for _, entry := range listed {
			links[string(entry.HardLinkId)]++
		}
		total := 0
		for _, names := range expected {
			total += len(names)
			for name := range names {
				require.Contains(t, listed, name)
			}
		}
		for _, names := range removed {
			for _, name := range names {
				require.NotContains(t, listed, name)
			}
		}
		require.Greater(t, total, 50, "too few changes to say anything")
		for name, entry := range listed {
			sure := true
			for _, base := range unsure {
				sure = sure && !strings.HasPrefix(name, base)
			}
			if len(entry.HardLinkId) == 0 {
				require.False(t, sure, "%s has no link", name)
				continue
			}
			require.GreaterOrEqual(t, entry.HardLinkCounter, links[string(entry.HardLinkId)], name)
			if sure {
				require.Equal(t, links[string(entry.HardLinkId)], entry.HardLinkCounter, name)
			}
		}
		read := 0
		for _, names := range expected {
			for name, data := range names {
				if read++; read%10 == 0 {
					require.Equal(t, data, c.read(t, string(util.FullPath(dir).Child(name))))
				}
			}
		}
		t.Logf("round %d: %d names after the kill", round, total)
	}
}
