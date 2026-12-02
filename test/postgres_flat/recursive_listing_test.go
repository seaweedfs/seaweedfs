package postgres_flat

import (
	"context"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/stretchr/testify/require"
)

// TestS3RecursiveListing lists through a gateway that reads one path range of
// the bucket's table per page, and expects the pages S3 returns: the keys under
// the prefix and past the marker, in byte order.
func TestS3RecursiveListing(t *testing.T) {
	c := startCluster(t)
	fast := c.s3Client()
	ctx := context.Background()
	bucket := "pgflat-recursive"
	b := aws.String(bucket)
	_, err := fast.CreateBucket(ctx, &s3.CreateBucketInput{Bucket: b})
	require.NoError(t, err)

	keys := []string{"a+b", "a-b/x", "a/x", "a/y/z", "a0", "日本/x", "sp ace/%_!", "z", "m/", "m/c", "m+/c", "mk/", "p", "p/q"}
	for i := 0; i < 60; i++ {
		keys = append(keys, fmt.Sprintf("deep/acct-%03d/Contract/rec-%03d/2026/10/doc.pdf", i, i))
	}
	for _, k := range keys {
		_, err := fast.PutObject(ctx, &s3.PutObjectInput{Bucket: b, Key: aws.String(k), Body: strings.NewReader("body of " + k)})
		require.NoError(t, err, "put %s", k)
	}
	_, err = fast.CreateMultipartUpload(ctx, &s3.CreateMultipartUploadInput{Bucket: b, Key: aws.String("up/unfinished")})
	require.NoError(t, err)

	sorted := append([]string(nil), keys...)
	sort.Strings(sorted)
	want := func(prefix, startAfter string, maxKeys int) (pages [][]string) {
		var page []string
		for _, k := range sorted {
			if !strings.HasPrefix(k, prefix) || k <= startAfter {
				continue
			}
			if len(page) == maxKeys {
				pages, page = append(pages, page), nil
			}
			page = append(page, k)
		}
		return append(pages, page)
	}
	listV2 := func(t *testing.T, client *s3.Client, prefix, startAfter string, maxKeys int32) (pages [][]string) {
		t.Helper()
		in := &s3.ListObjectsV2Input{Bucket: b, Prefix: aws.String(prefix), StartAfter: aws.String(startAfter), MaxKeys: aws.Int32(maxKeys)}
		for {
			require.Less(t, len(pages), 500, "listing did not terminate")
			out, err := client.ListObjectsV2(ctx, in)
			require.NoError(t, err)
			var page []string
			for _, o := range out.Contents {
				page = append(page, aws.ToString(o.Key))
			}
			pages = append(pages, page)
			if !aws.ToBool(out.IsTruncated) {
				return pages
			}
			in.ContinuationToken = out.NextContinuationToken
		}
	}
	listV1 := func(t *testing.T, client *s3.Client, prefix, marker string, maxKeys int32) (keys []string, truncated bool) {
		t.Helper()
		out, err := client.ListObjects(ctx, &s3.ListObjectsInput{Bucket: b, Prefix: aws.String(prefix), Marker: aws.String(marker), MaxKeys: aws.Int32(maxKeys)})
		require.NoError(t, err)
		for _, o := range out.Contents {
			keys = append(keys, aws.ToString(o.Key))
		}
		return keys, aws.ToBool(out.IsTruncated)
	}

	all := listV2(t, fast, "", "", 1000)
	require.Len(t, all, 1)
	require.Len(t, all[0], len(keys), "every key once, no upload parts: %v", all[0])

	for _, prefix := range []string{"", "a", "a/", "deep/", "deep/acct-01", "m", "m/", "p", "p/", "日", "sp ace/%_", "up/", "zz"} {
		for _, maxKeys := range []int32{1, 7, 1000} {
			require.Equal(t, want(prefix, "", int(maxKeys)), listV2(t, fast, prefix, "", maxKeys), "prefix %q max %d", prefix, maxKeys)
		}
	}
	for _, marker := range []string{"a", "a+", "a+b", "a/", "a/y", "m", "m+", "m/", "mk", "p", "p/", "deep/acct-010", "日本"} {
		for _, prefix := range []string{"", "m", "deep/"} {
			wantPages := want(prefix, marker, 3)
			require.Equal(t, wantPages, listV2(t, fast, prefix, marker, 3), "prefix %q start-after %q", prefix, marker)
			gotKeys, gotTruncated := listV1(t, fast, prefix, marker, 3)
			require.Equal(t, wantPages[0], gotKeys, "prefix %q marker %q", prefix, marker)
			require.Equal(t, len(wantPages) > 1, gotTruncated, "prefix %q marker %q", prefix, marker)
		}
	}

	t.Run("a page reads the bucket table a few times, not once per directory", func(t *testing.T) {
		// A backend reports its table statistics when idle, at least every 10s.
		scans := func() int {
			time.Sleep(11 * time.Second)
			_, err := c.db.Exec(`SELECT pg_stat_clear_snapshot()`)
			require.NoError(t, err)
			return c.count(t, `SELECT coalesce(idx_scan, 0) + coalesce(seq_scan, 0) FROM pg_stat_user_tables WHERE schemaname = current_schema() AND relname = $1`, bucket)
		}
		before := scans()
		require.Len(t, listV2(t, fast, "deep/", "", 1000)[0], 60)
		after := scans()
		t.Logf("60 keys in 300 directories under deep/: %d scans", after-before)
		require.LessOrEqual(t, after-before, 5)
	})
}
