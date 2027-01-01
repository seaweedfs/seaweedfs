package filer_group

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"
)

// makeBucket returns the code of the S3 error, empty if the bucket is made.
func makeBucket(s *server, name string) string {
	_, err := s.s3.CreateBucket(context.Background(), &s3.CreateBucketInput{Bucket: aws.String(name)}, func(o *s3.Options) { o.Retryer = aws.NopRetryer{} })
	var apiErr smithy.APIError
	switch {
	case err == nil:
		return ""
	case errors.As(err, &apiErr):
		return apiErr.ErrorCode()
	}
	return err.Error()
}

// makeSameBucket makes a bucket although another group may have one of this name,
// as clusters from before the names were kept have them.
func (c *cluster) makeSameBucket(s *server, name string) {
	require.Eventually(c.t, func() bool {
		if makeBucket(s, name) == "" {
			return true
		}
		output, err := c.runShell("lock\ns3.bucket.names -release="+name+" -apply\nunlock", "-filerGroup=")
		require.NoError(c.t, err, output)
		return false
	}, time.Minute, time.Millisecond, "a filer may claim the name in between")
}

func TestBucketNamesAreUnique(t *testing.T) {
	c := startCluster(t, nil, "", "east", "east")
	unnamed, east := c.servers[0], c.servers[1]
	c.makeSameBucket(east, "both")
	c.makeSameBucket(unnamed, "both")
	require.Empty(t, makeBucket(east, "docs"))
	require.Contains(t, c.shell("", "s3.bucket.names"), `bucket both is in filer group "east" too, but filer group "" has its name`)

	t.Run("a name that is taken", func(t *testing.T) {
		require.Equal(t, "BucketAlreadyExists", makeBucket(unnamed, "docs"))
		url := "http://" + unnamed.address + "/buckets/docs/a.txt"
		req, err := http.NewRequest(http.MethodPut, url, strings.NewReader("x"))
		require.NoError(t, err)
		for _, want := range []int{http.StatusConflict, http.StatusNotFound} {
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			resp.Body.Close()
			require.Equal(t, want, resp.StatusCode, "%s %s", req.Method, url)
			req, err = http.NewRequest(http.MethodGet, url, nil)
			require.NoError(t, err)
		}
		require.Contains(t, []string{"", "BucketAlreadyOwnedByYou"}, makeBucket(c.servers[2], "docs"), "the group has it")
	})

	t.Run("made at the same time", func(t *testing.T) {
		const buckets = 30
		var made [buckets][2]string
		var running sync.WaitGroup
		for i := range buckets {
			for j, s := range []*server{unnamed, east} {
				running.Go(func() { made[i][j] = makeBucket(s, fmt.Sprint("race-", i)) })
			}
		}
		running.Wait()
		for i, codes := range made {
			require.ElementsMatch(t, []string{"", "BucketAlreadyExists"}, codes, "race-%d", i)
		}
	})

	t.Run("a deleted bucket gives its name back", func(t *testing.T) {
		_, err := east.s3.DeleteBucket(context.Background(), &s3.DeleteBucketInput{Bucket: aws.String("docs")})
		require.NoError(t, err)
		require.Empty(t, makeBucket(unnamed, "docs"))
		require.Equal(t, "BucketAlreadyExists", makeBucket(east, "docs"))
		// the group without the name has no say in it
		_, err = east.s3.DeleteBucket(context.Background(), &s3.DeleteBucketInput{Bucket: aws.String("both")})
		require.NoError(t, err)
		require.Equal(t, "BucketAlreadyExists", makeBucket(east, "both"))
	})

	t.Run("no master", func(t *testing.T) {
		c.masterServer.stop()
		require.Equal(t, "InternalError", makeBucket(east, "while-down"))
		_, err := unnamed.s3.HeadBucket(context.Background(), &s3.HeadBucketInput{Bucket: aws.String("docs")})
		require.NoError(t, err)
		c.startMaster()
		require.Eventually(t, func() bool { return makeBucket(east, "after-restart") == "" }, time.Minute, 200*time.Millisecond)
		require.Equal(t, "BucketAlreadyExists", makeBucket(east, "docs"), "the masters keep the names")
	})

	t.Run("give a name to another group", func(t *testing.T) {
		for _, s := range c.servers {
			c.waitReady(s)
		}
		require.Contains(t, c.shell("east", "lock\ns3.bucket.names -claim=docs -apply\nunlock"), `has no bucket "docs"`)
		output, err := c.runShell("lock\ns3.bucket.names -claim=both -apply\ns3.bucket.names -claimFrom=east -apply\nunlock", "-filerGroup=")
		require.Error(t, err)
		require.Contains(t, output, `of filer group "east" runs`)
		c.makeSameBucket(east, "docs")
		output, err = c.runShell("lock\ns3.bucket.names -claim=docs -apply\nunlock", "-filerGroup=", "-filer="+east.address)
		require.Error(t, err)
		require.Contains(t, output, `is in filer group "east"`)
		output, err = c.runShell("lock\ns3.bucket.names -claim=docs -apply\ns3.bucket.names\nunlock", "-filerGroup=")
		require.NoError(t, err, output)
		require.Contains(t, output, `bucket docs is in filer group "east" too, but filer group "" has its name`)
	})
}

// The masters lose the names here, as if they never had them.
func TestFilersClaimTheNamesOfTheirBuckets(t *testing.T) {
	c := startCluster(t, nil, "", "east")
	unnamed, east := c.servers[0], c.servers[1]
	require.Empty(t, makeBucket(unnamed, "docs"))
	require.Empty(t, makeBucket(east, "photos"))
	c.makeSameBucket(east, "docs")

	// the filers of east get another name
	c.shell("east", "lock\nfs.group.rename -to=west -apply\nunlock")
	east.process.stop()
	for i, arg := range east.args {
		if arg == "-filerGroup=east" {
			east.args[i] = "-filerGroup=west"
		}
	}
	east.group = "west"
	c.startServer(east)
	c.waitReady(east)
	require.Contains(t, c.shell("", "s3.bucket.names"), `-claimFrom="east" if it is the former name`)
	output, err := c.runShell("lock\ns3.bucket.names -claimFrom=east -apply\nunlock", "-filerGroup=west")
	require.NoError(t, err, output)
	require.Contains(t, c.shell("", "s3.bucket.names"), "photos\tfiler group \"west\"")

	c.masterServer.stop()
	require.NoError(t, os.RemoveAll(filepath.Join(c.dir, "master")))
	require.NoError(t, os.MkdirAll(filepath.Join(c.dir, "master"), 0o755))
	c.startMaster()
	for _, s := range c.servers {
		c.waitReady(s)
	}
	require.Eventually(t, func() bool {
		output := c.shell("", "s3.bucket.names")
		return strings.Contains(output, "photos\tfiler group \"west\"") && strings.Contains(output, "bucket docs is in filer group ")
	}, 2*time.Minute, 200*time.Millisecond, "the filers claim them once a minute")
	require.Equal(t, "BucketAlreadyExists", makeBucket(unnamed, "photos"))
}
