// Package filer_group tests one cluster whose buckets are spread over several
// filer groups, each of filers with their own leveldb stores.
package filer_group

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/s3"
	"github.com/aws/aws-sdk-go-v2/service/s3/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

// Every group has a bucket of this name, to show that they do not mix.
const bucket = "photos"

var groups = []string{"", "east", "west"}

func collectionOf(group string) string {
	if group == "" {
		return bucket
	}
	return group + "_" + bucket
}

func put(t *testing.T, s *server, key, content string) {
	t.Helper()
	_, err := s.s3.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String(key), Body: strings.NewReader(content)})
	require.NoError(t, err, "put %s in group %q", key, s.group)
}

func get(s *server, key string) (string, error) {
	resp, err := s.s3.GetObject(context.Background(), &s3.GetObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	content, err := io.ReadAll(resp.Body)
	return string(content), err
}

// putFile writes a file outside of the buckets.
func putFile(t *testing.T, s *server, path, content string) {
	t.Helper()
	req, err := http.NewRequest(http.MethodPut, "http://"+s.address+path, strings.NewReader(content))
	require.NoError(t, err)
	resp, err := http.DefaultClient.Do(req)
	require.NoError(t, err)
	resp.Body.Close()
	require.Equal(t, http.StatusCreated, resp.StatusCode)
}

func getFile(t *testing.T, s *server, path string) string {
	t.Helper()
	resp, err := http.Get("http://" + s.address + path)
	require.NoError(t, err)
	defer resp.Body.Close()
	content, err := io.ReadAll(resp.Body)
	require.NoError(t, err)
	return string(content)
}

// waitFor reads an object through every filer of its group: what one of them
// wrote reaches the stores of the others a little later.
func waitFor(t *testing.T, c *cluster, group, key, content string) {
	t.Helper()
	for _, s := range c.of(group) {
		var got string
		var err error
		require.Eventually(t, func() bool {
			got, err = get(s, key)
			return err == nil && got == content
		}, time.Minute, 50*time.Millisecond, "%s of group %q on %s: %q %v", key, group, s.name, got, err)
	}
}

func collections(c *cluster) (names []string) {
	c.askMaster(func(client master_pb.SeaweedClient) error {
		resp, err := client.CollectionList(context.Background(), &master_pb.CollectionListRequest{IncludeNormalVolumes: true})
		for _, collection := range resp.GetCollections() {
			names = append(names, collection.Name)
		}
		return err
	})
	return
}

func contentOf(group, key string) string {
	return strings.Repeat(fmt.Sprintf("%s of group %q\n", key, group), 200)
}

func TestFilerGroups(t *testing.T) {
	c := startCluster(t, nil, "", "east", "east", "east", "west", "west", "west")

	for _, group := range groups {
		c.makeSameBucket(c.of(group)[0], bucket)
		put(t, c.of(group)[0], "cat.jpg", contentOf(group, "cat.jpg"))
	}

	// A filer keeps its log in another collection for a while when its own is slow to grow.
	for _, collection := range []string{"_meta", "east__meta", "west__meta"} {
		c.askMaster(func(client master_pb.SeaweedClient) error {
			_, err := client.VolumeGrow(context.Background(), &master_pb.VolumeGrowRequest{Collection: collection, Replication: "000", WritableVolumeCount: 2})
			return err
		})
	}

	t.Run("buckets of the same name", func(t *testing.T) {
		for _, group := range groups {
			waitFor(t, c, group, "cat.jpg", contentOf(group, "cat.jpg"))
		}
		var ofBuckets []string
		for _, collection := range collections(c) {
			if strings.HasSuffix(collection, bucket) {
				ofBuckets = append(ofBuckets, collection)
			}
		}
		sort.Strings(ofBuckets)
		require.Equal(t, []string{"east_photos", "photos", "west_photos"}, ofBuckets)
	})

	t.Run("cluster.ps and cluster.check", func(t *testing.T) {
		all := c.shell("", "cluster.ps")
		east := c.shell("east", "cluster.ps")
		for _, s := range c.servers {
			require.Contains(t, all, "* "+s.address)
			if s.group == "east" {
				require.Contains(t, east, "* "+s.address)
			} else {
				require.NotContains(t, east, "* "+s.address)
			}
		}
		require.Contains(t, all, "filer group: west")
		require.Contains(t, c.shell("", "cluster.check"), "the cluster has 7 filers")
	})

	t.Run("volume.fsck", func(t *testing.T) {
		// An orphan in west: its entry goes, its chunk stays.
		put(t, c.of("west")[0], "lost.jpg", contentOf("west", "lost.jpg"))
		_, err := c.of("west")[0].files.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: "/buckets/" + bucket, Name: "lost.jpg", IsDeleteData: false})
		require.NoError(t, err)
		waitGone(t, c.of("west"), "lost.jpg")

		const purge = "lock\nvolume.fsck -reallyDeleteFromVolume -forcePurging -cutoffTimeAgo=0 -collection=photos,east_photos,west_photos\nunlock"
		output := c.shell("", purge)
		require.Contains(t, output, `reading filer group "west"`)
		require.Contains(t, output, "orphan:1\t", "the lost chunk alone is an orphan:\n%s", output)
		output, err = c.runShell(purge, "-filerGroup=east")
		require.NoError(t, err, output)
		require.NotContains(t, output, "orphan:1\t", "the orphan was purged already")
		for _, group := range groups {
			waitFor(t, c, group, "cat.jpg", contentOf(group, "cat.jpg"))
		}
	})

	for _, group := range []string{"west", ""} {
		t.Run(fmt.Sprintf("volume.fsck without the filers of group %q", group), func(t *testing.T) {
			servers := c.of(group)
			putFile(t, servers[0], "/notes/a.txt", contentOf(group, "a.txt"))
			note, err := servers[0].files.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/notes", Name: "a.txt"})
			require.NoError(t, err)
			require.NotEmpty(t, note.Entry.Chunks)
			// Another group uses the collection too, which tells nothing about the stopped
			// one. West is known to exist by its log.
			other, skipped := "", `collection west_photos looks like a bucket of filer group "west"`
			if group == "" {
				other, skipped = "east", `collection photos may also be a bucket of filer group "", which has no filer running`
			}
			putFile(t, c.of(other)[0], "/notes/shared.txt?collection="+collectionOf(group), contentOf(other, "shared.txt"))
			for _, s := range servers {
				s.stop()
			}
			require.Eventually(t, func() bool { return !slices.ContainsFunc(servers, c.registered) }, time.Minute, 100*time.Millisecond)
			output := c.shell("", "lock\nvolume.fsck -reallyDeleteFromVolume -forcePurging -cutoffTimeAgo=0\nunlock")
			require.Contains(t, output, skipped)
			require.Contains(t, output, "files outside of buckets may be those of a filer group that is not running")
			require.Contains(t, output, "metadata logs may be those of a filer that is not running")
			output = c.shell("", fmt.Sprintf("lock\nvolume.fsck -reallyDeleteFromVolume -forcePurging -cutoffTimeAgo=0 -volumeId=%d\nunlock", note.Entry.Chunks[0].Fid.VolumeId))
			require.Contains(t, output, "files outside of buckets may be those of a filer group that is not running")
			for _, s := range servers {
				c.startServer(s)
			}
			for _, s := range servers {
				c.waitReady(s)
			}
			waitFor(t, c, group, "cat.jpg", contentOf(group, "cat.jpg"))
			require.Equal(t, contentOf(group, "a.txt"), getFile(t, servers[0], "/notes/a.txt"))
		})
	}

	t.Run("volume.fsck and the metadata logs of each filer", func(t *testing.T) {
		// The filers of west and of the default group wrote theirs when they stopped.
		require.Subset(t, collections(c), []string{"_meta", "west__meta"})
		output, err := c.runShell("lock\nvolume.fsck -reallyDeleteFromVolume -forcePurging -cutoffTimeAgo=1s -collection=_meta,east__meta,west__meta\nunlock", "-filerGroup=")
		require.NoError(t, err, output)
		for _, s := range c.of("west") {
			require.Regexp(t, `directories, [1-9]\d* files`, c.shellAt(s, "fs.tree /topics/.system/log"), s.name)
			output := c.shellAt(s, "lock\nvolume.fsck -findMissingChunksInFiler -cutoffTimeAgo=1s\nunlock")
			require.NotContains(t, output, "/topics/.system/log/", "%s lost chunks", s.name)
		}
	})

	c.startAdmin()
	// The jobs run when the test says so. One the scheduler is running already is skipped.
	for _, jobType := range []string{"s3_lifecycle", "vacuum"} {
		c.admin("", http.MethodPut, "/api/plugin/job-types/"+jobType+"/config", map[string]any{"admin_runtime": map[string]any{"enabled": false}}, nil)
	}

	t.Run("admin pages of each group", func(t *testing.T) {
		var list struct {
			Groups []struct {
				Name   string   `json:"name"`
				Filers []string `json:"filers"`
				S3     int      `json:"s3_servers"`
			} `json:"groups"`
		}
		c.admin("", http.MethodGet, "/api/cluster/filer-groups", nil, &list)
		require.Len(t, list.Groups, 3)
		for i, want := range []int{1, 3, 3} {
			require.Equal(t, groups[i], list.Groups[i].Name)
			require.Len(t, list.Groups[i].Filers, want)
			require.Equal(t, want, list.Groups[i].S3)
		}

		for _, group := range groups {
			own := "only-in-" + group + "x"
			c.admin(group, http.MethodPost, "/api/s3/buckets", map[string]any{"name": own}, nil)
			c.admin(group, http.MethodPost, "/api/users", map[string]any{"username": "user-" + own, "actions": []string{"Read"}}, nil)
		}
		for _, group := range groups {
			for _, path := range []string{"/api/s3/buckets", "/object-store/buckets", "/api/users", "/object-store/users"} {
				for _, other := range groups {
					own := "only-in-" + other + "x"
					require.Eventually(t, func() bool {
						var page string
						c.admin(group, http.MethodGet, path, nil, &page)
						return strings.Contains(page, own) == (group == other)
					}, time.Minute, 100*time.Millisecond, "%s of group %q about %s", path, group, own)
				}
			}
			var files string
			c.admin(group, http.MethodGet, "/files?path=/buckets/"+bucket, nil, &files)
			require.Contains(t, files, "cat.jpg")
		}
		for _, path := range []string{"/admin", "/cluster/filers", "/cluster/s3", "/cluster/filer-groups", "/plugin", "/storage/volumes"} {
			for _, group := range groups {
				var page string
				c.admin(group, http.MethodGet, path, nil, &page)
				require.Equal(t, group != "", strings.Contains(page, "Filer group: "+group), "%s of group %q", path, group)
			}
		}
	})

	oldObject := func(t *testing.T, group string) {
		s := c.of(group)[0]
		put(t, s, "old/a.jpg", "old")
		waitFor(t, c, group, "old/a.jpg", "old") // the gateway may use another filer of the group
		dir := "/buckets/" + bucket + "/old"
		backdate(t, s, dir, "a.jpg")
		for _, other := range c.of(group) { // a job may use another filer, too
			require.Eventually(t, func() bool {
				resp, err := other.files.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: "a.jpg"})
				return err == nil && time.Since(time.Unix(resp.Entry.Attributes.Mtime, 0)) > 24*time.Hour
			}, time.Minute, 50*time.Millisecond, "%s has the new time of %s/a.jpg", other.name, dir)
		}
	}

	oldObject(t, "east") // for the lifecycle test, as the quota makes east read only

	t.Run("bucket quota by an admin script", func(t *testing.T) {
		large := make([]byte, 3<<20)
		_, _ = rand.Read(large) // or it is compressed below the quota
		put(t, c.of("east")[0], "large.bin", string(large))
		for _, group := range groups {
			c.admin(group, http.MethodPut, "/api/s3/buckets/"+bucket+"/quota", map[string]any{"quota_size": 1, "quota_unit": "MB", "quota_enabled": true}, nil)
		}
		c.admin("", http.MethodPut, "/api/plugin/job-types/admin_script/config", map[string]any{
			"admin_runtime":       map[string]any{"enabled": false},
			"admin_config_values": map[string]any{"script": map[string]any{"string_value": "s3.bucket.quota.enforce -apply"}},
		}, nil)

		require.Eventually(t, func() bool {
			return strings.Contains(c.shell("east", "s3.bucket.quota.enforce"), "to read only")
		}, time.Minute, 200*time.Millisecond, "the master learns the size of the bucket with a heartbeat")
		run := c.runJobs("admin_script")
		require.Equal(t, 1, run.Success, c.logTail("worker"))
		for _, s := range c.of("east") {
			require.Eventually(t, func() bool { return isReadOnly(s) }, time.Minute, 50*time.Millisecond, "%s is over its quota", s.name)
			waitFor(t, c, "east", "cat.jpg", contentOf("east", "cat.jpg"))
		}
		for _, group := range []string{"", "west"} {
			put(t, c.of(group)[0], "probe", "x")
		}
	})

	t.Run("lifecycle in every group", func(t *testing.T) {
		for _, group := range []string{"", "west"} {
			s := c.of(group)[0]
			_, err := s.s3.PutBucketLifecycleConfiguration(context.Background(), &s3.PutBucketLifecycleConfigurationInput{
				Bucket: aws.String(bucket),
				LifecycleConfiguration: &types.BucketLifecycleConfiguration{Rules: []types.LifecycleRule{{
					ID: aws.String("old"), Status: types.ExpirationStatusEnabled, Filter: &types.LifecycleRuleFilter{Prefix: aws.String("old/")},
					Expiration: &types.LifecycleExpiration{Days: aws.Int32(1)},
				}}},
			})
			require.NoError(t, err)
			oldObject(t, group)
		}
		// No rule in east, whose object of the same name stays.
		run := c.runJobs("s3_lifecycle")
		require.Empty(t, run.Problem)
		require.Equal(t, 0, run.Errors, c.logTail("worker"))
		require.Equal(t, run.Detected, run.Success)
		require.GreaterOrEqual(t, run.Success, 2)
		var jobs string
		c.admin("", http.MethodGet, "/api/plugin/jobs?job_type=s3_lifecycle", nil, &jobs)
		require.Contains(t, jobs, "[west]")
		for _, group := range []string{"", "west"} {
			waitGone(t, c.of(group), "old/a.jpg")
			waitFor(t, c, group, "cat.jpg", contentOf(group, "cat.jpg"))
		}
		waitFor(t, c, "east", "old/a.jpg", "old")
	})

	t.Run("volume jobs run once", func(t *testing.T) {
		// Most of what the volumes of this bucket hold is garbage.
		west := c.of("west")[0]
		for i := range 20 {
			key := fmt.Sprint("garbage", i)
			put(t, west, key, strings.Repeat(contentOf("west", key), 20))
			_, err := west.s3.DeleteObject(context.Background(), &s3.DeleteObjectInput{Bucket: aws.String(bucket), Key: aws.String(key)})
			require.NoError(t, err)
		}

		var found struct {
			Error     string `json:"error"`
			Total     int    `json:"total_proposals"`
			Proposals []struct {
				Parameters map[string]struct {
					Value string `json:"int64_value"`
				} `json:"parameters"`
			} `json:"proposals"`
		}
		require.Eventually(t, func() bool {
			c.admin("", http.MethodPost, "/api/plugin/job-types/vacuum/detect", map[string]any{}, &found)
			require.Empty(t, found.Error)
			return found.Total > 0
		}, time.Minute, 500*time.Millisecond, "the master learns of the garbage with a heartbeat")
		require.Len(t, found.Proposals, found.Total)
		seen := map[string]bool{}
		for _, proposal := range found.Proposals {
			volume := proposal.Parameters["volume_id"].Value
			require.NotEmpty(t, volume)
			require.False(t, seen[volume], "volume %s is proposed twice", volume)
			seen[volume] = true
		}

		run := c.runJobs("vacuum")
		require.Empty(t, run.Problem)
		require.Equal(t, 0, run.Errors, c.logTail("worker"))
		require.Positive(t, run.Success)
		require.Equal(t, run.Detected, run.Success)
		for _, group := range groups {
			waitFor(t, c, group, "cat.jpg", contentOf(group, "cat.jpg"))
		}
	})
}

// isReadOnly tells whether the gateway refuses a write as it does over the quota.
func isReadOnly(s *server) bool {
	_, err := s.s3.PutObject(context.Background(), &s3.PutObjectInput{Bucket: aws.String(bucket), Key: aws.String("probe"), Body: strings.NewReader("x")},
		func(o *s3.Options) { o.Retryer = aws.NopRetryer{} })
	var apiErr smithy.APIError
	return errors.As(err, &apiErr) && apiErr.ErrorCode() == "AccessDenied"
}

func waitGone(t *testing.T, servers []*server, key string) {
	t.Helper()
	for _, s := range servers {
		require.Eventually(t, func() bool {
			_, err := get(s, key)
			return err != nil && strings.Contains(err.Error(), "NoSuchKey")
		}, time.Minute, 50*time.Millisecond, "%s is still on %s", key, s.name)
	}
}

func backdate(t *testing.T, s *server, dir, name string) {
	t.Helper()
	var resp *filer_pb.LookupDirectoryEntryResponse
	require.Eventually(t, func() bool {
		var err error
		resp, err = s.files.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		return err == nil
	}, time.Minute, 50*time.Millisecond, "%s/%s is not on %s, whose gateway may have used another filer", dir, name, s.name)
	resp.Entry.Attributes.Mtime = time.Now().Add(-30 * 24 * time.Hour).Unix()
	_, err := s.files.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: resp.Entry})
	require.NoError(t, err)
}

// Without an admin server the master runs the maintenance scripts, here with no
// filer in the default group.
func TestMasterScriptsRunInEveryFilerGroup(t *testing.T) {
	c := startCluster(t, []string{"WEED_MASTER_MAINTENANCE_SCRIPTS=fs.mkdir /from-script", "WEED_MASTER_MAINTENANCE_SLEEP_MINUTES=0.02"}, "east", "west")
	for _, s := range c.servers {
		require.Eventually(t, func() bool {
			_, err := s.files.LookupDirectoryEntry(context.Background(), &filer_pb.LookupDirectoryEntryRequest{Directory: "/", Name: "from-script"})
			return err == nil
		}, time.Minute, 100*time.Millisecond, "the script did not run in group %s: %s", s.group, c.logTail("master"))
	}

	// Without a default group the shell still does what needs no filer.
	output, err := c.runShell("cluster.ps\nvolume.list", "-filerGroup=")
	require.NoError(t, err, output)
	require.Contains(t, output, "filer group: west")
	output = c.shell("", "fs.ls /")
	require.Contains(t, output, "start the shell with -filerGroup to use one of east, west")
}
