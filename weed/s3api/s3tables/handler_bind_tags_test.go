package s3tables

import (
	"context"
	"encoding/json"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// Tag operations bound to a table bucket answer not found once its name
// holds another bucket, for the bucket and for a table in it, and leave the
// tags as they were.
func TestTagOperationsKeepToTheBoundBucket(t *testing.T) {
	fs, m := startRenameManager(t)
	client := NewManagerClient(fs.Client)
	tableARN, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "t")
	require.NoError(t, err)
	var bucket GetTableBucketResponse
	require.NoError(t, m.Execute(assignedCtx(), client, "GetTableBucket",
		&GetTableBucketRequest{TableBucketARN: mustBucketARN(t)}, &bucket, ""))
	bound := WithTableBucketCreatedAt(context.Background(), bucket.CreatedAt)
	stale := WithTableBucketCreatedAt(context.Background(), bucket.CreatedAt.Add(-time.Hour))

	for _, arn := range []string{mustBucketARN(t), tableARN} {
		require.NoError(t, m.Execute(bound, client, "TagResource",
			&TagResourceRequest{ResourceARN: arn, Tags: map[string]string{"k": "v"}}, nil, ""), arn)
		for operation, req := range map[string]interface{}{
			"TagResource":         &TagResourceRequest{ResourceARN: arn, Tags: map[string]string{"k": "other"}},
			"UntagResource":       &UntagResourceRequest{ResourceARN: arn, TagKeys: []string{"k"}},
			"ListTagsForResource": &ListTagsForResourceRequest{ResourceARN: arn},
		} {
			err := m.Execute(stale, client, operation, req, nil, "")
			var apiErr *S3TablesError
			require.ErrorAs(t, err, &apiErr, "%s on %s", operation, arn)
			assert.Contains(t, []string{ErrCodeNoSuchBucket, ErrCodeNoSuchTable}, apiErr.Type, "%s on %s", operation, arn)
		}
		var tags ListTagsForResourceResponse
		require.NoError(t, m.Execute(bound, client, "ListTagsForResource",
			&ListTagsForResourceRequest{ResourceARN: arn}, &tags, ""), arn)
		assert.Equal(t, map[string]string{"k": "v"}, tags.Tags, arn)
	}
}

// A tag write merges into the tags the record holds when it is written, so a
// tag write that lands between its read and its write is kept.
func TestTagWritesKeepAConcurrentTagWrite(t *testing.T) {
	for _, tc := range []struct {
		operation string
		input     func(t *testing.T) interface{}
		want      map[string]string
	}{
		{"TagResource", func(t *testing.T) interface{} {
			return &TagResourceRequest{ResourceARN: mustBucketARN(t), Tags: map[string]string{"k": "v"}}
		}, map[string]string{"keep": "1", "other": "1", "k": "v"}},
		{"UntagResource", func(t *testing.T) interface{} {
			return &UntagResourceRequest{ResourceARN: mustBucketARN(t), TagKeys: []string{"keep"}}
		}, map[string]string{"other": "1"}},
	} {
		t.Run(tc.operation, func(t *testing.T) {
			fs, m := startEmptyBucket(t)
			extended := extendedOf(t, fs, TablesPath, renameTestBucket)
			extended[ExtendedKeyTags] = []byte(`{"keep":"1"}`)
			fs.Put(TablesPath, renameTestBucket, extended)
			fs.BeforeUpdate = func() {
				current := extendedOf(t, fs, TablesPath, renameTestBucket)
				current[ExtendedKeyTags] = []byte(`{"keep":"1","other":"1"}`)
				fs.Put(TablesPath, renameTestBucket, current)
			}
			code, resp := runHandler(t, m, fs.Client, tc.operation, tc.input(t))
			require.Equal(t, http.StatusOK, code, resp.Message)
			var got map[string]string
			require.NoError(t, json.Unmarshal(extendedOf(t, fs, TablesPath, renameTestBucket)[ExtendedKeyTags], &got))
			assert.Equal(t, tc.want, got)
		})
	}
}

func numberedTags(n int) map[string]string {
	tags := make(map[string]string, n)
	for i := range n {
		tags[strconv.Itoa(i)] = "v"
	}
	return tags
}

func TestTagsAreCheckedWhereverTheyAreStored(t *testing.T) {
	fs, m := startRenameManager(t)
	for name, tags := range map[string]map[string]string{
		"long value": {"k": strings.Repeat("a", 257)},
		"long key":   {strings.Repeat("a", 129): "v"},
		"characters": {"k": "<"},
		"too many":   numberedTags(MaxResourceTags + 1),
	} {
		for operation, req := range map[string]any{
			"TagResource":       &TagResourceRequest{ResourceARN: mustBucketARN(t), Tags: tags},
			"CreateTableBucket": &CreateTableBucketRequest{Name: "other", Tags: tags},
			"CreateTable": &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"},
				Name: "other", Format: FormatIceberg, Tags: tags},
		} {
			code, resp := runHandler(t, m, fs.Client, operation, req)
			assert.Equal(t, http.StatusBadRequest, code, "%s with %s: %+v", operation, name, resp)
			assert.Equal(t, ErrCodeInvalidRequest, resp.Type, "%s with %s", operation, name)
		}
	}
	assert.NotContains(t, extendedOf(t, fs, TablesPath, renameTestBucket), ExtendedKeyTags)
	assert.Nil(t, fs.Get(TablesPath, "other"))
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "other"))
}

// The limit counts the tags a resource has after the request. One that has more
// from before can be read, changed and reduced.
func TestTagResourceCountsStoredTags(t *testing.T) {
	fs, m := startRenameManager(t)
	tableARN, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "t")
	require.NoError(t, err)
	for _, tc := range []struct{ arn, dir, name string }{
		{mustBucketARN(t), TablesPath, renameTestBucket},
		{tableARN, GetNamespacePath(renameTestBucket, "ns"), "t"},
	} {
		stored := func() (tags map[string]string) {
			require.NoError(t, json.Unmarshal(extendedOf(t, fs, tc.dir, tc.name)[ExtendedKeyTags], &tags))
			return tags
		}
		refused := func(tags map[string]string) {
			t.Helper()
			before := stored()
			code, resp := runHandler(t, m, fs.Client, "TagResource", &TagResourceRequest{ResourceARN: tc.arn, Tags: tags})
			assert.Equal(t, http.StatusBadRequest, code, "%+v", resp)
			assert.Equal(t, before, stored())
		}
		requireOK(t, m, fs, "TagResource", &TagResourceRequest{ResourceARN: tc.arn, Tags: numberedTags(MaxResourceTags)})
		requireOK(t, m, fs, "TagResource", &TagResourceRequest{ResourceARN: tc.arn, Tags: map[string]string{"0": "changed"}})
		assert.Equal(t, "changed", stored()["0"])
		refused(map[string]string{"extra": "v"})

		data, err := json.Marshal(numberedTags(MaxResourceTags + 10))
		require.NoError(t, err)
		extended := extendedOf(t, fs, tc.dir, tc.name)
		extended[ExtendedKeyTags] = data
		fs.Put(tc.dir, tc.name, extended)
		requireOK(t, m, fs, "ListTagsForResource", &ListTagsForResourceRequest{ResourceARN: tc.arn})
		requireOK(t, m, fs, "TagResource", &TagResourceRequest{ResourceARN: tc.arn, Tags: map[string]string{"0": "changed"}})
		refused(map[string]string{"extra": "v"})
		requireOK(t, m, fs, "UntagResource", &UntagResourceRequest{ResourceARN: tc.arn, TagKeys: []string{"0", "1"}})
		assert.Len(t, stored(), MaxResourceTags+8)
	}
}
