package s3api

import (
	"context"
	"encoding/xml"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/stretchr/testify/require"
)

func newLongMarkerTestServer(t *testing.T, tree map[string][]*filer_pb.Entry, config *BucketConfig) (*S3ApiServer, *recursiveFakeFiler) {
	t.Helper()
	tree["/buckets"] = []*filer_pb.Entry{{Name: "test", IsDirectory: true}}
	filer := &recursiveFakeFiler{fakeBucketDeleteFiler: &fakeBucketDeleteFiler{entriesByDir: tree}}
	s3a := newFailoverTestServer(t, startFakeFiler(t, filer))
	s3a.option.BucketsPath = "/buckets"
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("test", config)
	s3a.iam = &IdentityAccessManagement{}
	return s3a, filer
}

// The requests to the filer do not follow the length of a listing's parameters.
func TestListingWorkDoesNotFollowTheMarkerLength(t *testing.T) {
	const size = 200_000
	dashes := strings.Repeat("-", size)
	slashes := strings.Repeat("-/", size/2)
	folders := strings.Repeat("a.versions/", size/11)
	most := int32(2*s3_constants.MaxS3ObjectKeyLength + 20)

	for _, versioned := range []bool{false, true} {
		config := &BucketConfig{Name: "test"}
		if versioned {
			config.Versioning = s3_constants.VersioningEnabled
		}
		for _, list := range []struct {
			name    string
			handler func(*S3ApiServer) func(http.ResponseWriter, *http.Request)
			queries []string
		}{
			{"v2", func(s3a *S3ApiServer) func(http.ResponseWriter, *http.Request) { return s3a.ListObjectsV2Handler },
				[]string{"list-type=2&start-after=", "list-type=2&continuation-token=", "list-type=2&prefix=", "list-type=2&delimiter=/&start-after=", "list-type=2&delimiter="}},
			{"v1", func(s3a *S3ApiServer) func(http.ResponseWriter, *http.Request) { return s3a.ListObjectsV1Handler },
				[]string{"marker=", "prefix=", "delimiter=/&marker="}},
			{"versions", func(s3a *S3ApiServer) func(http.ResponseWriter, *http.Request) { return s3a.ListObjectVersionsHandler },
				[]string{"versions&key-marker=", "versions&prefix=", "versions&delimiter=/&key-marker="}},
		} {
			for _, query := range list.queries {
				for name, value := range map[string]string{"one name": dashes, "many folders": slashes, "versions folders": folders} {
					s3a, filer := newLongMarkerTestServer(t, filerTreeOf("/buckets/test", []string{"a", "b/c"}, nil), config)
					code, _ := listStatus(t, s3a, list.handler(s3a), query+value)
					require.Equal(t, http.StatusOK, code, "%s %s%s", list.name, query, name)
					requests := filer.lookupCalls.Load() + filer.directoryCalls.Load() + filer.recursiveCalls.Load()
					require.LessOrEqual(t, requests, most, "%s %s%s versioned %v", list.name, query, name, versioned)
				}
			}
		}
	}
}

// Files written through the filer can have keys that are longer than S3 allows.
func TestListingPagesOverLongKeys(t *testing.T) {
	stem := strings.Repeat("a-", 1500)
	deep := strings.Repeat("d-/", 500)
	keys := []string{
		stem + "/x", stem + "-/y", stem + "b", stem[:1200] + "/z", stem[:2500] + "/z", stem[:2500] + "!",
		"a-/1", "a/2", deep + "e", deep + "e-/f", "z",
	}
	s3a, filer := newLongMarkerTestServer(t, filerTreeOf("/buckets/test", keys, nil), &BucketConfig{Name: "test"})

	type listed struct {
		Contents              []struct{ Key string }
		IsTruncated           bool
		NextMarker            string
		NextContinuationToken string
	}
	for _, declined := range []bool{false, true} {
		filer.declined = declined
		for _, version := range []string{"v1", "v2"} {
			var got []string
			for marker := ""; ; {
				handler, query := s3a.ListObjectsV1Handler, "max-keys=1&marker="+marker
				if version == "v2" {
					handler, query = s3a.ListObjectsV2Handler, "list-type=2&max-keys=1&continuation-token="+marker
				}
				if marker == "" {
					query = query[:strings.LastIndex(query, "&")]
				}
				code, body := listStatus(t, s3a, handler, query)
				require.Equal(t, http.StatusOK, code)
				var page listed
				require.NoError(t, xml.Unmarshal([]byte(body), &page))
				for _, c := range page.Contents {
					got = append(got, c.Key)
				}
				next := page.NextMarker + page.NextContinuationToken
				if !page.IsTruncated {
					break
				}
				require.Greater(t, next, marker)
				marker = next
			}
			require.ElementsMatch(t, keys, got, "%s declined %v", version, declined)
			require.IsIncreasing(t, got, "%s declined %v", version, declined)
		}
	}

	// a marker that is no key, between the long names
	for _, marker := range []string{stem[:2400], stem[:2501], stem[:2999], stem + "-"} {
		var want []string
		for _, key := range keys {
			if key > marker {
				want = append(want, key)
			}
		}
		response, err := s3a.listFilerEntries(context.Background(), listObjectsRequest{bucket: "test", marker: marker, requestMarker: marker, maxKeys: 1000})
		require.NoError(t, err)
		var got []string
		for _, c := range response.Contents {
			got = append(got, c.Key)
		}
		require.ElementsMatch(t, want, got, "marker of %d bytes", len(marker))
	}
}
