package s3tables

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// boundedListClient fails a request that lists more often than it should need.
type boundedListClient struct {
	filer_pb.SeaweedFilerClient
	left int
}

func (c *boundedListClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if c.left--; c.left < 0 {
		return nil, errors.New("the listing makes no progress")
	}
	return c.SeaweedFilerClient.ListEntries(ctx, in, opts...)
}

// listPage runs one page of a listing and returns the names and the next token.
type listPage func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, token string, size int) ([]string, string)

func execList[R any](t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, operation string, req any) (resp R) {
	t.Helper()
	require.NoError(t, m.Execute(context.Background(), NewManagerClient(&boundedListClient{client, 20}), operation, req, &resp, DefaultAccountID))
	return resp
}

func tablesPage(namespace []string) listPage {
	return func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, token string, size int) (names []string, _ string) {
		resp := execList[ListTablesResponse](t, m, client, "ListTables", &ListTablesRequest{TableBucketARN: mustBucketARN(t), Namespace: namespace, ContinuationToken: token, MaxTables: size})
		for _, table := range resp.Tables {
			names = append(names, table.Namespace[0]+"/"+table.Name)
		}
		return names, resp.ContinuationToken
	}
}

var listings = map[string]struct {
	page listPage
	want []string
}{
	"buckets": {func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, token string, size int) (names []string, _ string) {
		resp := execList[ListTableBucketsResponse](t, m, client, "ListTableBuckets", &ListTableBucketsRequest{ContinuationToken: token, MaxBuckets: size})
		for _, bucket := range resp.TableBuckets {
			names = append(names, bucket.Name)
		}
		return names, resp.ContinuationToken
	}, []string{renameTestBucket}},
	"namespaces": {func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, token string, size int) (names []string, _ string) {
		resp := execList[ListNamespacesResponse](t, m, client, "ListNamespaces", &ListNamespacesRequest{TableBucketARN: mustBucketARN(t), ContinuationToken: token, MaxNamespaces: size})
		for _, namespace := range resp.Namespaces {
			names = append(names, namespace.Namespace[0])
		}
		return names, resp.ContinuationToken
	}, []string{"ns1", "ns2"}},
	"views": {func(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, token string, size int) (names []string, _ string) {
		resp := execList[ListViewsResponse](t, m, client, "ListViews", &ListViewsRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns1"}, ContinuationToken: token, MaxViews: size})
		for _, view := range resp.Views {
			names = append(names, view.Name)
		}
		return names, resp.ContinuationToken
	}, []string{"v1", "v2"}},
	"tables of a namespace": {tablesPage([]string{"ns1"}), []string{"ns1/a", "ns1/b", "ns1/c"}},
	"tables of a bucket":    {tablesPage(nil), []string{"ns1/a", "ns1/b", "ns1/c", "ns2/a", "ns2/b", "ns2/c"}},
}

// A token comes from the client, and may name anything, such as a last entry
// that is no namespace, table or view.
func TestListingsEndOnAnyToken(t *testing.T) {
	for _, last := range []string{".hidden", "zz", "zz-file"} {
		fs, m := startEmptyBucket(t)
		dirs := []string{TablesPath, GetTableBucketPath(renameTestBucket)}
		if last != ".hidden" {
			// a hidden entry is the last one only without a namespace
			requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns1"}})
			dirs = append(dirs, GetNamespacePath(renameTestBucket, "ns1"))
		}
		for _, dir := range dirs {
			if last == "zz-file" {
				fs.PutFile(dir, last, time.Now())
			} else {
				fs.Put(dir, last, nil)
			}
		}
		for name, listing := range listings {
			if last == ".hidden" && (name == "views" || name == "tables of a namespace") {
				continue
			}
			for _, token := range []string{last, last + "/", last + "/x", last + "/x/y", "/", "/x", ".", "zzz/x"} {
				t.Run(last+" "+name+" "+strings.ReplaceAll(token, "/", "|"), func(t *testing.T) {
					listing.page(t, m, fs.Client, token, 1)
				})
			}
		}
	}
}

func TestListingsReturnEverythingOnce(t *testing.T) {
	fs, m := startEmptyBucket(t)
	for _, namespace := range []string{"ns1", "ns2"} {
		requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{namespace}})
		for _, name := range []string{"a", "b", "c"} {
			requireOK(t, m, fs, "CreateTable", createTableRequest(t, namespace, name))
		}
	}
	for _, name := range []string{"v1", "v2"} {
		requireOK(t, m, fs, "CreateView", &CreateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns1"}, Name: name})
	}
	for name, listing := range listings {
		for size := 1; size <= len(listing.want)+1; size++ {
			var got []string
			token := ""
			for range 2 * len(listing.want) {
				var names []string
				names, token = listing.page(t, m, fs.Client, token, size)
				if got = append(got, names...); token == "" {
					break
				}
			}
			assert.Equal(t, listing.want, got, "%s, %d a page", name, size)
			assert.Empty(t, token, "%s, %d a page", name, size)
		}
	}
}
