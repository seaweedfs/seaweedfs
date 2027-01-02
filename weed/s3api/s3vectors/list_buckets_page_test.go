package s3vectors

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// pageVectorBuckets lists with a page size of one until the token runs out,
// collecting every bucket name shown and every nextToken returned.
func (e *authTestEnv) pageVectorBuckets(ident *s3api.Identity) (names, tokens []string) {
	e.t.Helper()
	one := 1
	req := &ListVectorBucketsRequest{MaxResults: &one}
	for {
		w := e.vectorResp(ident, e.s.handleListVectorBuckets, req)
		if w.Code != http.StatusOK {
			e.t.Fatalf("list vector buckets: %d %s", w.Code, w.Body.String())
		}
		var resp ListVectorBucketsResponse
		if err := json.Unmarshal(w.Body.Bytes(), &resp); err != nil {
			e.t.Fatalf("decode list: %v", err)
		}
		for _, b := range resp.VectorBuckets {
			names = append(names, b.VectorBucketName)
		}
		if resp.NextToken == "" {
			return names, tokens
		}
		tokens = append(tokens, resp.NextToken)
		req.NextToken = resp.NextToken
	}
}

// Pages stay full and continue past the buckets that are left out, and a token
// names only a bucket of its page.
func TestListVectorBucketsTokenNamesOnlyVisibleBuckets(t *testing.T) {
	e := newAuthTestEnv(t)
	alice := &s3api.Identity{Name: "alice", Account: &s3api.Account{Id: "alice"}, Actions: createActions}
	bob := &s3api.Identity{Name: "bob", Account: &s3api.Account{Id: "bob"}, Actions: createActions}
	stranger := &s3api.Identity{Name: "stranger", Account: &s3api.Account{Id: "stranger"}}
	e.createBuckets(alice, "a")
	e.createBuckets(bob, "b")
	e.createBuckets(alice, "y")
	e.createBuckets(bob, "z")
	for i := 0; i <= vectorsMaxListPage; i++ {
		var resp map[string]interface{}
		if err := e.admin.Execute(context.Background(), e.client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{
			Name: fmt.Sprintf("v-hidden-%04d", i), Format: s3tables.FormatLance,
		}, &resp, ""); err != nil {
			t.Fatalf("create hidden bucket: %v", err)
		}
	}

	for ident, want := range map[*s3api.Identity][]string{
		alice:    {"v-a", "v-y"},
		bob:      {"v-b", "v-z"},
		stranger: nil,
	} {
		names, tokens := e.pageVectorBuckets(ident)
		if !slices.Equal(names, want) || !slices.Equal(tokens, want) {
			t.Fatalf("%s: listed %v with tokens %v, want %v for both", ident.Name, names, tokens, want)
		}
	}
}
