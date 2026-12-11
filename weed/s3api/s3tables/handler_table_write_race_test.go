package s3tables

import (
	"context"
	"encoding/json"
	"maps"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// entryLookupClient runs then[n] once the n-th lookup of dir/name has
// returned, so whatever the operation reads next finds the entry changed.
type entryLookupClient struct {
	filer_pb.SeaweedFilerClient
	dir, name string
	then      map[int]func()
	lookups   int
}

func (c *entryLookupClient) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.LookupDirectoryEntry(ctx, req, opts...)
	if req.Directory == c.dir && req.Name == c.name {
		c.lookups++
		if then := c.then[c.lookups]; then != nil {
			then()
		}
	}
	return resp, err
}

// runTableRequestAs runs operation as account and returns the status and the
// raw body.
func runTableRequestAs(t *testing.T, m *Manager, client filer_pb.SeaweedFilerClient, account, operation string, input interface{}) (int, []byte) {
	t.Helper()
	body, err := json.Marshal(input)
	require.NoError(t, err)
	identity := &testIdentity{Name: account, Account: &testIdentityAccount{Id: account}}
	req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), operation, body, account)
	require.NoError(t, err)
	recorder := httptest.NewRecorder()
	m.handler.HandleRequest(recorder, req, NewManagerClient(client))
	return recorder.Code, recorder.Body.Bytes()
}

// A write on a table decides on the owner, policy and tags of the table and of
// its bucket as one lookup of each returned them. Between two lookups of one
// of them, the policy that lets the caller in while the entry is tagged
// env=open is removed and the tag set to open, so at no instant is the caller
// allowed: an operation that took the policy from one lookup and the tags from
// the next would let it in.
//
// The bucket's policy grants on its own tag. A table's policy grants on the
// table's tag; where only the bucket's policy or the owner may grant, the
// table's policy refuses the owner on the table's tag instead, and between two
// lookups it is replaced by one refusing the other value and the tag flipped.
// A write that compares the table's policy finds it put back by then.
func TestTableWritesDecideOnOneRead(t *testing.T) {
	const bucketGrant = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"s3tables:TableBucketTag/env":"open"}}}]}`
	const tableGrant = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"open"}}}]}`
	const denyClosed = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"closed"}}}]}`
	const denyOpen = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"aws:ResourceTag/env":"open"}}}]}`
	// readOnly is the table's policy where the bucket's decides: it grants
	// nothing these writes need.
	const readOnly = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTable","Resource":"*"}]}`
	const newPolicy = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":"*","Action":"s3tables:GetTableMetadataLocation","Resource":"*"}]}`
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	arn := mustBucketARN(t)
	tableARN, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "t")
	require.NoError(t, err)
	const firstLocation = "s3://" + renameTestBucket + "/ns/t/metadata/v3.metadata.json"
	const nextLocation = "s3://" + renameTestBucket + "/ns/t/metadata/v4.metadata.json"

	type entry struct{ dir, name string }
	bucket, table := entry{TablesPath, renameTestBucket}, entry{nsPath, "t"}
	set := func(fs *s3tablestest.MemFiler, e entry, policy, env string) {
		ext := maps.Clone(fs.Get(e.dir, e.name).Extended)
		delete(ext, ExtendedKeyPolicy)
		if policy != "" {
			ext[ExtendedKeyPolicy] = []byte(policy)
		}
		tags, err := json.Marshal(map[string]string{"env": env})
		require.NoError(t, err)
		ext[ExtendedKeyTags] = tags
		fs.Put(e.dir, e.name, ext)
	}
	tableUnchanged := func(policy string) func(t *testing.T, fs *s3tablestest.MemFiler) {
		return func(t *testing.T, fs *s3tablestest.MemFiler) {
			got := fs.Get(nsPath, "t")
			require.NotNil(t, got, "the table stays")
			var metadata tableMetadataInternal
			require.NoError(t, json.Unmarshal(got.Extended[ExtendedKeyMetadata], &metadata))
			require.Equal(t, firstLocation, metadata.MetadataLocation, "the table is not updated")
			require.Equal(t, policy, string(got.Extended[ExtendedKeyPolicy]), "the table's policy stays")
			var tags map[string]string
			require.NoError(t, json.Unmarshal(got.Extended[ExtendedKeyTags], &tags))
			require.Equal(t, map[string]string{"env": "closed"}, tags, "the table's tags stay")
		}
	}
	bucketUnchanged := func(t *testing.T, fs *s3tablestest.MemFiler) {
		var tags map[string]string
		require.NoError(t, json.Unmarshal(fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyTags], &tags))
		require.NotContains(t, tags, "k", "the bucket's tags are not written")
	}
	noNewTable := func(name string) func(t *testing.T, fs *s3tablestest.MemFiler) {
		return func(t *testing.T, fs *s3tablestest.MemFiler) {
			require.Nil(t, fs.Get(nsPath, name), "no table is created")
		}
	}

	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		account   string // the caller; "" for one that owns nothing
		// The entry whose lookups are watched, its policy before the request,
		// and what then[n] sets it to after its n-th lookup. The other entry
		// carries tag env=closed and, for the bucket, no policy; the table
		// keeps readOnly when the bucket is watched.
		watched  entry
		policy   string
		then     map[int][2]string // policy, env
		wantCode int
		wantType string
		check    func(t *testing.T, fs *s3tablestest.MemFiler)
	}{
		// The bucket's policy grants; it is read across two lookups.
		{"DeleteTable, bucket", "DeleteTable", &DeleteTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t"}, "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, tableUnchanged(readOnly)},
		{"UpdateTable, bucket", "UpdateTable", &UpdateTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t", MetadataLocation: nextLocation}, "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, tableUnchanged(readOnly)},
		{"PutTablePolicy, bucket", "PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t", ResourcePolicy: newPolicy}, "",
			bucket, bucketGrant, map[int][2]string{1: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, tableUnchanged(readOnly)},
		{"DeleteTablePolicy, bucket", "DeleteTablePolicy", &DeleteTablePolicyRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t"}, "",
			bucket, bucketGrant, map[int][2]string{1: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, tableUnchanged(readOnly)},
		{"TagResource table, bucket", "TagResource", &TagResourceRequest{ResourceARN: tableARN, Tags: map[string]string{"k": "v"}}, "",
			bucket, bucketGrant, map[int][2]string{1: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, tableUnchanged(readOnly)},
		{"UntagResource table, bucket", "UntagResource", &UntagResourceRequest{ResourceARN: tableARN, TagKeys: []string{"env"}}, "",
			bucket, bucketGrant, map[int][2]string{1: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, tableUnchanged(readOnly)},
		{"TagResource bucket", "TagResource", &TagResourceRequest{ResourceARN: arn, Tags: map[string]string{"k": "v"}}, "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, bucketUnchanged},
		{"UntagResource bucket", "UntagResource", &UntagResourceRequest{ResourceARN: arn, TagKeys: []string{"env"}}, "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Contains(t, string(fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyTags]), `"env"`, "the bucket's tag stays")
			}},
		{"CreateTable, bucket", "CreateTable", createTableRequest(t, "ns", "t2"), "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, noNewTable("t2")},
		{"RegisterTable, bucket", "RegisterTable", &RegisterTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "r",
			MetadataLocation: "s3://" + renameTestBucket + "/ns/r/metadata/v1.metadata.json"}, "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied, noNewTable("r")},
		{"RenameTable, bucket", "RenameTable", renameTToT2(t, ""), "",
			bucket, bucketGrant, map[int][2]string{2: {"", "open"}}, http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				tableUnchanged(readOnly)(t, fs)
				noNewTable("t2")(t, fs)
			}},

		// The table's policy grants; it is read across two lookups. A caller
		// the table hides itself from is told there is no such table.
		{"DeleteTable, table", "DeleteTable", &DeleteTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t"}, "",
			table, tableGrant, map[int][2]string{2: {"", "open"}}, http.StatusNotFound, ErrCodeNoSuchTable,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.NotNil(t, fs.Get(nsPath, "t"), "the table stays")
			}},
		// The update compares the table's policy, which is back by then.
		{"UpdateTable, table", "UpdateTable", &UpdateTableRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t", MetadataLocation: nextLocation}, "",
			table, tableGrant, map[int][2]string{2: {"", "open"}, 3: {tableGrant, "closed"}}, http.StatusNotFound, ErrCodeNoSuchTable, tableUnchanged(tableGrant)},
		// Only a Deny in the table's policy refuses the owner here.
		{"TagResource, table", "TagResource", &TagResourceRequest{ResourceARN: tableARN, Tags: map[string]string{"k": "v"}}, DefaultAccountID,
			table, denyClosed, map[int][2]string{2: {denyOpen, "open"}}, http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.NotContains(t, string(fs.Get(nsPath, "t").Extended[ExtendedKeyTags]), `"k"`, "the table's tags are not written")
			}},
		{"PutTablePolicy, table", "PutTablePolicy", &PutTablePolicyRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Name: "t", ResourcePolicy: newPolicy}, DefaultAccountID,
			table, denyClosed, map[int][2]string{2: {denyOpen, "open"}, 3: {denyClosed, "closed"}}, http.StatusForbidden, ErrCodeAccessDenied,
			func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Equal(t, denyClosed, string(fs.Get(nsPath, "t").Extended[ExtendedKeyPolicy]), "the table's policy stays")
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			set(fs, bucket, "", "closed")
			set(fs, table, readOnly, "closed")
			set(fs, tc.watched, tc.policy, "closed")
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			then := map[int]func(){}
			for n, change := range tc.then {
				change := change
				then[n] = func() { set(fs, tc.watched, change[0], change[1]) }
			}
			client := &entryLookupClient{SeaweedFilerClient: fs.Client, dir: tc.watched.dir, name: tc.watched.name, then: then}
			account := tc.account
			if account == "" {
				account = "reader"
			}

			code, body := runTableRequestAs(t, m, client, account, tc.operation, tc.input)
			var errResp S3TablesError
			if code != http.StatusOK {
				require.NoError(t, json.Unmarshal(body, &errResp), "%s", body)
			}
			if code != tc.wantCode || errResp.Type != tc.wantType {
				t.Errorf("%s = %d %q %q, want %d %q", tc.operation, code, errResp.Type, errResp.Message, tc.wantCode, tc.wantType)
			}
			tc.check(t, fs)
		})
	}
}
