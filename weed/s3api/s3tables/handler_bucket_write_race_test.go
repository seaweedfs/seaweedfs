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
)

// A bucket or namespace write decides on the bucket's owner, policy and tags
// as one lookup returned them. The bucket's policy denies the owner while the
// bucket is tagged env=closed; at the start of a later lookup of the bucket it
// becomes one denying env=open and the tag flips to open, so no state of the
// bucket lets the owner in. A write comparing the policy finds it put back.
func TestBucketWritesDecideOnOneRead(t *testing.T) {
	const denyClosed = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"s3tables:TableBucketTag/env":"closed"}}}]}`
	const denyOpen = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*","Condition":{"StringEquals":{"s3tables:TableBucketTag/env":"open"}}}]}`
	arn := mustBucketARN(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	flip := [2]string{denyOpen, "open"}
	putBack := [2]string{denyClosed, "closed"}

	for _, tc := range []struct {
		name      string
		operation string
		input     interface{}
		then      map[int][2]string // at the start of the n-th bucket lookup: policy, env
		check     func(t *testing.T, fs *s3tablestest.MemFiler)
	}{
		{"CreateNamespace", "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns2"}},
			map[int][2]string{3: flip}, func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Nil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns2"), "no namespace is created")
			}},
		{"UpdateNamespace", "UpdateNamespace", &UpdateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}, Properties: map[string]string{"k": "v"}},
			map[int][2]string{2: flip}, func(t *testing.T, fs *s3tablestest.MemFiler) {
				var metadata namespaceMetadata
				require.NoError(t, json.Unmarshal(fs.Get(GetTableBucketPath(renameTestBucket), "ns").Extended[ExtendedKeyMetadata], &metadata))
				require.NotContains(t, metadata.Properties, "k", "the namespace is not updated")
			}},
		{"DeleteNamespace", "DeleteNamespace", &DeleteNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}},
			map[int][2]string{2: flip}, func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.NotNil(t, fs.Get(GetTableBucketPath(renameTestBucket), "ns"), "the namespace stays")
			}},
		{"DeleteTableBucket", "DeleteTableBucket", &DeleteTableBucketRequest{TableBucketARN: arn},
			map[int][2]string{3: flip}, func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.NotNil(t, fs.Get(TablesPath, renameTestBucket), "the bucket stays")
			}},
		{"PutTableBucketPolicy", "PutTableBucketPolicy", &PutTableBucketPolicyRequest{TableBucketARN: arn, ResourcePolicy: denyOpen},
			map[int][2]string{3: flip, 4: putBack}, func(t *testing.T, fs *s3tablestest.MemFiler) {
				require.Equal(t, denyClosed, string(fs.Get(TablesPath, renameTestBucket).Extended[ExtendedKeyPolicy]), "the bucket's policy stays")
			}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			// The deletes need an empty namespace and bucket.
			empty := map[string][2]string{"DeleteNamespace": {nsPath, "t"}, "DeleteTableBucket": {GetTableBucketPath(renameTestBucket), "ns"}}
			if e, ok := empty[tc.operation]; ok {
				_, err := fs.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{Directory: e[0], Name: e[1], IsRecursive: true})
				require.NoError(t, err)
			}
			set := func(policy, env string) {
				ext := maps.Clone(fs.Get(TablesPath, renameTestBucket).Extended)
				ext[ExtendedKeyPolicy] = []byte(policy)
				tags, err := json.Marshal(map[string]string{"env": env})
				require.NoError(t, err)
				ext[ExtendedKeyTags] = tags
				fs.Put(TablesPath, renameTestBucket, ext)
			}
			set(denyClosed, "closed")
			m.SetTrusted(false)
			m.SetDefaultAllow(false)
			lookups := 0
			fs.OnLookup = func(dir, name string) {
				if dir != TablesPath || name != renameTestBucket {
					return
				}
				lookups++
				if change, ok := tc.then[lookups]; ok {
					set(change[0], change[1])
				}
			}

			body, err := json.Marshal(tc.input)
			require.NoError(t, err)
			identity := &testIdentity{Name: DefaultAccountID, Account: &testIdentityAccount{Id: DefaultAccountID}}
			req, err := newManagerRequest(s3_constants.SetIdentityInContext(assignedCtx(), identity), tc.operation, body, DefaultAccountID)
			require.NoError(t, err)
			recorder := httptest.NewRecorder()
			m.handler.HandleRequest(recorder, req, NewManagerClient(fs.Client))
			fs.OnLookup = nil

			// A caller the target hides itself from is told it is not there.
			require.Contains(t, []int{http.StatusForbidden, http.StatusNotFound}, recorder.Code, "%s", recorder.Body.String())
			tc.check(t, fs)
		})
	}
}

// An absent target whose bucket cannot be read is refused rather than judged
// without the bucket's policy.
func TestAbsentTargetRefusedWhenTheBucketCannotBeRead(t *testing.T) {
	fs, m := startRenameManager(t)
	req, err := newManagerRequest(assignedCtx(), "GetTable", nil, "admin")
	require.NoError(t, err)
	arn, err := BuildTableARN(DefaultRegion, DefaultAccountID, renameTestBucket, "ns", "missing")
	require.NoError(t, err)
	authorize := func(client filer_pb.SeaweedFilerClient) bool {
		return m.handler.authorizeAbsentTarget(req, NewManagerClient(client), "GetTable", renameTestBucket, "ns", "missing", arn, nil)
	}

	require.True(t, authorize(fs.Client), "a readable bucket lets the caller in")
	unreadable := &failNthLookupClient{SeaweedFilerClient: fs.Client, target: GetTableBucketPath(renameTestBucket), nth: 1}
	require.False(t, authorize(unreadable), "an unreadable bucket refuses")
}
