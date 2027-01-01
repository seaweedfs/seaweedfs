package s3api

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/lance"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

type stsIcebergVendor struct{ s3a *S3ApiServer }

func (v stsIcebergVendor) VendTableCredentials(ctx context.Context, principal, bucket, prefix string, readOnly bool, seconds int64) (*iceberg.VendedCredentials, error) {
	creds, err := v.s3a.VendTableCredentials(ctx, principal, bucket, prefix, readOnly, seconds)
	if err != nil {
		return nil, err
	}
	return &iceberg.VendedCredentials{AccessKeyID: creds.AccessKeyID, SecretAccessKey: creds.SecretAccessKey, SessionToken: creds.SessionToken, Expiration: creds.Expiration}, nil
}

type stsLanceVendor struct{ s3a *S3ApiServer }

func (v stsLanceVendor) VendTableCredentials(ctx context.Context, principal, bucket, prefix string, readOnly bool) (*lance.VendedCredentials, error) {
	creds, err := v.s3a.VendTableCredentials(ctx, principal, bucket, prefix, readOnly, 0)
	if err != nil {
		return nil, err
	}
	return &lance.VendedCredentials{AccessKeyID: creds.AccessKeyID, SecretAccessKey: creds.SecretAccessKey, SessionToken: creds.SessionToken, Expiration: creds.Expiration}, nil
}

// vendingCatalogs is a gateway whose two catalogs vend real sessions.
type vendingCatalogs struct {
	t              *testing.T
	s3a            *S3ApiServer
	fs             *s3tablestest.MemFiler
	iceberg, lance *mux.Router
}

func newVendingCatalogs(t *testing.T) *vendingCatalogs {
	t.Helper()
	s3a, _, fs := newRowsTestServerOnFiler(t)
	addRowsIdentity(s3a, "writer", s3_constants.ACTION_ADMIN)
	s3a.iam.SetIAMIntegration(vendingServer(t).iam.iamIntegration.(*S3IAMIntegration))
	s3a.iam.vendedRecordLive = newVendedRecordCheck(s3a.withFilerClient)
	s3a.SetIcebergCredentialRole("arn:aws:iam::role/IcebergTableAccess", 3600)
	c := &vendingCatalogs{t: t, s3a: s3a, fs: fs, iceberg: mux.NewRouter().SkipClean(true), lance: mux.NewRouter().SkipClean(true)}
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	client := s3tables.NewManagerClient(fs.Client)
	var bucket s3tables.CreateTableBucketResponse
	require.NoError(t, manager.Execute(t.Context(), client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "lance-bucket", Format: s3tables.FormatLance}, &bucket, "writer"))
	require.NoError(t, manager.Execute(t.Context(), client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: bucket.ARN, Namespace: []string{"ns"}}, nil, "writer"))

	icebergServer := iceberg.NewServer(s3a, s3a)
	icebergServer.SetS3Endpoint("http://localhost:8333")
	icebergServer.SetCredentialVendor(stsIcebergVendor{s3a})
	icebergServer.RegisterRoutes(c.iceberg)
	lanceServer := lance.NewServer(s3a, s3a)
	lanceServer.SetCredentialVendor(stsLanceVendor{s3a})
	lanceServer.RegisterRoutes(c.lance)
	return c
}

// call sends a request to a catalog and returns the credentials in its answer.
func (c *vendingCatalogs) call(catalog *mux.Router, method, target, body string) *VendedCredentials {
	c.t.Helper()
	creds, _ := c.callWithUUID(catalog, method, target, body)
	return creds
}

// callWithUUID is call for an answer that has a table, whose UUID it returns.
func (c *vendingCatalogs) callWithUUID(catalog *mux.Router, method, target, body string) (*VendedCredentials, string) {
	c.t.Helper()
	r := httptest.NewRequest(method, "http://localhost:8333"+target, strings.NewReader(body))
	r.Header.Set(s3_constants.IcebergAccessDelegation, "vended-credentials")
	signRowsRequest(c.t, r, "writer", strings.NewReader(body))
	w := httptest.NewRecorder()
	catalog.ServeHTTP(w, r)
	require.Less(c.t, w.Code, 300, "%s %s: %s", method, target, w.Body.String())
	var resp struct {
		Metadata struct {
			UUID string `json:"table-uuid"`
		} `json:"metadata"`
		Config         map[string]string `json:"config"`
		StorageOptions map[string]string `json:"storage_options"`
	}
	_ = json.Unmarshal(w.Body.Bytes(), &resp)
	if resp.StorageOptions != nil {
		return &VendedCredentials{AccessKeyID: resp.StorageOptions["aws_access_key_id"], SessionToken: resp.StorageOptions["aws_session_token"]}, ""
	}
	return &VendedCredentials{AccessKeyID: resp.Config["s3.access-key-id"], SessionToken: resp.Config["s3.session-token"]}, resp.Metadata.UUID
}

// use is the answer to a request with the session.
func (c *vendingCatalogs) use(creds *VendedCredentials, method string) s3err.ErrorCode {
	c.t.Helper()
	require.NotEmpty(c.t, creds.SessionToken)
	r := mux.SetURLVars(httptest.NewRequest(method, "http://localhost:8333/b/o", nil), map[string]string{"bucket": rowsTestBucket, "object": "ns/file"})
	_, _, errCode := c.s3a.iam.validateSTSSessionToken(r, creds.SessionToken, creds.AccessKeyID)
	return errCode
}

const (
	icebergTables = "/v1/" + rowsTestBucket + "/namespaces/ns/tables"
	icebergViews  = "/v1/" + rowsTestBucket + "/namespaces/ns/views"
	vendedSchema  = `"schema":{"type":"struct","schema-id":0,"fields":[{"id":1,"name":"id","required":true,"type":"int"}]}`
	paidLocation  = "s3://" + rowsTestBucket + "/ns/paid"
)

func createAt(name, location string, more string) string {
	return `{"name":"` + name + `","location":"` + location + `",` + vendedSchema + more + `}`
}

// A vended session works as long as the table or view it was issued for is
// there, under any name, and not for the next one at its location.
func TestVendedSessionEndsWithItsTable(t *testing.T) {
	for name, tc := range map[string]struct {
		// issue creates the record named first and returns its sessions.
		issue func(c *vendingCatalogs) []*VendedCredentials
		// rename gives it the name second, and drop removes it.
		rename, drop func(c *vendingCatalogs)
		// again creates another record at its location.
		again func(c *vendingCatalogs) *VendedCredentials
	}{
		"table": {
			issue: func(c *vendingCatalogs) []*VendedCredentials {
				return []*VendedCredentials{
					c.call(c.iceberg, http.MethodPost, icebergTables, createAt("first", paidLocation, "")),
					c.call(c.iceberg, http.MethodGet, icebergTables+"/first", ""),
				}
			},
			rename: func(c *vendingCatalogs) { c.renameIceberg("tables") },
			drop:   func(c *vendingCatalogs) { c.call(c.iceberg, http.MethodDelete, icebergTables+"/second", "") },
			again: func(c *vendingCatalogs) *VendedCredentials {
				return c.call(c.iceberg, http.MethodPost, icebergTables, createAt("second", paidLocation, ""))
			},
		},
		"staged table": {
			issue: func(c *vendingCatalogs) []*VendedCredentials {
				staged, uuid := c.callWithUUID(c.iceberg, http.MethodPost, icebergTables, createAt("first", paidLocation, `,"stage-create":true`))
				require.Equal(c.t, s3err.ErrNone, c.use(staged, http.MethodPut), "before the commit")
				c.call(c.iceberg, http.MethodPost, icebergTables+"/first", `{"requirements":[{"type":"assert-create"}],"updates":[{"action":"assign-uuid","uuid":"`+uuid+`"}]}`)
				return []*VendedCredentials{staged}
			},
			rename: func(c *vendingCatalogs) { c.renameIceberg("tables") },
			drop:   func(c *vendingCatalogs) { c.call(c.iceberg, http.MethodDelete, icebergTables+"/second", "") },
			again: func(c *vendingCatalogs) *VendedCredentials {
				return c.call(c.iceberg, http.MethodPost, icebergTables, createAt("second", paidLocation, ""))
			},
		},
		"view": {
			issue: func(c *vendingCatalogs) []*VendedCredentials {
				return []*VendedCredentials{
					c.createView("first"),
					c.call(c.iceberg, http.MethodGet, icebergViews+"/first", ""),
					c.call(c.iceberg, http.MethodPost, icebergViews+"/first", `{"requirements":[],"updates":[]}`),
				}
			},
			rename: func(c *vendingCatalogs) { c.renameIceberg("views") },
			drop:   func(c *vendingCatalogs) { c.call(c.iceberg, http.MethodDelete, icebergViews+"/second", "") },
			again:  func(c *vendingCatalogs) *VendedCredentials { return c.createView("second") },
		},
		"lance table": {
			issue: func(c *vendingCatalogs) []*VendedCredentials {
				return []*VendedCredentials{
					c.call(c.lance, http.MethodPost, lanceTable("first")+"/declare", `{"vend_credentials":true}`),
					c.call(c.lance, http.MethodPost, lanceTable("first")+"/describe", `{"vend_credentials":true}`),
				}
			},
			rename: func(c *vendingCatalogs) {
				c.call(c.lance, http.MethodPost, lanceTable("first")+"/rename", `{"new_table_name":"second"}`)
			},
			drop: func(c *vendingCatalogs) { c.call(c.lance, http.MethodPost, lanceTable("second")+"/drop", "{}") },
			again: func(c *vendingCatalogs) *VendedCredentials {
				return c.call(c.lance, http.MethodPost, lanceTable("first")+"/declare", `{"vend_credentials":true}`)
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			c := newVendingCatalogs(t)
			sessions := tc.issue(c)
			all := func(method string, want s3err.ErrorCode, when string) {
				t.Helper()
				for i, session := range sessions {
					require.Equal(t, want, c.use(session, method), "session %d %s", i, when)
				}
			}
			all(http.MethodPut, s3err.ErrNone, "of the record")
			tc.rename(c)
			all(http.MethodPut, s3err.ErrNone, "after a rename")
			all(http.MethodPut, s3err.ErrNone, "after a rename, again")
			tc.drop(c)
			all(http.MethodPut, s3err.ErrAccessDenied, "after the drop")
			all(http.MethodHead, s3err.ErrNoSuchKey, "after the drop")
			next := tc.again(c)
			all(http.MethodPut, s3err.ErrAccessDenied, "with another record there")
			require.Equal(t, s3err.ErrNone, c.use(next, http.MethodPut), "the next record's own session")
		})
	}
}

func lanceTable(name string) string {
	return "/v1/table/lance-bucket$ns$" + name
}

func (c *vendingCatalogs) renameIceberg(kind string) {
	c.t.Helper()
	c.call(c.iceberg, http.MethodPost, "/v1/"+rowsTestBucket+"/"+kind+"/rename",
		`{"source":{"namespace":["ns"],"name":"first"},"destination":{"namespace":["ns"],"name":"second"}}`)
}

func (c *vendingCatalogs) createView(name string) *VendedCredentials {
	c.t.Helper()
	return c.call(c.iceberg, http.MethodPost, icebergViews, `{"name":"`+name+`",`+vendedSchema+`,"view-version":{"version-id":1,"schema-id":0,"timestamp-ms":1,"summary":{},"default-namespace":["ns"],"representations":[{"type":"sql","sql":"SELECT 1","dialect":"spark"}]},"properties":{}}`)
}

// filerCalls counts what a request asks the filer.
type filerCalls struct {
	filer_pb.SeaweedFilerClient
	lookups, listings int
}

func (f *filerCalls) LookupDirectoryEntry(ctx context.Context, in *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.lookups++
	return f.SeaweedFilerClient.LookupDirectoryEntry(ctx, in, opts...)
}

func (f *filerCalls) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	f.listings++
	return f.SeaweedFilerClient.ListEntries(ctx, in, opts...)
}

// A request with a vended session looks its table up once. The table bucket is
// listed only to find a renamed table, and only by the first request after the
// rename or the drop.
func TestVendedSessionLookups(t *testing.T) {
	c := newVendingCatalogs(t)
	calls := &filerCalls{SeaweedFilerClient: c.fs.Client}
	c.s3a.iam.vendedRecordLive = newVendedRecordCheck(func(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error { return fn(calls) })
	session := c.call(c.iceberg, http.MethodPost, icebergTables, createAt("first", paidLocation, ""))
	use := func(want s3err.ErrorCode) (lookups, listings int) {
		t.Helper()
		calls.lookups, calls.listings = 0, 0
		require.Equal(t, want, c.use(session, http.MethodPut))
		return calls.lookups, calls.listings
	}
	once := func() {
		t.Helper()
		lookups, listings := use(s3err.ErrNone)
		require.Equal(t, []int{1, 0}, []int{lookups, listings})
	}
	once()
	once()
	c.renameIceberg("tables")
	_, listings := use(s3err.ErrNone)
	require.NotZero(t, listings)
	once()
	c.call(c.iceberg, http.MethodDelete, icebergTables+"/second", "")
	_, listings = use(s3err.ErrAccessDenied)
	require.NotZero(t, listings)
	lookups, listings := use(s3err.ErrAccessDenied)
	require.Equal(t, []int{0, 0}, []int{lookups, listings})
}

// A record that cannot be read answers with an error, and a session without
// one, from before sessions had it, works until it expires.
func TestVendedSessionOfAnUnreadableTable(t *testing.T) {
	c := newVendingCatalogs(t)
	session := c.call(c.iceberg, http.MethodGet, icebergTables+"/events", "")
	require.Equal(t, s3err.ErrNone, c.use(session, http.MethodGet))

	dir := path.Join(s3tables.TablesPath, rowsTestBucket, "ns")
	good := c.fs.Get(dir, "events").Extended
	c.fs.Put(dir, "events", map[string][]byte{s3tables.ExtendedKeyMetadata: []byte("{")})
	require.Equal(t, s3err.ErrInternalError, c.use(session, http.MethodGet))
	c.fs.Put(dir, "events", good)
	require.Equal(t, s3err.ErrNone, c.use(session, http.MethodGet))

	c.s3a.iam.vendedRecordLive = newVendedRecordCheck(func(context.Context, bool, func(filer_pb.SeaweedFilerClient) error) error {
		return errors.New("no filer")
	})
	require.Equal(t, s3err.ErrInternalError, c.use(session, http.MethodGet))
	c.s3a.iam.vendedRecordLive = nil
	require.Equal(t, s3err.ErrNoSuchKey, c.use(session, http.MethodGet))

	_, err := c.s3a.VendTableCredentials(context.Background(), "writer", rowsTestBucket, "ns/events", false, 0)
	require.ErrorContains(t, err, "no table to vend credentials for")
}

// The marker of a stage can stay after the commit. It is then found where the
// record was, which does not make the record a missing one.
func TestVendedSessionWithALeftStageMarker(t *testing.T) {
	c := newVendingCatalogs(t)
	dir := path.Join(s3tables.TablesPath, rowsTestBucket, "ns")
	session := c.call(c.iceberg, http.MethodPost, icebergTables, createAt("first", paidLocation, ""))
	var stored struct {
		CreatedAt time.Time `json:"createdAt"`
	}
	require.NoError(t, json.Unmarshal(c.fs.Get(dir, "first").Extended[s3tables.ExtendedKeyMetadata], &stored))
	require.False(t, stored.CreatedAt.IsZero())
	require.Equal(t, s3err.ErrNone, c.use(session, http.MethodPut))

	record, err := json.Marshal(s3tables.VendedRecord{Bucket: rowsTestBucket, Namespace: "ns", Name: "first", CreatedAt: stored.CreatedAt,
		Stage: "stage.json", Prefix: strings.TrimPrefix(paidLocation, "s3://"+rowsTestBucket+"/")})
	require.NoError(t, err)
	live := newVendedRecordCheck(c.s3a.withFilerClient)
	require.Equal(t, s3err.ErrNone, live(t.Context(), string(record)))
	c.fs.Put(path.Join(s3tables.TablesPath, rowsTestBucket), "stage.json", nil)
	c.renameIceberg("tables")
	for range 2 {
		require.Equal(t, s3err.ErrNone, live(t.Context(), string(record)))
	}
}
