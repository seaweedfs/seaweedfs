//go:build ydb

package ydb

import (
	"context"
	"net"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Table_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

// queryService answers each query with the next of statuses, then with success
// and rows.
type queryService struct {
	Ydb_Query_V1.UnimplementedQueryServiceServer
	statuses chan Ydb.StatusIds_StatusCode
	rows     []*Ydb.Value
}

func (s *queryService) CreateSession(context.Context, *Ydb_Query.CreateSessionRequest) (*Ydb_Query.CreateSessionResponse, error) {
	return &Ydb_Query.CreateSessionResponse{Status: Ydb.StatusIds_SUCCESS, SessionId: "session", NodeId: 1}, nil
}

func (s *queryService) DeleteSession(context.Context, *Ydb_Query.DeleteSessionRequest) (*Ydb_Query.DeleteSessionResponse, error) {
	return &Ydb_Query.DeleteSessionResponse{Status: Ydb.StatusIds_SUCCESS}, nil
}

func (s *queryService) AttachSession(_ *Ydb_Query.AttachSessionRequest, stream Ydb_Query_V1.QueryService_AttachSessionServer) error {
	if err := stream.Send(&Ydb_Query.SessionState{Status: Ydb.StatusIds_SUCCESS}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return nil
}

func (s *queryService) ExecuteQuery(_ *Ydb_Query.ExecuteQueryRequest, stream Ydb_Query_V1.QueryService_ExecuteQueryServer) error {
	select {
	case status := <-s.statuses:
		return stream.Send(&Ydb_Query.ExecuteQueryResponsePart{Status: status})
	default:
	}
	return stream.Send(&Ydb_Query.ExecuteQueryResponsePart{Status: Ydb.StatusIds_SUCCESS, ResultSet: &Ydb.ResultSet{
		Columns: []*Ydb.Column{{Name: "meta", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_STRING}}}},
		Rows:    s.rows,
	}})
}

func newKvTestStore(t *testing.T, value string) (*YdbStore, *queryService) {
	t.Helper()
	service := &queryService{statuses: make(chan Ydb.StatusIds_StatusCode, 1)}
	if value != "" {
		service.rows = []*Ydb.Value{{Items: []*Ydb.Value{{Value: &Ydb.Value_BytesValue{BytesValue: []byte(value)}}}}}
	}
	return openTestStore(t, service), service
}

func openTestStore(t *testing.T, service Ydb_Query_V1.QueryServiceServer, opts ...ydb.Option) *YdbStore {
	t.Helper()
	return openTestStoreWithTables(t, service, Ydb_Table_V1.UnimplementedTableServiceServer{}, opts...)
}

func openTestStoreWithTables(t *testing.T, service Ydb_Query_V1.QueryServiceServer, tables Ydb_Table_V1.TableServiceServer, opts ...ydb.Option) *YdbStore {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	server := grpc.NewServer()
	Ydb_Query_V1.RegisterQueryServiceServer(server, service)
	Ydb_Table_V1.RegisterTableServiceServer(server, tables)
	go server.Serve(listener)
	t.Cleanup(server.Stop)

	ctx := context.Background()
	db, err := ydb.Open(ctx, "grpc://"+listener.Addr().String()+"/local", append(opts, ydb.WithBalancer(balancers.SingleConn()))...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(ctx) })
	return &YdbStore{DB: db, tablePathPrefix: "/local/seaweedfs", maxListChunk: 10}
}

func TestKvCallsRetryAnAbortedQuery(t *testing.T) {
	store, service := newKvTestStore(t, "value")
	ctx, key := context.Background(), []byte("filer.store.id")

	service.statuses <- Ydb.StatusIds_ABORTED
	require.NoError(t, store.KvPut(ctx, key, []byte("value")))

	service.statuses <- Ydb.StatusIds_ABORTED
	value, err := store.KvGet(ctx, key)
	require.NoError(t, err)
	require.Equal(t, "value", string(value))

	service.statuses <- Ydb.StatusIds_ABORTED
	require.NoError(t, store.KvDelete(ctx, key))

	store, service = newKvTestStore(t, "")
	service.statuses <- Ydb.StatusIds_ABORTED
	values, err := store.KvBatchGet(ctx, [][]byte{key})
	require.NoError(t, err)
	require.Empty(t, values)
}

func TestKvGetTellsAFailedReadFromAMissingKey(t *testing.T) {
	store, service := newKvTestStore(t, "")
	ctx, key := context.Background(), []byte("filer.store.id")

	_, err := store.KvGet(ctx, key)
	require.ErrorIs(t, err, filer.ErrKvNotFound)

	service.statuses <- Ydb.StatusIds_UNAUTHORIZED
	_, err = store.KvGet(ctx, key)
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "error = %v", err)
}
