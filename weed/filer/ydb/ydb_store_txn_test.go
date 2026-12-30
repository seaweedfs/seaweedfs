//go:build ydb

package ydb

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-sdk/v3"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/store_test"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestTransactionsOnYdb(t *testing.T) {
	dsn := os.Getenv("YDB_DSN")
	if dsn == "" {
		t.Skip("set YDB_DSN to a YDB database to run, e.g. grpc://localhost:2136/?database=local")
	}
	store := &YdbStore{}
	require.NoError(t, store.initialize("/buckets", dsn, "seaweedfs_txn_test", true, 10, 50, true, 200, true, 5, 1000, 2000))
	defer store.Shutdown()
	clean := func() {
		ctx := context.Background()
		require.NoError(t, store.DeleteFolderChildren(ctx, "/buckets/x/dir"))
		for _, p := range []util.FullPath{"/buckets/x/read", "/buckets/x/unread", "/buckets/y/other"} {
			require.NoError(t, store.DeleteEntry(ctx, p))
		}
	}
	clean()
	defer clean()
	store_test.TestFilerStoreTransactions(t, store)
}

// transactionService notes the sessions it hands out and what each query and
// transaction belongs to.
type transactionService struct {
	queryService
	sessions, begun atomic.Int32
	queries, ends   chan string
	commitStatus    Ydb.StatusIds_StatusCode
}

func (s *transactionService) CreateSession(context.Context, *Ydb_Query.CreateSessionRequest) (*Ydb_Query.CreateSessionResponse, error) {
	return &Ydb_Query.CreateSessionResponse{Status: Ydb.StatusIds_SUCCESS, SessionId: fmt.Sprintf("session%d", s.sessions.Add(1)), NodeId: 1}, nil
}

func (s *transactionService) BeginTransaction(context.Context, *Ydb_Query.BeginTransactionRequest) (*Ydb_Query.BeginTransactionResponse, error) {
	return &Ydb_Query.BeginTransactionResponse{Status: Ydb.StatusIds_SUCCESS, TxMeta: &Ydb_Query.TransactionMeta{Id: fmt.Sprintf("tx%d", s.begun.Add(1))}}, nil
}

func (s *transactionService) CommitTransaction(_ context.Context, req *Ydb_Query.CommitTransactionRequest) (*Ydb_Query.CommitTransactionResponse, error) {
	s.ends <- "commit " + req.TxId
	return &Ydb_Query.CommitTransactionResponse{Status: s.commitStatus}, nil
}

func (s *transactionService) RollbackTransaction(_ context.Context, req *Ydb_Query.RollbackTransactionRequest) (*Ydb_Query.RollbackTransactionResponse, error) {
	s.ends <- "rollback " + req.TxId
	return &Ydb_Query.RollbackTransactionResponse{Status: Ydb.StatusIds_SUCCESS}, nil
}

func (s *transactionService) ExecuteQuery(req *Ydb_Query.ExecuteQueryRequest, stream Ydb_Query_V1.QueryService_ExecuteQueryServer) error {
	s.queries <- req.GetTxControl().GetTxId()
	return s.queryService.ExecuteQuery(req, stream)
}

func newTransactionTestStore(t *testing.T, opts ...ydb.Option) (*YdbStore, *transactionService) {
	service := &transactionService{
		queryService: queryService{statuses: make(chan Ydb.StatusIds_StatusCode, 1)},
		queries:      make(chan string, 100), ends: make(chan string, 100), commitStatus: Ydb.StatusIds_SUCCESS,
	}
	return openTestStore(t, service, opts...), service
}

func TestTransactionCoversEntriesAndKv(t *testing.T) {
	store, service := newTransactionTestStore(t)
	file := &filer.Entry{FullPath: "/dir/file"}
	calls := map[string]func(ctx context.Context) error{
		"InsertEntry":          func(ctx context.Context) error { return store.InsertEntry(ctx, file) },
		"UpdateEntry":          func(ctx context.Context) error { return store.UpdateEntry(ctx, file) },
		"DeleteEntry":          func(ctx context.Context) error { return store.DeleteEntry(ctx, "/dir/file") },
		"DeleteFolderChildren": func(ctx context.Context) error { return store.DeleteFolderChildren(ctx, "/dir") },
		"FindEntry": func(ctx context.Context) error {
			_, err := store.FindEntry(ctx, "/dir/file")
			require.ErrorIs(t, err, filer_pb.ErrNotFound)
			return nil
		},
		"ListDirectoryEntries": func(ctx context.Context) error {
			_, err := store.ListDirectoryEntries(ctx, "/dir", "", false, 5, func(*filer.Entry) (bool, error) { return true, nil })
			return err
		},
		"KvPut":    func(ctx context.Context) error { return store.KvPut(ctx, []byte("key"), []byte("value")) },
		"KvDelete": func(ctx context.Context) error { return store.KvDelete(ctx, []byte("key")) },
		"KvGet": func(ctx context.Context) error {
			_, err := store.KvGet(ctx, []byte("key"))
			require.ErrorIs(t, err, filer.ErrKvNotFound)
			return nil
		},
		"KvBatchGet": func(ctx context.Context) error {
			_, err := store.KvBatchGet(ctx, [][]byte{[]byte("key")})
			return err
		},
	}
	ctx, err := store.BeginTransaction(context.Background())
	require.NoError(t, err)
	defer store.RollbackTransaction(ctx) // closing the store waits for it
	for name, call := range calls {
		require.NoError(t, call(ctx), name)
		require.Equal(t, "tx1", <-service.queries, name)
		require.NoError(t, call(context.Background()), name)
		require.Empty(t, <-service.queries, "%s without the transaction", name)
	}
	require.NoError(t, store.CommitTransaction(ctx))
	require.Equal(t, "commit tx1", <-service.ends)
}

func TestTransactionGivesItsSessionBack(t *testing.T) {
	// a session kept by each transaction leaves the third without one
	store, service := newTransactionTestStore(t, ydb.WithSessionPoolSizeLimit(2))
	bounded, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for i := 1; i <= 20; i++ {
		ctx, err := store.BeginTransaction(bounded)
		require.NoError(t, err)
		if i%2 == 0 {
			require.NoError(t, store.CommitTransaction(ctx))
			require.Equal(t, fmt.Sprintf("commit tx%d", i), <-service.ends)
		} else {
			require.NoError(t, store.RollbackTransaction(ctx))
			require.Equal(t, fmt.Sprintf("rollback tx%d", i), <-service.ends)
		}
	}
	require.LessOrEqual(t, service.sessions.Load(), int32(2), "sessions for 20 transactions")
}

func TestRefusedCommitIsAConflict(t *testing.T) {
	store, service := newTransactionTestStore(t)
	service.commitStatus = Ydb.StatusIds_ABORTED
	ctx, err := store.BeginTransaction(context.Background())
	require.NoError(t, err)
	require.ErrorIs(t, store.CommitTransaction(ctx), filer.ErrTransactionConflict)
	require.NoError(t, store.RollbackTransaction(ctx), "as the filer does after a failed commit")
	require.Equal(t, "commit tx1", <-service.ends)
	require.Empty(t, service.ends, "the transaction had ended")
	require.Error(t, store.KvPut(ctx, []byte("key"), []byte("value")))
	require.Empty(t, service.queries, "a write after the end is not stored on its own")
}

// YDB forgets a transaction with the query it refuses. A caller that goes on
// after that query still has to learn that it can run again.
func TestRefusedQueryIsAConflictToTheEnd(t *testing.T) {
	store, service := newTransactionTestStore(t)
	ctx, err := store.BeginTransaction(context.Background())
	require.NoError(t, err)
	defer store.RollbackTransaction(ctx) // closing the store waits for it
	service.statuses <- Ydb.StatusIds_ABORTED
	require.ErrorIs(t, store.KvPut(ctx, []byte("key"), []byte("value")), filer.ErrTransactionConflict)
	require.Equal(t, "tx1", <-service.queries)

	_, err = store.FindEntry(ctx, "/dir/file")
	require.ErrorIs(t, err, filer.ErrTransactionConflict)
	require.ErrorIs(t, store.CommitTransaction(ctx), filer.ErrTransactionConflict)
	require.NoError(t, store.RollbackTransaction(ctx))
	require.Empty(t, service.queries)
	require.Empty(t, service.ends)
}
