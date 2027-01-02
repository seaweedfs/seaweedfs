//go:build ydb

package ydb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Table_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Table"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/seaweedfs/seaweedfs/weed/filer"
)

// bucketTables answers each lookup of a table with the next of answers, where
// codes.Unavailable is a lost connection.
type bucketTables struct {
	Ydb_Table_V1.UnimplementedTableServiceServer
	answers []any
}

func tableAnswer(code Ydb.StatusIds_StatusCode, message proto.Message) *Ydb_Operations.Operation {
	result, _ := anypb.New(message)
	return &Ydb_Operations.Operation{Ready: true, Status: code, Result: result}
}

func (s *bucketTables) CreateSession(context.Context, *Ydb_Table.CreateSessionRequest) (*Ydb_Table.CreateSessionResponse, error) {
	return &Ydb_Table.CreateSessionResponse{Operation: tableAnswer(Ydb.StatusIds_SUCCESS, &Ydb_Table.CreateSessionResult{SessionId: "session"})}, nil
}

func (s *bucketTables) DescribeTable(context.Context, *Ydb_Table.DescribeTableRequest) (*Ydb_Table.DescribeTableResponse, error) {
	answer := s.answers[0]
	s.answers = s.answers[1:]
	if code, ok := answer.(codes.Code); ok {
		return nil, status.Error(code, "connection lost")
	}
	return &Ydb_Table.DescribeTableResponse{Operation: tableAnswer(answer.(Ydb.StatusIds_StatusCode), &Ydb_Table.DescribeTableResult{})}, nil
}

// queryTexts notes the text of each query.
type queryTexts struct {
	queryService
	texts []string
}

func (s *queryTexts) ExecuteQuery(req *Ydb_Query.ExecuteQueryRequest, stream Ydb_Query_V1.QueryService_ExecuteQueryServer) error {
	s.texts = append(s.texts, req.GetQueryContent().GetText())
	return s.queryService.ExecuteQuery(req, stream)
}

func TestWriteGoesToTheTableOfItsBucket(t *testing.T) {
	const bucketTable, defaultTable = `"/local/seaweedfs/photos"`, `"/local/seaweedfs"`
	for name, tc := range map[string]struct {
		answers []any
		table   string // none if the write is refused
	}{
		"table":           {[]any{Ydb.StatusIds_SUCCESS}, bucketTable},
		"no table":        {[]any{Ydb.StatusIds_SCHEME_ERROR}, defaultTable},
		"lost connection": {[]any{codes.Unavailable, Ydb.StatusIds_SUCCESS}, bucketTable},
		"failed lookup":   {[]any{Ydb.StatusIds_INTERNAL_ERROR}, ""},
	} {
		t.Run(name, func(t *testing.T) {
			queries := &queryTexts{}
			store := openTestStoreWithTables(t, queries, &bucketTables{answers: tc.answers})
			store.SupportBucketTable, store.dirBuckets, store.dbs = true, "/buckets", map[string]bool{}

			err := store.InsertEntry(context.Background(), &filer.Entry{FullPath: "/buckets/photos/a.jpg"})
			if tc.table == "" {
				require.Error(t, err)
				require.Empty(t, queries.texts)
				return
			}
			require.NoError(t, err)
			require.Len(t, queries.texts, 1)
			require.Contains(t, queries.texts[0], tc.table)
		})
	}
}
