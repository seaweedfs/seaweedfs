package engine

import (
	"context"
	"io"
	"strings"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// topicDirs is a filer with a topic's directories and no log files
type topicDirs struct {
	filer_pb.SeaweedFilerClient
	dirs map[string][]string
}

type dirStream struct {
	grpc.ClientStream
	names []string
}

func (s *dirStream) Recv() (*filer_pb.ListEntriesResponse, error) {
	if len(s.names) == 0 {
		return nil, io.EOF
	}
	name := s.names[0]
	s.names = s.names[1:]
	return &filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: name, IsDirectory: true}}, nil
}
func (s *dirStream) Trailer() metadata.MD { return nil }

func (f *topicDirs) ListEntries(_ context.Context, req *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	var names []string
	for _, name := range f.dirs[req.Directory] {
		if name > req.StartFromFileName {
			names = append(names, name)
		}
	}
	return &dirStream{names: names}, nil
}
func (f *topicDirs) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest, ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}
func (f *topicDirs) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}
func (f *topicDirs) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (f *topicDirs) GetDataCenter() string                          { return "" }

// bufferedRows holds a topic's rows in the broker, not yet flushed to the filer
type bufferedRows struct {
	*MockBrokerClient
	filer *topicDirs
	rows  []*filer_pb.LogEntry
}

func (b *bufferedRows) GetTopicSchema(context.Context, string, string) (*schema_pb.RecordType, []string, string, error) {
	int64Type := &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: schema_pb.ScalarType_INT64}}
	return &schema_pb.RecordType{Fields: []*schema_pb.Field{{Name: "UserID", Type: int64Type}, {Name: "score", Type: int64Type}}}, nil, "", nil
}
func (b *bufferedRows) GetFilerClient() (filer_pb.FilerClient, error) { return b.filer, nil }
func (b *bufferedRows) GetUnflushedMessages(context.Context, string, string, topic.Partition, int64) ([]*filer_pb.LogEntry, error) {
	return b.rows, nil
}

// COUNT of a column counts its values however the query spells the name, as the parser folds it.
func TestCountOfAColumnIgnoresTheNamesCase(t *testing.T) {
	filer := &topicDirs{dirs: map[string][]string{
		"/topics/kafka/t":                      {"v2025-01-01-00-00-00"},
		"/topics/kafka/t/v2025-01-01-00-00-00": {"0000-2520"},
	}}
	number := func(n int64) *schema_pb.Value {
		return &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: n}}
	}
	broker := &bufferedRows{MockBrokerClient: NewMockBrokerClient(), filer: filer}
	for i, score := range []*schema_pb.Value{{}, number(5)} {
		data, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{"UserID": number(int64(i)), "score": score}})
		if err != nil {
			t.Fatal(err)
		}
		broker.rows = append(broker.rows, &filer_pb.LogEntry{TsNs: 1735689600000000000 + int64(i), Offset: int64(i), Data: data})
	}
	engine := &SQLEngine{catalog: &SchemaCatalog{databases: map[string]*DatabaseInfo{}, currentDatabase: "kafka", brokerClient: broker}}

	const query = "SELECT COUNT(*), COUNT(userid), COUNT(UserID), COUNT(score) FROM t"
	result, err := engine.ExecuteSQL(context.Background(), query)
	if err != nil || result.Error != nil {
		t.Fatalf("%v %v", err, result.Error)
	}
	var got []string
	for _, value := range result.Rows[0] {
		got = append(got, value.ToString())
	}
	if strings.Join(got, " ") != "2 2 2 1" {
		t.Errorf("%s = %v, want 2 2 2 1", query, got)
	}
}

func TestProjectColumnsKeepsOnlyTheNamedOnes(t *testing.T) {
	fields := map[string]*schema_pb.Value{
		"UserID":                 {Kind: &schema_pb.Value_Int64Value{Int64Value: 1}},
		"payload":                {Kind: &schema_pb.Value_BytesValue{BytesValue: make([]byte, 64<<10)}},
		SW_COLUMN_NAME_TIMESTAMP: {Kind: &schema_pb.Value_Int64Value{Int64Value: 2}},
	}
	got := projectColumns(fields, []string{"userid"})
	if len(got) != 1 || got["UserID"].GetInt64Value() != 1 {
		t.Fatalf("projectColumns(userid) = %v, want only UserID", got)
	}
	if all := projectColumns(fields, nil); len(all) != 2 || all[SW_COLUMN_NAME_TIMESTAMP] != nil {
		t.Fatalf("projectColumns(nil) = %v, want UserID and payload", all)
	}
}
