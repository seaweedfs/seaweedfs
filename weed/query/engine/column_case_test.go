package engine

import (
	"context"
	"io"
	"maps"
	"slices"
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

// capitalsFiler has the directories of topic kafka.t and no log files
type capitalsFiler struct{ filer_pb.SeaweedFilerClient }

type capitalsListing struct {
	grpc.ClientStream
	names []string
}

func (s *capitalsListing) Recv() (*filer_pb.ListEntriesResponse, error) {
	if len(s.names) == 0 {
		return nil, io.EOF
	}
	name := s.names[0]
	s.names = s.names[1:]
	return &filer_pb.ListEntriesResponse{Entry: &filer_pb.Entry{Name: name, IsDirectory: true}}, nil
}
func (s *capitalsListing) Trailer() metadata.MD { return nil }

func (f *capitalsFiler) ListEntries(_ context.Context, req *filer_pb.ListEntriesRequest, _ ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	name := map[string]string{"/topics/kafka/t": "v2025-01-01-00-00-00", "/topics/kafka/t/v2025-01-01-00-00-00": "0000-2520"}[req.Directory]
	if name == "" || name <= req.StartFromFileName {
		return &capitalsListing{}, nil
	}
	return &capitalsListing{names: []string{name}}, nil
}
func (f *capitalsFiler) LookupDirectoryEntry(context.Context, *filer_pb.LookupDirectoryEntryRequest, ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	return nil, status.Error(codes.NotFound, filer_pb.ErrNotFound.Error())
}
func (f *capitalsFiler) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}
func (f *capitalsFiler) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (f *capitalsFiler) GetDataCenter() string                          { return "" }

// capitalsBroker holds the topic's rows, not yet flushed to the filer, and its fields, userId and Name
// unless given
type capitalsBroker struct {
	*MockBrokerClient
	rows   []*filer_pb.LogEntry
	fields []*schema_pb.Field
}

func scalarField(name string, scalar schema_pb.ScalarType) *schema_pb.Field {
	return &schema_pb.Field{Name: name, Type: &schema_pb.Type{Kind: &schema_pb.Type_ScalarType{ScalarType: scalar}}}
}

func (b *capitalsBroker) GetTopicSchema(context.Context, string, string) (*schema_pb.RecordType, []string, string, error) {
	if b.fields != nil {
		return &schema_pb.RecordType{Fields: b.fields}, nil, "", nil
	}
	return &schema_pb.RecordType{Fields: []*schema_pb.Field{scalarField("userId", schema_pb.ScalarType_INT64), scalarField("Name", schema_pb.ScalarType_STRING)}}, nil, "", nil
}
func (b *capitalsBroker) GetFilerClient() (filer_pb.FilerClient, error) { return &capitalsFiler{}, nil }
func (b *capitalsBroker) GetUnflushedMessages(context.Context, string, string, topic.Partition, int64) ([]*filer_pb.LogEntry, error) {
	return b.rows, nil
}

// A field with capitals is found however the query spells it, in every clause. In WHERE a field wins
// over an alias, unless the name is spelled as a column's alias is, quoted or not; the first column of two
// under one alias is meant.
func TestColumnsWithCapitals(t *testing.T) {
	broker := &capitalsBroker{MockBrokerClient: NewMockBrokerClient()}
	for i, name := range []string{"ada", "bob"} {
		data, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
			"userId": {Kind: &schema_pb.Value_Int64Value{Int64Value: int64(7 + i)}},
			"Name":   {Kind: &schema_pb.Value_StringValue{StringValue: name}},
		}})
		if err != nil {
			t.Fatal(err)
		}
		broker.rows = append(broker.rows, &filer_pb.LogEntry{TsNs: 1735689600000000000 + int64(i), Offset: int64(i), Data: data})
	}
	engine := &SQLEngine{catalog: &SchemaCatalog{databases: map[string]*DatabaseInfo{}, currentDatabase: "kafka", brokerClient: broker}}

	for query, want := range map[string]string{
		`SELECT userId, name FROM t`:                                               "userId,Name: 7,ada 8,bob",
		`SELECT "userId" FROM t`:                                                   "userId: 7 8",
		`SELECT USERID AS id FROM t`:                                               "id: 7 8",
		`SELECT name FROM t WHERE userId = 7`:                                      "Name: ada",
		`SELECT name FROM t WHERE "userId" >= 8`:                                   "Name: bob",
		`SELECT name FROM t WHERE userid IS NULL`:                                  "Name:",
		`SELECT name FROM t WHERE userId IS NOT NULL AND NAME = 'bob'`:             "Name: bob",
		`SELECT userId FROM t WHERE name LIKE 'a%'`:                                "userId: 7",
		`SELECT name FROM t WHERE userID IN (8, 9)`:                                "Name: bob",
		`SELECT name FROM t WHERE userId BETWEEN 6 AND 7`:                          "Name: ada",
		`SELECT userId AS u FROM t WHERE u = 8`:                                    "u: 8",
		`SELECT userId AS "Name" FROM t WHERE name = 'ada'`:                        "Name: 7",
		`SELECT userId AS "Name" FROM t WHERE "Name" = 8`:                          "Name: 8",
		`SELECT userId AS name FROM t WHERE name = 8`:                              "name: 8",
		`SELECT name AS "Id" FROM t WHERE "Id" = 'bob'`:                            "Id: bob",
		`SELECT userId AS "UserAlias" FROM t WHERE "UserAlias" = 7`:                "UserAlias: 7",
		`SELECT userId AS x, name AS x FROM t WHERE x = 7`:                         "x,x: 7,ada",
		`SELECT userId + 1 AS userId FROM t WHERE userId = 7`:                      "userid: 8",
		`SELECT userId + 1 AS x, name AS x FROM t WHERE x = 'bob'`:                 "x,x: 9,bob",
		`SELECT COUNT(userId), MIN(userid), MAX("userId") FROM t WHERE userid > 0`: "COUNT(userId),MIN(userId),MAX(userId): 2,7,8",
		`SELECT userId + 1 FROM t`:                                                 "userId+1: 8 9",
		`SELECT UPPER(name) FROM t WHERE userid = 7`:                               "UPPER(Name): ADA",
		`SELECT COUNT(*) FROM t WHERE "_TS_NS" != 1735689600000000000`:             "COUNT(*): 1",
		`SELECT COUNT(*) FROM t WHERE "_TS_NS" > 1735689600000000000`:              "COUNT(*): 1",
	} {
		result, err := engine.ExecuteSQL(context.Background(), query)
		if err != nil || result.Error != nil {
			t.Errorf("%s: %v %v", query, err, result.Error)
			continue
		}
		var rows []string
		for _, row := range result.Rows {
			var values []string
			for _, value := range row {
				values = append(values, value.ToString())
			}
			rows = append(rows, strings.Join(values, ","))
		}
		slices.Sort(rows)
		if got := strings.TrimSpace(strings.Join(result.Columns, ",") + ": " + strings.Join(rows, " ")); got != want {
			t.Errorf("%s = %q, want %q", query, got, want)
		}
	}

	// * lists the fields in no fixed order
	result, err := engine.ExecuteSQL(context.Background(), `SELECT * FROM t WHERE userId = 7`)
	if err != nil || result.Error != nil || len(result.Rows) != 1 {
		t.Fatalf("SELECT *: %v %v", err, result)
	}
	got := map[string]string{}
	for i, column := range result.Columns {
		got[column] = result.Rows[0][i].ToString()
	}
	if want := map[string]string{"userId": "7", "Name": "ada"}; !maps.Equal(got, want) {
		t.Errorf("SELECT * = %v, want %v", got, want)
	}

	result, err = engine.ExecuteSQL(context.Background(), `EXPLAIN SELECT MIN(userid) FROM t WHERE name = 'ada'`)
	if err != nil || result.Error != nil || result.ExecutionPlan == nil {
		t.Fatalf("EXPLAIN: %v %v", err, result)
	}
	if got := result.ExecutionPlan.Aggregations; !slices.Equal(got, []string{"MIN(userId)"}) {
		t.Errorf("EXPLAIN aggregations = %v, want [MIN(userId)]", got)
	}
}

// A name that fits two fields only by ignoring case is refused rather than answered from either, and a
// field a row lacks is NULL even when the row has one that differs from it in case.
func TestColumnNamesThatDifferOnlyInCase(t *testing.T) {
	fields := []*schema_pb.Field{{Name: "userId"}, {Name: "UserID"}, {Name: "id"}, {Name: "ID"}}
	for name, want := range map[string]string{"userId": "userId", `"UserID"`: "UserID", "id": "id", `"ID"`: "ID", "other": "other", "userid": "", `"Id"`: ""} {
		got, err := fieldName(fields, name)
		if want == "" {
			if err == nil {
				t.Errorf("%s resolved to %s although two fields fit", name, got)
			}
		} else if err != nil || got != want {
			t.Errorf("%s = %q (%v), want %q", name, got, err, want)
		}
	}

	data, err := proto.Marshal(&schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"userId": {Kind: &schema_pb.Value_Int64Value{Int64Value: 7}},
	}})
	if err != nil {
		t.Fatal(err)
	}
	broker := &capitalsBroker{MockBrokerClient: NewMockBrokerClient(),
		rows:   []*filer_pb.LogEntry{{TsNs: 1735689600000000000, Data: data}},
		fields: []*schema_pb.Field{scalarField("userId", schema_pb.ScalarType_INT64), scalarField("UserID", schema_pb.ScalarType_INT64)}}
	engine := &SQLEngine{catalog: &SchemaCatalog{databases: map[string]*DatabaseInfo{}, currentDatabase: "kafka", brokerClient: broker}}
	result, err := engine.ExecuteSQL(context.Background(), `SELECT "UserID", "userId" FROM t WHERE "UserID" IS NULL`)
	if err != nil || result.Error != nil || len(result.Rows) != 1 {
		t.Fatalf("%v %v", err, result)
	}
	if got := result.Rows[0][0].ToString() + "," + result.Rows[0][1].ToString(); !result.Rows[0][0].IsNull() || got != ",7" {
		t.Errorf("UserID, userId = %q, want NULL,7", got)
	}

	seven := &schema_pb.Value{Kind: &schema_pb.Value_Int64Value{Int64Value: 7}}
	sources := &TopicDataSources{ParquetFiles: map[string][]*ParquetFileStats{"p": {{
		ColumnStats: map[string]*ParquetColumnStats{"userId": {MinValue: seven, MaxValue: seven}},
	}}}}
	comp := NewAggregationComputer(engine)
	for _, column := range []string{"UserID", "userId"} {
		spec := AggregationSpec{Column: column}
		minimum, err := comp.computeGlobalMin(spec, sources, nil)
		if err != nil {
			t.Fatal(err)
		}
		maximum, err := comp.computeGlobalMax(spec, sources, nil)
		if err != nil {
			t.Fatal(err)
		}
		if want := map[string]any{"UserID": nil, "userId": int64(7)}[column]; minimum != want || maximum != want {
			t.Errorf("MIN, MAX of %s from parquet statistics = %v, %v, want %v", column, minimum, maximum, want)
		}
	}
}
