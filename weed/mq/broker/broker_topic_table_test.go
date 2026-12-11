package broker

import (
	"context"
	"encoding/json"
	"maps"
	"net"
	"path"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	icebergcatalog "github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	testTableBucket    = "history"
	testTableNamespace = "mq"
)

var testRecordType = schema.RecordTypeBegin().WithField("id", schema.TypeInt64).WithField("body", schema.TypeString).RecordTypeEnd()

// testTables is the catalog withTableBucket gives a broker.
type testTables struct {
	*icebergcatalog.Server
	admin  *s3tables.Manager
	client *s3tables.ManagerClient
	filer  *s3tablestest.MemFiler
}

// withTableBucket gives b a catalog over an in-memory filer holding table
// bucket history with namespace mq.
func withTableBucket(t *testing.T, b *MessageQueueBroker) *testTables {
	t.Helper()
	filer := s3tablestest.Start(t)
	tables := &testTables{admin: s3tables.NewManager(), client: s3tables.NewManagerClient(filer.Client), filer: filer}
	tables.admin.SetTrusted(true)
	if err := tables.admin.Execute(t.Context(), tables.client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: testTableBucket, Format: s3tables.FormatIceberg}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := tables.admin.Execute(t.Context(), tables.client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}}, nil, ""); err != nil {
		t.Fatal(err)
	}
	tables.Server = icebergcatalog.NewServer(tables.client, nil)
	b.topicTables = tables.Server
	b.tableFilers = tables.client
	return tables
}

// appendSnapshot commits an empty append to table name, as the topic's writer would.
func (tables *testTables) appendSnapshot(t *testing.T, name string) {
	t.Helper()
	tables.commit(t, name, func(builder *table.MetadataBuilder, metadata table.Metadata) error {
		schemaID := metadata.CurrentSchema().ID
		snapshot := &table.Snapshot{
			SnapshotID:     1,
			SequenceNumber: metadata.LastSequenceNumber() + 1,
			TimestampMs:    time.Now().UnixMilli(),
			ManifestList:   metadata.Location() + "/metadata/snap-1.avro",
			Summary:        &table.Summary{Operation: table.OpAppend},
			SchemaID:       &schemaID,
		}
		if err := builder.AddSnapshot(snapshot); err != nil {
			return err
		}
		return builder.SetSnapshotRef(table.MainBranch, snapshot.SnapshotID, table.BranchRef)
	})
	if _, reloaded := loadTestTable(t, tables, name); len(reloaded.Snapshots()) != 1 {
		t.Fatalf("table %s has %d snapshots after the append", name, len(reloaded.Snapshots()))
	}
}

// commit applies edit to table name's metadata and stores the result.
func (tables *testTables) commit(t *testing.T, name string, edit func(*table.MetadataBuilder, table.Metadata) error) {
	t.Helper()
	location, metadata := loadTestTable(t, tables, name)
	builder, err := table.MetadataBuilderFromBase(metadata, location)
	if err != nil {
		t.Fatal(err)
	}
	if err := edit(builder, metadata); err != nil {
		t.Fatal(err)
	}
	updated, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(updated)
	if err != nil {
		t.Fatal(err)
	}
	record := tables.record(t, name)
	if err := tables.admin.Execute(t.Context(), tables.client, "UpdateTable", &s3tables.UpdateTableRequest{
		TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}, Name: name,
		VersionToken: record.VersionToken, Metadata: &s3tables.TableMetadata{FullMetadata: full},
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
}

func (tables *testTables) record(t *testing.T, name string) s3tables.GetTableResponse {
	t.Helper()
	var record s3tables.GetTableResponse
	if err := tables.admin.Execute(t.Context(), tables.client, "GetTable", &s3tables.GetTableRequest{TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}, Name: name}, &record, ""); err != nil {
		t.Fatal(err)
	}
	return record
}

// trackByLocation leaves table name's record holding its metadata location
// alone, as a table whose metadata outgrew a request is tracked.
func (tables *testTables) trackByLocation(t *testing.T, name string) {
	t.Helper()
	record := tables.record(t, name)
	if err := tables.admin.Execute(t.Context(), tables.client, "UpdateTable", &s3tables.UpdateTableRequest{
		TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}, Name: name,
		VersionToken: record.VersionToken, MetadataLocation: record.MetadataLocation, ClearFullMetadata: true,
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if full := tables.record(t, name).Metadata.FullMetadata; len(full) != 0 {
		t.Fatalf("table %s's record still holds its metadata", name)
	}
}

// replace drops table name and creates an unrelated table holding data there.
func (tables *testTables) replace(t *testing.T, name string) {
	t.Helper()
	if err := tables.admin.Execute(t.Context(), tables.client, "DeleteTable", &s3tables.DeleteTableRequest{
		TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}, Name: name, VersionToken: tables.record(t, name).VersionToken,
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
	createForeignTable(t, tables, name, testRecordType, nil)
	tables.appendSnapshot(t, name)
}

// leftMark is the mark a topic leaving table name put on its record, or nil.
func (tables *testTables) leftMark(name string) []byte {
	return tables.filer.Get(path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace), name).GetExtended()[s3tables.ExtendedKeyTopicDetached]
}

func testTableBucketARN(t *testing.T) string {
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, testTableBucket)
	if err != nil {
		t.Fatal(err)
	}
	return arn
}

func testTopicTable(t *testing.T, name string) *mq_pb.TopicTable {
	return &mq_pb.TopicTable{TableBucketArn: testTableBucketARN(t), Namespace: testTableNamespace, Name: name}
}

func loadTestTable(t *testing.T, catalog *testTables, name string) (string, table.Metadata) {
	t.Helper()
	location, metadata, err := catalog.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, name, "")
	if err != nil {
		t.Fatal(err)
	}
	return location, metadata
}

func configureTopic(t *testing.T, b *MessageQueueBroker, request *mq_pb.ConfigureTopicRequest) (*mq_pb.ConfigureTopicResponse, error) {
	t.Helper()
	request.Topic = fenceTestTopic.ToPbTopic()
	if request.PartitionCount == 0 {
		request.PartitionCount = 1
	}
	return b.ConfigureTopic(context.Background(), request)
}

// createForeignTable creates a table in the test namespace that ConfigureTopic did not.
func createForeignTable(t *testing.T, catalog *testTables, name string, recordType *schema_pb.RecordType, props iceberg.Properties) {
	t.Helper()
	s, err := topictable.Schema(recordType)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := catalog.CreateTable(t.Context(), testTableBucket, []string{testTableNamespace}, icebergcatalog.CreateTableRequest{Name: name, Schema: s, Properties: props}, ""); err != nil {
		t.Fatal(err)
	}
}

// The table survives configures that do not name it, a partition count change
// included, and comes back from GetTopicConfiguration.
func TestTopicTableIsKeptInTopicConf(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888", "127.0.0.1:19999")
	withTableBucket(t, b)
	f.put(topicConfPath, topicConfEntry(pairAt("127.0.0.1:18888", "127.0.0.1:19999", 1)))
	events := testTopicTable(t, "events")

	resp, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{Table: events})
	if err != nil {
		t.Fatal(err)
	}
	if !topictable.SameTable(resp.Table, events) || !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("answered %v, stored %v", resp.Table, f.topicConf(t).Table)
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{Retention: &mq_pb.TopicRetention{RetentionSeconds: 60, Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{PartitionCount: 2}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t); !topictable.SameTable(stored.Table, events) || len(stored.BrokerPartitionAssignments) != 2 {
		t.Fatalf("stored table %v with %d partitions", stored.Table, len(stored.BrokerPartitionAssignments))
	}
	got, err := b.GetTopicConfiguration(context.Background(), &mq_pb.GetTopicConfigurationRequest{Topic: fenceTestTopic.ToPbTopic()})
	if err != nil {
		t.Fatal(err)
	}
	if !topictable.SameTable(got.Table, events) {
		t.Fatalf("GetTopicConfiguration table %v", got.Table)
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{PartitionCount: 2, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t).Table; stored != nil {
		t.Fatalf("detached topic still names %v", stored)
	}
}

// Configuring a new topic with a table creates the table with the topic's
// layout and ownership property; configuring it again changes nothing.
func TestConfigureTopicCreatesItsTable(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	catalog := withTableBucket(t, b)
	request := &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}

	if _, err := configureTopic(t, b, request); err != nil {
		t.Fatal(err)
	}
	location, metadata := loadTestTable(t, catalog, "events")
	if !strings.HasPrefix(location, "s3://"+testTableBucket+"/"+testTableNamespace+"/events-") {
		t.Fatalf("table at %s", location)
	}
	if owner := metadata.Properties()[topictable.TopicProperty]; owner != topictable.TopicPropertyValue(fenceTestTopic) {
		t.Fatalf("%s is %q", topictable.TopicProperty, owner)
	}
	want, err := topictable.Schema(testRecordType)
	if err != nil {
		t.Fatal(err)
	}
	if err := topictable.CheckSchema(metadata.CurrentSchema(), want); err != nil {
		t.Fatal(err)
	}
	if spec := metadata.PartitionSpec(); spec.NumFields() != 2 || spec.Field(1).Transform != (iceberg.DayTransform{}) {
		t.Fatalf("partition spec %v", spec)
	}
	if metadata.SortOrder().Len() != 2 {
		t.Fatalf("sort order %v", metadata.SortOrder())
	}
	if len(metadata.Snapshots()) != 0 {
		t.Fatalf("new table has %d snapshots", len(metadata.Snapshots()))
	}

	saves := len(f.transactions())
	if _, err := configureTopic(t, b, proto.Clone(request).(*mq_pb.ConfigureTopicRequest)); err != nil {
		t.Fatal(err)
	}
	if again, _ := loadTestTable(t, catalog, "events"); again != location {
		t.Fatalf("re-configure moved the table from %s to %s", location, again)
	}
	if n := len(f.transactions()); n != saves {
		t.Fatalf("re-configure saved topic.conf %d times", n-saves)
	}
}

// A table the topic created earlier, with its property, is taken back.
func TestConfigureTopicAdoptsItsOwnTable(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	catalog := withTableBucket(t, b)
	createForeignTable(t, catalog, "events", testRecordType, iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(fenceTestTopic)})
	location, _ := loadTestTable(t, catalog, "events")

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	if again, _ := loadTestTable(t, catalog, "events"); again != location {
		t.Fatalf("adopting replaced the table: %s, was %s", again, location)
	}
	if !topictable.SameTable(f.topicConf(t).Table, testTopicTable(t, "events")) {
		t.Fatalf("stored %v", f.topicConf(t).Table)
	}
}

// A table of the topic's tracked by its metadata location alone is taken back
// too.
func TestConfigureTopicAdoptsItsOwnTableTrackedByLocation(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	catalog := withTableBucket(t, b)
	createForeignTable(t, catalog, "events", testRecordType, iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(fenceTestTopic)})
	catalog.trackByLocation(t, "events")
	_, metadata := loadTestTable(t, catalog, "events")

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t).Table; !topictable.SameTable(stored, testTopicTable(t, "events")) || stored.TableUuid != metadata.TableUUID().String() {
		t.Fatalf("stored %v, want table %s", stored, metadata.TableUUID())
	}
}

// A table that does not name the topic, or cannot hold its rows, is refused
// and the topic is left as it was.
func TestConfigureTopicRefusesAForeignTable(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	catalog := withTableBucket(t, b)
	createForeignTable(t, catalog, "plain", testRecordType, nil)
	createForeignTable(t, catalog, "other", testRecordType, iceberg.Properties{topictable.TopicProperty: "test/other"})
	createForeignTable(t, catalog, "narrow", schema.RecordTypeBegin().WithField("id", schema.TypeInt32).RecordTypeEnd(), iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(fenceTestTopic)})

	for _, name := range []string{"plain", "other", "narrow"} {
		_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, name)})
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: got %v, want FailedPrecondition", name, err)
		}
		if f.entry(topicConfPath) != nil {
			t.Fatalf("%s: topic created over a refused table", name)
		}
	}
}

// A schema change the topic's table cannot follow is refused.
func TestConfigureTopicRefusesASchemaItsTableCannotHold(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	withTableBucket(t, b)
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	changed := schema.RecordTypeBegin().WithField("id", schema.TypeString).WithField("body", schema.TypeString).RecordTypeEnd()
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: changed}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v, want FailedPrecondition", err)
	}
	if !proto.Equal(f.topicConf(t).MessageRecordType, testRecordType) {
		t.Fatalf("stored record type %v", f.topicConf(t).MessageRecordType)
	}
}

// A table in a namespace that does not exist is not created, and says why.
func TestConfigureTopicNeedsTheTableNamespace(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	withTableBucket(t, b)
	missing := &mq_pb.TopicTable{TableBucketArn: testTableBucketARN(t), Namespace: "nope", Name: "events"}
	_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: missing})
	if status.Code(err) != codes.FailedPrecondition || !strings.Contains(err.Error(), "nope") {
		t.Fatalf("got %v", err)
	}
	if f.entry(topicConfPath) != nil {
		t.Fatal("topic created without its table")
	}
}

// A topic leaves a table that holds data neither for no table nor for another
// one, and keeps it.
func TestTopicCannotLeaveATableHoldingData(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	tables.appendSnapshot(t, "events")

	for name, request := range map[string]*mq_pb.ConfigureTopicRequest{
		"detach":                 {Table: &mq_pb.TopicTable{}},
		"replace":                {Table: testTopicTable(t, "other")},
		"replace on repartition": {PartitionCount: 2, Table: testTopicTable(t, "other")},
		"detach on repartition":  {PartitionCount: 2, Table: &mq_pb.TopicTable{}},
	} {
		request.MessageRecordType = testRecordType
		if _, err := configureTopic(t, b, request); status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("%s: got %v, want FailedPrecondition", name, err)
		}
		if stored := f.topicConf(t); !topictable.SameTable(stored.Table, events) || len(stored.BrokerPartitionAssignments) != 1 {
			t.Fatalf("%s: stored table %v with %d partitions", name, stored.Table, len(stored.BrokerPartitionAssignments))
		}
	}
	if _, _, err := tables.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, "other", ""); !isNoSuchTable(err) {
		t.Fatalf("a refused replacement created its table: %v", err)
	}
	// naming the same table again is no change
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
}

// While its table is empty a topic may move to another table or drop it.
func TestTopicLeavesAnEmptyTable(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "other")}); err != nil {
		t.Fatal(err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, testTopicTable(t, "other")) {
		t.Fatalf("stored %v", f.topicConf(t).Table)
	}
	loadTestTable(t, tables, "other")
	// the table left behind stays, still naming the topic
	if _, old := loadTestTable(t, tables, "events"); old.Properties()[topictable.TopicProperty] != topictable.TopicPropertyValue(fenceTestTopic) {
		t.Fatalf("left table properties %v", old.Properties())
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t).Table; stored != nil {
		t.Fatalf("detached topic still names %v", stored)
	}
	// each table left is marked, so a copier past its last look at topic.conf cannot publish to it
	for _, name := range []string{"events", "other"} {
		if mark := tables.leftMark(name); !strings.HasPrefix(string(mark), fenceTestTopic.String()+" ") {
			t.Fatalf("table %s left with mark %q", name, mark)
		}
	}

	// coming back lets the copier publish again
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("table taken back still marked %q", mark)
	}
}

// A configure taking a marked table back keeps the mark until topic.conf
// names the table again: one failing before its save leaves the table marked,
// so a copier past its last look at topic.conf still cannot publish to it.
func TestTopicTakingATableBackKeepsItsMarkUntilSaved(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	left := tables.leftMark("events")
	if left == nil {
		t.Fatal("the table left is not marked")
	}

	f.mu.Lock()
	f.failMutations = 1 << 30
	f.mu.Unlock()
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err == nil {
		t.Fatal("taking the table back saved topic.conf through a failing filer")
	}
	if stored := f.topicConf(t).Table; stored != nil {
		t.Fatalf("stored %v after a failed save", stored)
	}
	if mark := tables.leftMark("events"); string(mark) != string(left) {
		t.Fatalf("table no topic names is marked %q after a failed take-back, want %q", mark, left)
	}

	f.mu.Lock()
	f.failMutations = 0
	f.mu.Unlock()
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("table taken back still marked %q", mark)
	}
}

// A configure whose caller gives up right after topic.conf names the table
// again still takes the mark off it.
func TestTopicTakingATableBackOutlivesItsCaller(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	left := tables.leftMark("events")
	if left == nil {
		t.Fatal("the table left is not marked")
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	b.takeTopicTableMark(ctx, fenceTestTopic, events, string(left))
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("table taken back still marked %q after its caller gave up", mark)
	}
}

// A table replaced at its name between a take-back's load and its read of the
// left mark, by one another topic left, keeps that topic's mark: the mark read
// is not the loaded table's.
func TestTopicTakingATableBackLeavesTheMarkOfItsReplacement(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	loaded := tableUUIDOf(t, tables, "events")

	// the take-back's load reads the table entry first, its mark read next
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	lookups, replaced := 0, false
	tables.filer.OnLookup = func(lookupDir, name string) {
		if lookupDir != dir || name != "events" || replaced {
			return
		}
		if lookups++; lookups == 2 {
			replaced = true
			tables.filer.OnLookup = nil
			tables.replace(t, "events")
			extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
			extended[s3tables.ExtendedKeyTopicDetached] = []byte("another topic")
			tables.filer.Put(dir, "events", extended)
		}
	}

	_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events})
	if !replaced {
		t.Fatal("the take-back read the table entry fewer than twice")
	}
	if mark := tables.leftMark("events"); string(mark) != "another topic" {
		t.Fatalf("replacement table's mark is %q after a take-back of the table it replaced (configure: %v)", mark, err)
	}
	if err == nil {
		if got := f.topicConf(t).Table.TableUuid; got == loaded {
			t.Fatalf("topic.conf names table %s, which the name no longer holds", got)
		}
	}
}

// A record spelling its table UUID in capitals records the table loaded, so
// taking the table back clears its mark.
func TestTopicTakesBackATableItsRecordSpellsInCapitals(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}
	id := tableUUIDOf(t, tables, "events")
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
	record := extended[s3tables.ExtendedKeyMetadata]
	if !strings.Contains(string(record), id) {
		t.Fatalf("record does not spell table %s", id)
	}
	extended[s3tables.ExtendedKeyMetadata] = []byte(strings.ReplaceAll(string(record), id, strings.ToUpper(id)))
	tables.filer.Put(dir, "events", extended)

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatalf("take back a table recorded as %s: %v", strings.ToUpper(id), err)
	}
	if stored := f.topicConf(t).Table; !topictable.SameTable(stored, events) {
		t.Fatalf("stored %v", stored)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("table taken back still marked %q", mark)
	}
}

// A take-back that saved topic.conf but could not take the table's mark off
// fails, and the same configure again takes the mark off.
func TestTopicTakeBackThatLeavesItsMarkFailsAndIsRetried(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}

	// every write of the table's record loses its compare, so the unmark gives up
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	bumps := 0
	tables.filer.OnUpdate = func(updateDir, name string) {
		if updateDir != dir || name != "events" {
			return
		}
		bumps++
		extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
		extended[s3tables.ExtendedKeyMaintenanceStatus] = []byte(strconv.Itoa(bumps))
		tables.filer.Put(dir, "events", extended)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); status.Code(err) != codes.Unavailable {
		t.Fatalf("take-back that left the table marked: %v, want Unavailable", err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v", f.topicConf(t).Table)
	}
	if tables.leftMark("events") == nil {
		t.Fatal("the unmark landed through a filer refusing it")
	}

	tables.filer.OnUpdate = nil
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("the same configure again left the table marked %q", mark)
	}
}

// Naming the table again with another change, here retention, also takes off
// the mark a failed take-back left.
func TestTopicTakeBackRetriedWithAnotherChangeTakesItsMark(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatal(err)
	}

	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	bumps := 0
	tables.filer.OnUpdate = func(updateDir, name string) {
		if updateDir != dir || name != "events" {
			return
		}
		bumps++
		extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
		extended[s3tables.ExtendedKeyMaintenanceStatus] = []byte(strconv.Itoa(bumps))
		tables.filer.Put(dir, "events", extended)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); status.Code(err) != codes.Unavailable {
		t.Fatalf("take-back that left the table marked: %v, want Unavailable", err)
	}

	tables.filer.OnUpdate = nil
	retention := &mq_pb.TopicRetention{RetentionSeconds: 60, Enabled: true}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events, Retention: retention}); err != nil {
		t.Fatal(err)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("a configure naming the table with a retention change left it marked %q", mark)
	}
}

// flakyTableFilers fails the calls fail picks, counted from 1, as a filer
// that is briefly unreachable does, and runs after, when set, once a call
// returns.
type flakyTableFilers struct {
	icebergcatalog.FilerClient
	calls int
	fail  func(call int) bool
	after func(call int)
}

func (f *flakyTableFilers) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	f.calls++
	if f.fail(f.calls) {
		return status.Error(codes.Unavailable, "filer unreachable")
	}
	err := f.FilerClient.WithFilerClient(streamingMode, fn)
	if f.after != nil {
		f.after(f.calls)
	}
	return err
}

// A configure naming the topic's table again, whose read of the table's mark
// fails, does not answer success with the mark still on: a failed read before
// the table writer's lock takes the lock anyway, and a failed read under it
// answers Unavailable.
func TestTopicTableMarkReadFailureIsNotASuccess(t *testing.T) {
	for name, tc := range map[string]struct {
		fail    func(call int) bool
		wantErr bool
	}{
		"before the lock": {fail: func(call int) bool { return call == 1 }},
		"under the lock":  {fail: func(call int) bool { return call == 2 }, wantErr: true},
	} {
		t.Run(name, func(t *testing.T) {
			_, b := newBalancer(t, "127.0.0.1:18888")
			tables := withTableBucket(t, b)
			events := testTopicTable(t, "events")
			if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
				t.Fatal(err)
			}
			// a detach whose broker failed between its mark and its save
			dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
			extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
			extended[s3tables.ExtendedKeyTopicDetached] = []byte(fenceTestTopic.String() + " stale")
			tables.filer.Put(dir, "events", extended)

			flaky := &flakyTableFilers{FilerClient: b.tableFilers, fail: tc.fail}
			b.tableFilers = flaky
			_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events})
			mark := tables.leftMark("events")
			if tc.wantErr {
				if status.Code(err) != codes.Unavailable {
					t.Fatalf("configure whose mark read failed under the lock: %v, want Unavailable", err)
				}
			} else if err != nil || mark != nil {
				t.Fatalf("configure whose mark read failed before the lock: %v, mark %q; want the mark taken off", err, mark)
			}
			if err == nil && mark != nil {
				t.Fatalf("configure answered success with the table still marked %q", mark)
			}

			flaky.fail = func(int) bool { return false }
			if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
				t.Fatal(err)
			}
			if mark := tables.leftMark("events"); mark != nil {
				t.Fatalf("the retry left the table marked %q", mark)
			}
		})
	}
}

// A mark that lands on the topic's table after a same-table configure found
// none, before the table writer's lock, does not let the configure answer
// success with the table marked: it answers Unavailable, and the retry takes
// the lock and the mark off.
func TestSameTableConfigureRechecksAMarkLandingAfterItsCheck(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	// a detach that marked the table and failed to save, and to take the mark back
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	flaky := &flakyTableFilers{FilerClient: b.tableFilers, fail: func(int) bool { return false }, after: func(call int) {
		if call == 1 {
			extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
			extended[s3tables.ExtendedKeyTopicDetached] = []byte(fenceTestTopic.String() + " failed")
			tables.filer.Put(dir, "events", extended)
		}
	}}
	b.tableFilers = flaky

	_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events})
	if mark := tables.leftMark("events"); err == nil && mark != nil {
		t.Fatalf("configure answered success with the table marked %q", mark)
	}
	if status.Code(err) != codes.Unavailable {
		t.Fatalf("configure whose table was marked after its check: %v, want Unavailable", err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("the retry left the table marked %q", mark)
	}
}

// A copier whose lease lapsed can publish after the broker's snapshot check;
// the broker marks the table in a write conditioned on what that check read,
// so the publish fails the mark and the topic stays on its table.
func TestTopicStaysOnATableAPublishLandsOnWhileLeaving(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	tableDir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	published := false
	tables.filer.OnUpdate = func(dir, name string) {
		if dir == tableDir && name == "events" && !published {
			published = true
			tables.appendSnapshot(t, "events")
		}
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("detach while a publish landed: %v, want Unavailable", err)
	}
	if !published {
		t.Fatal("the detach wrote nothing to the table after its check")
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v after a publish landed during the detach", f.topicConf(t).Table)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("table holding a snapshot marked %q", mark)
	}
	// the retry sees the snapshot
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("detach retry: %v, want FailedPrecondition", err)
	}
}

// The catalog sees its own answers through the broker's filers unwrapped,
// while a failure to reach a filer still fails the call.
func TestTopicTableFilersPassTheCatalogsAnswer(t *testing.T) {
	_, b := newFencingFiler(t)
	filers := b.newTopicTableFilers()
	calls := 0
	err := filers.WithFilerClient(false, func(filer_pb.SeaweedFilerClient) error {
		calls++
		return &s3tables.S3TablesError{Type: s3tables.ErrCodeNoSuchTable, Message: "table events not found"}
	})
	if !isNoSuchTable(err) || calls != 1 {
		t.Fatalf("got %v after %d calls, want the catalog's NoSuchTable from one", err, calls)
	}
	unreachable := status.Error(codes.Unavailable, "filer down")
	if err := filers.WithFilerClient(false, func(filer_pb.SeaweedFilerClient) error { return unreachable }); err == nil || isNoSuchTable(err) {
		t.Fatalf("got %v, want the filer failure", err)
	}
}

// holdTopicTableLock takes the lock the table writer holds through its copy and commit.
func holdTopicTableLock(t *testing.T, b *MessageQueueBroker) *cluster.LiveLock {
	t.Helper()
	lock := cluster.NewLockClient(b.grpcDialOption, b.currentFiler).NewBlockingLongLivedLock(topictable.LockKey(fenceTestTopic), "writer", 30*time.Second)
	if lock == nil {
		t.Fatal("writer lock not granted")
	}
	return lock
}

// A detach waits for the writer's commit, so it cannot land between the
// writer's check of topic.conf and its commit, and then sees what it committed.
func TestTopicTableChangeWaitsForTheWriter(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	f.locks = lock_manager.NewLockManager()
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}

	writer := holdTopicTableLock(t, b)
	detached := make(chan error, 1)
	go func() {
		_, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1,
			MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}})
		detached <- err
	}()
	select {
	case err := <-detached:
		t.Fatalf("the detach finished while the writer held the lock: %v", err)
	case <-time.After(2 * time.Second):
	}
	// the writer's commit lands, then it lets go
	tables.appendSnapshot(t, "events")
	if err := writer.Stop(); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-detached:
		if status.Code(err) != codes.FailedPrecondition {
			t.Fatalf("detach after the commit: %v, want FailedPrecondition", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("the detach still waits after the writer let go")
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("topic left a table holding data: %v", f.topicConf(t).Table)
	}
}

// A configure does not wait out a long copy: it asks to be retried.
func TestTopicTableChangeGivesUpOnALongWrite(t *testing.T) {
	saved := topicTableLockWait
	topicTableLockWait = time.Second
	t.Cleanup(func() { topicTableLockWait = saved })
	f, b := newBalancer(t, "127.0.0.1:18888")
	f.locks = lock_manager.NewLockManager()
	withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}

	writer := holdTopicTableLock(t, b)
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("detach during a long write: %v, want Unavailable", err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored table %v", f.topicConf(t).Table)
	}
	if err := writer.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); err != nil {
		t.Fatalf("detach of an empty table once the writer let go: %v", err)
	}
	if table := f.topicConf(t).Table; table != nil {
		t.Fatalf("stored table %v after the detach", table)
	}
}

// A configure whose lease on the table writer's lock lapsed does not save
// the change: the writer may hold the lock by now.
func TestTopicTableChangeChecksItsLockBeforeSaving(t *testing.T) {
	saved := topicTableLockTTL
	topicTableLockTTL = 2 * time.Second
	t.Cleanup(func() { topicTableLockTTL = saved })
	f, b := newBalancer(t, "127.0.0.1:18888")
	f.locks = lock_manager.NewLockManager()
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}

	// the release check reads the table; meanwhile the lease lapses on the
	// lock server and the writer takes the lock, so the broker's renewal fails
	var once sync.Once
	var writer *cluster.LiveLock
	var writerErr error
	tables.filer.OnLookup = func(dir, name string) {
		once.Do(func() {
			f.locks.RemoveLock(topictable.LockKey(fenceTestTopic))
			writer, writerErr = cluster.NewLockClient(b.grpcDialOption, b.currentFiler).NewBlockingLongLivedLockWithin(topictable.LockKey(fenceTestTopic), "writer", 30*time.Second, 5*time.Second)
			time.Sleep(2 * time.Second)
		})
	}
	t.Cleanup(func() {
		if writer != nil {
			writer.Stop()
		}
	})
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("detach after its lock lapsed: %v, want Unavailable", err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored table %v after a detach that lost its lock", f.topicConf(t).Table)
	}
	if mark := tables.leftMark("events"); mark != nil {
		t.Fatalf("the topic stays on its table, marked %q", mark)
	}
	if writerErr != nil {
		t.Fatalf("the writer did not get the lapsed lock: %v", writerErr)
	}
}

// A configure waiting for the table writer holds no lock other topics'
// configures and lookups take, and stops waiting when its caller gives up.
func TestTopicTableChangeWaitsOutsideTheTopicConfLock(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	f.locks = lock_manager.NewLockManager()
	withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	writer := holdTopicTableLock(t, b)

	detachCtx, cancelDetach := context.WithCancel(context.Background())
	detached := make(chan error, 1)
	go func() {
		_, err := b.ConfigureTopic(detachCtx, &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1,
			MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}})
		detached <- err
	}()
	// the detach is waiting once the writer's lock refused it
	for deadline := time.Now().Add(5 * time.Second); f.lockRefusals.Load() == 0; time.Sleep(10 * time.Millisecond) {
		if time.Now().After(deadline) {
			t.Fatal("the detach never asked for the table lock")
		}
	}

	// a cache miss reads topic.conf under topicConfLock
	b.invalidateTopicCache(fenceTestTopic)
	lookupCtx, cancelLookup := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancelLookup()
	if _, err := b.LookupTopicBrokers(lookupCtx, &mq_pb.LookupTopicBrokersRequest{Topic: fenceTestTopic.ToPbTopic()}); err != nil {
		t.Fatalf("a lookup behind a configure waiting on the table lock: %v", err)
	}

	cancelDetach()
	select {
	case err := <-detached:
		if code := status.Code(err); code != codes.Canceled {
			t.Fatalf("a cancelled detach: %v, want Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("a cancelled detach still waits on the table lock")
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored table %v after a cancelled detach", f.topicConf(t).Table)
	}

	// the grant the cancelled detach was still waiting for is let go
	if err := writer.Stop(); err != nil {
		t.Fatal(err)
	}
	next := cluster.NewLockClient(b.grpcDialOption, b.currentFiler)
	lock, err := next.NewBlockingLongLivedLockWithin(topictable.LockKey(fenceTestTopic), "next writer", 30*time.Second, 20*time.Second)
	if err != nil {
		t.Fatalf("the table lock after a cancelled detach: %v", err)
	}
	lock.Stop()
}

// The read deciding whether a configure needs the writer's lock comes before
// topicConfLock and its bound, so it carries its own: a filer that takes the
// read and never answers fails the configure rather than hanging it.
func TestTopicTableConfigureGivesUpOnAStalledFiler(t *testing.T) {
	saved := topicConfTimeout
	topicConfTimeout = 300 * time.Millisecond
	t.Cleanup(func() { topicConfTimeout = saved })
	f, b := newBalancer(t, "127.0.0.1:18888")
	withTableBucket(t, b)
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	f.stalled = true
	f.mu.Unlock()

	done := make(chan error, 1)
	go func() {
		// no deadline of its own, as a caller without one sends
		_, err := b.ConfigureTopic(context.Background(), &mq_pb.ConfigureTopicRequest{Topic: fenceTestTopic.ToPbTopic(), PartitionCount: 1,
			MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("a configure through a stalled filer succeeded")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("a configure through a stalled filer never returned")
	}
}

// A table whose policy hides it from the broker still holds the topic's
// history, so the topic does not leave it.
func TestTopicCannotLeaveATableItsPolicyHides(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	tables.appendSnapshot(t, "events")
	deny := `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3tables:*","Resource":"*"}]}`
	if err := tables.admin.Execute(t.Context(), tables.client, "PutTablePolicy", &s3tables.PutTablePolicyRequest{
		TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}, Name: "events", ResourcePolicy: deny,
	}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if _, _, err := tables.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, "events", ""); !isNoSuchTable(err) {
		t.Fatalf("load under a denying policy: %v, want it hidden as NoSuchTable", err)
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v, want FailedPrecondition", err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v", f.topicConf(t).Table)
	}
}

func serveFiler(t *testing.T, server filer_pb.SeaweedFilerServer) pb.ServerAddress {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	grpcServer := grpc.NewServer()
	filer_pb.RegisterSeaweedFilerServer(grpcServer, server)
	go grpcServer.Serve(listener)
	t.Cleanup(grpcServer.Stop)
	return pb.NewServerAddressWithGrpcPort(listener.Addr().String(), listener.Addr().(*net.TCPAddr).Port)
}

// A filer whose reads fail makes the catalog answer InternalError; that is the
// filer failing, so the load goes on to a filer that works.
func TestTopicTableFilersFailOverAnInternalError(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	createForeignTable(t, tables, "events", testRecordType, nil)

	broken := serveFiler(t, &filer_pb.UnimplementedSeaweedFilerServer{})
	healthy := serveFiler(t, tables.filer)
	filers := topicTableFilers{
		filers:            func() []pb.ServerAddress { return []pb.ServerAddress{broken, healthy} },
		getGrpcDialOption: func() grpc.DialOption { return grpc.WithTransportCredentials(insecure.NewCredentials()) },
	}
	catalog := icebergcatalog.NewServer(filers, nil)
	for i := 0; i < 3; i++ {
		if _, _, err := catalog.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, "events", ""); err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
	}
	if _, _, err := catalog.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, "missing", ""); !isNoSuchTable(err) {
		t.Fatalf("load of a missing table: %v, want NoSuchTable", err)
	}
}

// The broker's current filer failing inside the catalog sends the call to
// another filer the broker has discovered.
func TestTopicTablesFailOverToADiscoveredFiler(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	createForeignTable(t, tables, "events", testRecordType, nil)

	broken := serveFiler(t, &filer_pb.UnimplementedSeaweedFilerServer{})
	healthy := serveFiler(t, tables.filer)
	b.currentFiler = broken
	b.filers = map[pb.ServerAddress]struct{}{broken: {}, healthy: {}}
	if got := b.discoveredFilers(); len(got) != 2 || got[0] != broken {
		t.Fatalf("discovered %v, want the current filer first", got)
	}
	catalog := icebergcatalog.NewServer(b.newTopicTableFilers(), nil)
	for i := 0; i < 5; i++ {
		if _, _, err := catalog.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, "events", ""); err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
	}
}

// countingFiler counts the entry lookups it serves.
type countingFiler struct {
	filer_pb.SeaweedFilerServer
	lookups atomic.Int32
}

func (c *countingFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	c.lookups.Add(1)
	return c.SeaweedFilerServer.LookupDirectoryEntry(ctx, req)
}

// While the broker's current filer answers, the catalog asks no other filer:
// a filer with its own store may not hold what the current one just wrote.
func TestTopicTablesStayOnTheCurrentFiler(t *testing.T) {
	_, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	createForeignTable(t, tables, "events", testRecordType, nil)

	current := serveFiler(t, tables.filer)
	other := &countingFiler{SeaweedFilerServer: tables.filer}
	otherAddress := serveFiler(t, other)
	b.currentFiler = current
	b.filers = map[pb.ServerAddress]struct{}{current: {}, otherAddress: {}}
	catalog := icebergcatalog.NewServer(b.newTopicTableFilers(), nil)
	for i := 0; i < 20; i++ {
		if _, _, err := catalog.LoadTable(t.Context(), testTableBucket, []string{testTableNamespace}, "events", ""); err != nil {
			t.Fatalf("load %d: %v", i, err)
		}
	}
	if n := other.lookups.Load(); n != 0 {
		t.Fatalf("the other filer served %d lookups while the current one answered", n)
	}
}

func tableUUIDOf(t *testing.T, tables *testTables, name string) string {
	t.Helper()
	_, metadata := loadTestTable(t, tables, name)
	return metadata.TableUUID().String()
}

// topic.conf records the UUID of the table the topic created or adopted, and
// a request cannot set it.
func TestTopicTableRecordsItsUUID(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	created := tableUUIDOf(t, tables, "events")
	if got := f.topicConf(t).Table.TableUuid; got != created {
		t.Fatalf("recorded %q for a created table %s", got, created)
	}
	forged := testTopicTable(t, "events")
	forged.TableUuid = "00000000-0000-0000-0000-000000000001"
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: forged}); err != nil {
		t.Fatal(err)
	}
	if got := f.topicConf(t).Table.TableUuid; got != created {
		t.Fatalf("a request naming the same table changed the recorded UUID to %q", got)
	}

	createForeignTable(t, tables, "adopted", testRecordType, iceberg.Properties{topictable.TopicProperty: topictable.TopicPropertyValue(fenceTestTopic)})
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "adopted")}); err != nil {
		t.Fatal(err)
	}
	if got, want := f.topicConf(t).Table.TableUuid, tableUUIDOf(t, tables, "adopted"); got != want {
		t.Fatalf("recorded %q for an adopted table %s", got, want)
	}
}

// A table dropped and replaced at the topic's name by one holding data is not
// the topic's history, so the topic may detach from it or move on.
func TestTopicLeavesATableReplacedAtItsName(t *testing.T) {
	for _, leave := range []*mq_pb.TopicTable{{}, {TableBucketArn: "other"}} {
		f, b := newBalancer(t, "127.0.0.1:18888")
		tables := withTableBucket(t, b)
		if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
			t.Fatal(err)
		}
		tables.appendSnapshot(t, "events")
		tables.replace(t, "events")

		request := &mq_pb.TopicTable{}
		if leave.TableBucketArn != "" {
			request = testTopicTable(t, "other")
		}
		if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: request}); err != nil {
			t.Fatalf("leave for %v: %v", request, err)
		}
		if got := f.topicConf(t).Table; !topictable.SameTable(got, requestedTopicTable(request, nil)) {
			t.Fatalf("stored %v after leaving for %v", got, request)
		}
	}
}

// A configure failing after its topic left a table replaced at its name
// leaves that table's mark alone: the topic never marked it.
func TestTopicLeavingAReplacedTableKeepsItsMark(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	tables.replace(t, "events")
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
	extended[s3tables.ExtendedKeyTopicDetached] = []byte("another topic")
	tables.filer.Put(dir, "events", extended)
	createForeignTable(t, tables, "other", testRecordType, nil)

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "other")}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("move to a foreign table: %v, want FailedPrecondition", err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v after a failed move", f.topicConf(t).Table)
	}
	if mark := tables.leftMark("events"); string(mark) != "another topic" {
		t.Fatalf("replacement table's mark is %q after a failed move", mark)
	}
}

// A configure failing after it marked its table takes back only its own
// mark: a configure that took the lock after its lease lapsed may have marked
// the table since, as it left it in turn.
func TestFailedLeaveKeepsAMarkItDidNotWrite(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	createForeignTable(t, tables, "other", testRecordType, nil)
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	var ours []byte
	tables.filer.OnLookup = func(lookupDir, name string) {
		if mark := tables.leftMark("events"); lookupDir == dir && name == "events" && mark != nil && ours == nil {
			ours = mark
			extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
			extended[s3tables.ExtendedKeyTopicDetached] = []byte(fenceTestTopic.String())
			tables.filer.Put(dir, "events", extended)
		}
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "other")}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("move to a foreign table: %v, want FailedPrecondition", err)
	}
	if ours == nil {
		t.Fatal("the move never marked the table it was leaving")
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v after a failed move", f.topicConf(t).Table)
	}
	if mark := tables.leftMark("events"); string(mark) != fenceTestTopic.String() {
		t.Fatalf("the other configure's mark is %q after the failed move", mark)
	}
}

// A table replaced, and its replacement marked, between a leaving topic's
// check and its own mark keeps the replacement's mark.
func TestFailedLeaveKeepsTheMarkOfATableThatReplacedItsOwn(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	dir := path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)
	replaced := false
	tables.filer.OnUpdate = func(updateDir, name string) {
		if updateDir == dir && name == "events" && !replaced {
			replaced = true
			tables.replace(t, "events")
			extended := maps.Clone(tables.filer.Get(dir, "events").Extended)
			extended[s3tables.ExtendedKeyTopicDetached] = []byte("another topic")
			tables.filer.Put(dir, "events", extended)
		}
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.Unavailable {
		t.Fatalf("detach while the table was replaced: %v, want Unavailable", err)
	}
	if !replaced {
		t.Fatal("the detach wrote nothing to the table after its check")
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v after a failed detach", f.topicConf(t).Table)
	}
	if mark := tables.leftMark("events"); string(mark) != "another topic" {
		t.Fatalf("replacement table's mark is %q after a failed detach", mark)
	}
}

// A property edit keeps the table, and its history, so the snapshot guard still holds.
func TestTopicCannotLeaveAfterAPropertyEdit(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	events := testTopicTable(t, "events")
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: events}); err != nil {
		t.Fatal(err)
	}
	tables.appendSnapshot(t, "events")
	tables.commit(t, "events", func(builder *table.MetadataBuilder, _ table.Metadata) error {
		return builder.SetProperties(iceberg.Properties{topictable.TopicProperty: "someone/else"})
	})

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v, want FailedPrecondition", err)
	}
	if !topictable.SameTable(f.topicConf(t).Table, events) {
		t.Fatalf("stored %v", f.topicConf(t).Table)
	}
}

// A topic.conf written before the UUID was recorded cannot tell a replacement
// from its own table, so the snapshot guard holds for whatever is at the name.
func TestTopicWithoutARecordedUUIDStaysConservative(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	tables := withTableBucket(t, b)
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	conf := f.topicConf(t)
	conf.Table.TableUuid = ""
	f.put(topicConfPath, topicConfEntry(conf))
	tables.replace(t, "events")

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}); status.Code(err) != codes.FailedPrecondition {
		t.Fatalf("got %v, want FailedPrecondition", err)
	}
}
