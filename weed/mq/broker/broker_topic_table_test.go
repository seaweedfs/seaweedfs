package broker

import (
	"context"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	icebergcatalog "github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	testTableBucket    = "history"
	testTableNamespace = "mq"
)

var testRecordType = schema.RecordTypeBegin().WithField("id", schema.TypeInt64).WithField("body", schema.TypeString).RecordTypeEnd()

// withTableBucket gives b a catalog over an in-memory filer holding table
// bucket history with namespace mq, and returns that catalog.
func withTableBucket(t *testing.T, b *MessageQueueBroker) *icebergcatalog.Server {
	t.Helper()
	filer := s3tablestest.Start(t)
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	client := s3tables.NewManagerClient(filer.Client)
	if err := admin.Execute(t.Context(), client, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: testTableBucket, Format: s3tables.FormatIceberg}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.Execute(t.Context(), client, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: testTableBucketARN(t), Namespace: []string{testTableNamespace}}, nil, ""); err != nil {
		t.Fatal(err)
	}
	b.topicTables = icebergcatalog.NewServer(client, nil)
	return b.topicTables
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

func loadTestTable(t *testing.T, catalog *icebergcatalog.Server, name string) (string, table.Metadata) {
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
func createForeignTable(t *testing.T, catalog *icebergcatalog.Server, name string, recordType *schema_pb.RecordType, props iceberg.Properties) {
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
	if !proto.Equal(resp.Table, events) || !proto.Equal(f.topicConf(t).Table, events) {
		t.Fatalf("answered %v, stored %v", resp.Table, f.topicConf(t).Table)
	}

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{Retention: &mq_pb.TopicRetention{RetentionSeconds: 60, Enabled: true}}); err != nil {
		t.Fatal(err)
	}
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{PartitionCount: 2}); err != nil {
		t.Fatal(err)
	}
	if stored := f.topicConf(t); !proto.Equal(stored.Table, events) || len(stored.BrokerPartitionAssignments) != 2 {
		t.Fatalf("stored table %v with %d partitions", stored.Table, len(stored.BrokerPartitionAssignments))
	}
	got, err := b.GetTopicConfiguration(context.Background(), &mq_pb.GetTopicConfigurationRequest{Topic: fenceTestTopic.ToPbTopic()})
	if err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(got.Table, events) {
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
	if owner := metadata.Properties()[topictable.TopicProperty]; owner != fenceTestTopic.String() {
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
	createForeignTable(t, catalog, "events", testRecordType, iceberg.Properties{topictable.TopicProperty: fenceTestTopic.String()})
	location, _ := loadTestTable(t, catalog, "events")

	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	if again, _ := loadTestTable(t, catalog, "events"); again != location {
		t.Fatalf("adopting replaced the table: %s, was %s", again, location)
	}
	if !proto.Equal(f.topicConf(t).Table, testTopicTable(t, "events")) {
		t.Fatalf("stored %v", f.topicConf(t).Table)
	}
}

// A table that does not name the topic, or cannot hold its rows, is refused
// and the topic is left as it was.
func TestConfigureTopicRefusesAForeignTable(t *testing.T) {
	f, b := newBalancer(t, "127.0.0.1:18888")
	catalog := withTableBucket(t, b)
	createForeignTable(t, catalog, "plain", testRecordType, nil)
	createForeignTable(t, catalog, "other", testRecordType, iceberg.Properties{topictable.TopicProperty: "test.other"})
	createForeignTable(t, catalog, "narrow", schema.RecordTypeBegin().WithField("id", schema.TypeInt32).RecordTypeEnd(), iceberg.Properties{topictable.TopicProperty: fenceTestTopic.String()})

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
