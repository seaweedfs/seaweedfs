package s3notification

import (
	"encoding/json"
	"sort"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/schema"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/protobuf/proto"
)

var goldenStamp = time.Date(2026, 11, 30, 19, 29, 36, 483_900_000, time.UTC).UnixNano()

func goldenCreated() *Event {
	return &Event{
		Name: EventObjectCreatedPut, Region: "us-east-1", Bucket: "orders", BucketOwner: "owner-id",
		Key: "2026/11/red flower.jpg", Size: 1024, ETag: `"d41d8cd98f00b204e9800998ecf8427e"`, VersionID: "v1",
		Principal: "alice", SourceIP: "10.0.3.17", RequestID: "REQ1", LogTsNs: goldenStamp,
	}
}

func TestEventRecordTypeColumns(t *testing.T) {
	recordType := EventRecordType()
	want := []struct {
		name     string
		kind     schema_pb.ScalarType
		required bool
	}{
		{"event_version", schema_pb.ScalarType_STRING, false},
		{"event_source", schema_pb.ScalarType_STRING, false},
		{"aws_region", schema_pb.ScalarType_STRING, false},
		{"event_time", schema_pb.ScalarType_TIMESTAMP, true},
		{"event_name", schema_pb.ScalarType_STRING, true},
		{"principal_id", schema_pb.ScalarType_STRING, false},
		{"source_ip", schema_pb.ScalarType_STRING, false},
		{"request_id", schema_pb.ScalarType_STRING, false},
		{"host_id", schema_pb.ScalarType_STRING, false},
		{"configuration_id", schema_pb.ScalarType_STRING, false},
		{"bucket_name", schema_pb.ScalarType_STRING, true},
		{"bucket_owner", schema_pb.ScalarType_STRING, false},
		{"bucket_arn", schema_pb.ScalarType_STRING, false},
		{"object_key", schema_pb.ScalarType_STRING, false},
		{"object_size", schema_pb.ScalarType_INT64, false},
		{"object_etag", schema_pb.ScalarType_STRING, false},
		{"object_version_id", schema_pb.ScalarType_STRING, false},
		{"sequencer", schema_pb.ScalarType_INT64, false},
		{"upload_id", schema_pb.ScalarType_STRING, false},
		{"part_number", schema_pb.ScalarType_INT32, false},
		{"part_size", schema_pb.ScalarType_INT64, false},
		{"part_etag", schema_pb.ScalarType_STRING, false},
	}
	if len(recordType.Fields) != len(want) {
		t.Fatalf("%d columns, want %d", len(recordType.Fields), len(want))
	}
	for i, w := range want {
		f := recordType.Fields[i]
		if f.Name != w.name || f.FieldIndex != int32(i) || f.Type.GetScalarType() != w.kind || f.IsRequired != w.required || f.IsRepeated {
			t.Errorf("column %d = %v, want %+v", i, f, w)
		}
	}
	if err := schema.ValidateKeyColumns(recordType, EventKeyColumns); err != nil {
		t.Fatal(err)
	}
	if !proto.Equal(recordType, EventRecordType()) {
		t.Fatal("the record type is not stable across calls")
	}
}

func TestEventRecordValue(t *testing.T) {
	r := goldenCreated().RecordValue("orders-created")
	strings := map[string]string{
		"event_version": "2.7", "event_source": "aws:s3", "aws_region": "us-east-1", "event_name": "ObjectCreated:Put",
		"principal_id": "alice", "source_ip": "10.0.3.17", "request_id": "REQ1", "configuration_id": "orders-created",
		"bucket_name": "orders", "bucket_owner": "owner-id", "bucket_arn": "arn:aws:s3:::orders",
		"object_key": "2026/11/red flower.jpg", "object_etag": "d41d8cd98f00b204e9800998ecf8427e", "object_version_id": "v1",
	}
	for column, want := range strings {
		if got := r.Fields[column].GetStringValue(); got != want {
			t.Errorf("%s = %q, want %q", column, got, want)
		}
	}
	if got := r.Fields["event_time"].GetTimestampValue(); got.GetTimestampMicros() != goldenStamp/1000 || !got.GetIsUtc() {
		t.Errorf("event_time = %v", got)
	}
	if r.Fields["object_size"].GetInt64Value() != 1024 || r.Fields["sequencer"].GetInt64Value() != goldenStamp {
		t.Errorf("object_size %v, sequencer %v", r.Fields["object_size"], r.Fields["sequencer"])
	}
	for _, null := range []string{"host_id", "upload_id", "part_number", "part_size", "part_etag"} {
		if _, ok := r.Fields[null]; ok {
			t.Errorf("%s set, want null", null)
		}
	}
	for column := range r.Fields {
		found := false
		for _, f := range EventRecordType().Fields {
			found = found || f.Name == column
		}
		if !found {
			t.Errorf("column %s is not in the record type", column)
		}
	}
}

func TestRemovalRecordValueLeavesSizeAndETagNull(t *testing.T) {
	for _, name := range []string{EventObjectRemovedDelete, EventObjectRemovedDeleteMarkerCreated, EventMultipartUploadPartUploaded, EventMultipartUploadPartCopied, EventMultipartUploadAborted} {
		r := (&Event{Name: name, Bucket: "b", Key: "k", Size: 7, ETag: "abc", LogTsNs: 1}).RecordValue("id")
		for _, null := range []string{"object_size", "object_etag", "object_version_id", "upload_id", "part_number", "part_size", "part_etag"} {
			if _, ok := r.Fields[null]; ok {
				t.Errorf("%s: %s set, want null", name, null)
			}
		}
	}
	r := (&Event{Name: EventObjectCreatedPut, Bucket: "b", Key: "empty", LogTsNs: 1}).RecordValue("id")
	if size, ok := r.Fields["object_size"]; !ok || size.GetInt64Value() != 0 {
		t.Fatalf("a created empty object has size %v, want 0", size)
	}
}

func TestRenderMatchesTheAwsShape(t *testing.T) {
	removed := &Event{Name: EventObjectRemovedDelete, Region: "us-east-1", Bucket: "orders", Key: "a+b/c", Principal: "anonymous", SourceIP: "127.0.0.1", LogTsNs: goldenStamp}
	part := &Event{Name: EventMultipartUploadPartUploaded, Region: "us-east-1", Bucket: "orders", Key: "big.bin", Principal: "alice", SourceIP: "10.0.3.17", LogTsNs: goldenStamp,
		UploadID: "UP1", PartNumber: 3, PartSize: 5242880, PartETag: `"e1"`}
	aborted := &Event{Name: EventMultipartUploadAborted, Region: "us-east-1", Bucket: "orders", Key: "big.bin", Principal: "alice", SourceIP: "10.0.3.17", LogTsNs: goldenStamp, UploadID: "UP1"}
	completed := goldenCreated()
	completed.Name, completed.UploadID = EventObjectCreatedCompleteMultipartUpload, "UP1"
	for _, tc := range []struct {
		name   string
		record *schema_pb.RecordValue
		want   string
	}{
		{"created", goldenCreated().RecordValue("orders-created"),
			`{"Records":[{"eventVersion":"2.7","eventSource":"aws:s3","awsRegion":"us-east-1","eventTime":"2026-11-30T19:29:36.483Z","eventName":"ObjectCreated:Put","userIdentity":{"principalId":"alice"},"requestParameters":{"sourceIPAddress":"10.0.3.17"},"responseElements":{"x-amz-request-id":"REQ1"},"s3":{"s3SchemaVersion":"1.0","configurationId":"orders-created","bucket":{"name":"orders","ownerIdentity":{"principalId":"owner-id"},"arn":"arn:aws:s3:::orders"},"object":{"key":"2026/11/red+flower.jpg","size":1024,"eTag":"d41d8cd98f00b204e9800998ecf8427e","versionId":"v1","sequencer":"18ECE9662E21FA60"}}}]}`},
		{"removed", removed.RecordValue("gone"),
			`{"Records":[{"eventVersion":"2.7","eventSource":"aws:s3","awsRegion":"us-east-1","eventTime":"2026-11-30T19:29:36.483Z","eventName":"ObjectRemoved:Delete","userIdentity":{"principalId":"anonymous"},"requestParameters":{"sourceIPAddress":"127.0.0.1"},"responseElements":{},"s3":{"s3SchemaVersion":"1.0","configurationId":"gone","bucket":{"name":"orders","ownerIdentity":{"principalId":""},"arn":"arn:aws:s3:::orders"},"object":{"key":"a%2Bb/c","sequencer":"18ECE9662E21FA60"}}}]}`},
		{"part uploaded", part.RecordValue("parts"),
			`{"Records":[{"eventVersion":"2.7","eventSource":"aws:s3","awsRegion":"us-east-1","eventTime":"2026-11-30T19:29:36.483Z","eventName":"MultipartUpload:PartUploaded","userIdentity":{"principalId":"alice"},"requestParameters":{"sourceIPAddress":"10.0.3.17"},"responseElements":{},"s3":{"s3SchemaVersion":"1.0","configurationId":"parts","bucket":{"name":"orders","ownerIdentity":{"principalId":""},"arn":"arn:aws:s3:::orders"},"object":{"key":"big.bin","sequencer":"18ECE9662E21FA60"},"multipartUploadEventData":{"uploadId":"UP1","partNumber":3,"partSize":5242880,"partETag":"e1"}}}]}`},
		{"aborted", aborted.RecordValue("parts"),
			`{"Records":[{"eventVersion":"2.7","eventSource":"aws:s3","awsRegion":"us-east-1","eventTime":"2026-11-30T19:29:36.483Z","eventName":"MultipartUpload:Aborted","userIdentity":{"principalId":"alice"},"requestParameters":{"sourceIPAddress":"10.0.3.17"},"responseElements":{},"s3":{"s3SchemaVersion":"1.0","configurationId":"parts","bucket":{"name":"orders","ownerIdentity":{"principalId":""},"arn":"arn:aws:s3:::orders"},"object":{"key":"big.bin","sequencer":"18ECE9662E21FA60"},"multipartUploadEventData":{"uploadId":"UP1"}}}]}`},
		{"completed", completed.RecordValue("orders-created"),
			`{"Records":[{"eventVersion":"2.7","eventSource":"aws:s3","awsRegion":"us-east-1","eventTime":"2026-11-30T19:29:36.483Z","eventName":"ObjectCreated:CompleteMultipartUpload","userIdentity":{"principalId":"alice"},"requestParameters":{"sourceIPAddress":"10.0.3.17"},"responseElements":{"x-amz-request-id":"REQ1"},"s3":{"s3SchemaVersion":"1.0","configurationId":"orders-created","bucket":{"name":"orders","ownerIdentity":{"principalId":"owner-id"},"arn":"arn:aws:s3:::orders"},"object":{"key":"2026/11/red+flower.jpg","size":1024,"eTag":"d41d8cd98f00b204e9800998ecf8427e","versionId":"v1","sequencer":"18ECE9662E21FA60"},"multipartUploadEventData":{"uploadId":"UP1"}}}]}`},
		{"test event", TestEventRecord("orders", "REQ", goldenStamp),
			`{"Service":"Amazon S3","Event":"s3:TestEvent","Time":"2026-11-30T19:29:36.483Z","Bucket":"orders","RequestId":"REQ","HostId":""}`},
	} {
		// a record read back from the topic is the marshalled one
		data, err := proto.Marshal(tc.record)
		if err != nil {
			t.Fatal(err)
		}
		readBack := &schema_pb.RecordValue{}
		if err := proto.Unmarshal(data, readBack); err != nil {
			t.Fatal(err)
		}
		got, err := Render(readBack)
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if string(got) != tc.want {
			t.Errorf("%s:\n got %s\nwant %s", tc.name, got, tc.want)
		}
	}
}

func TestRenderBatch(t *testing.T) {
	a := (&Event{Name: EventObjectCreatedPut, Bucket: "b", Key: "a", LogTsNs: 1}).RecordValue("r")
	b := (&Event{Name: EventObjectRemovedDelete, Bucket: "b", Key: "a", LogTsNs: 2}).RecordValue("r")
	body, err := Render(a, b)
	if err != nil {
		t.Fatal(err)
	}
	var got Records
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if len(got.Records) != 2 || got.Records[0].EventName != "ObjectCreated:Put" || got.Records[1].EventName != "ObjectRemoved:Delete" {
		t.Fatalf("batch = %+v", got.Records)
	}
	if _, err := Render(a, TestEventRecord("b", "", 3)); err == nil {
		t.Fatal("a test event rendered inside a batch")
	}
}

func TestEncodeKey(t *testing.T) {
	for key, want := range map[string]string{
		"plain.txt":          "plain.txt",
		"dir/red flower.jpg": "dir/red+flower.jpg",
		"a+b/c=d&e":          "a%2Bb/c%3Dd%26e",
		"dir/":               "dir/",
		"résumé/über~":       "r%C3%A9sum%C3%A9/%C3%BCber~",
		"100%":               "100%25",
	} {
		if got := EncodeKey(key); got != want {
			t.Errorf("EncodeKey(%q) = %q, want %q", key, got, want)
		}
	}
}

func TestSequencerIsFixedWidthAndSortsByStamp(t *testing.T) {
	stamps := []int64{1, 255, 1 << 40, time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano(), time.Date(2099, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano()}
	var sequencers []string
	for _, s := range stamps {
		seq := Sequencer(s)
		if len(seq) != 16 {
			t.Fatalf("Sequencer(%d) = %q, want 16 digits", s, seq)
		}
		sequencers = append(sequencers, seq)
	}
	if !sort.StringsAreSorted(sequencers) {
		t.Fatalf("sequencers %v do not sort as their stamps do", sequencers)
	}
	if got := Sequencer(0x187C2A9F3B5E4D10); got != "187C2A9F3B5E4D10" {
		t.Fatalf("Sequencer = %q", got)
	}
}

func TestMessageKeyGroupsAnObjectsEvents(t *testing.T) {
	if got := string(MessageKey("orders", "2026/a.jpg")); got != "orders/2026/a.jpg" {
		t.Fatalf("MessageKey = %q", got)
	}
}

func TestTestEventRecord(t *testing.T) {
	r := TestEventRecord("orders", "REQ", goldenStamp)
	if !IsTestEvent(r) || r.Fields["bucket_name"].GetStringValue() != "orders" || r.Fields["request_id"].GetStringValue() != "REQ" {
		t.Fatalf("test event = %v", r)
	}
	if IsTestEvent(goldenCreated().RecordValue("id")) {
		t.Fatal("an object event read as a test event")
	}
}
