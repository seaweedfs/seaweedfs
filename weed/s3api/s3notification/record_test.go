package s3notification

import (
	"encoding/json"
	"sort"
	"testing"
	"time"
)

func TestRecordCarriesEveryField(t *testing.T) {
	stamp := time.Date(2026, 11, 30, 19, 29, 36, 483_900_000, time.UTC).UnixNano()
	event := &Event{
		Name:        EventObjectCreatedPut,
		Region:      "us-east-1",
		Bucket:      "orders",
		BucketOwner: "owner-id",
		Key:         "2026/11/red flower.jpg",
		Size:        1024,
		ETag:        `"d41d8cd98f00b204e9800998ecf8427e"`,
		VersionID:   "v1",
		Principal:   "alice",
		SourceIP:    "10.0.3.17",
		RequestID:   "REQ1",
		LogTsNs:     stamp,
	}
	body, err := event.Message("orders-created")
	if err != nil {
		t.Fatal(err)
	}
	var got map[string]any
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	records := got["Records"].([]any)
	if len(records) != 1 {
		t.Fatalf("got %d records, want 1", len(records))
	}
	r := records[0].(map[string]any)
	want := map[string]any{
		"eventVersion": "2.7",
		"eventSource":  "aws:s3",
		"awsRegion":    "us-east-1",
		"eventTime":    "2026-11-30T19:29:36.483Z",
		"eventName":    "ObjectCreated:Put",
	}
	for k, v := range want {
		if r[k] != v {
			t.Errorf("%s = %v, want %v", k, r[k], v)
		}
	}
	if id := r["userIdentity"].(map[string]any)["principalId"]; id != "alice" {
		t.Errorf("principalId = %v", id)
	}
	if ip := r["requestParameters"].(map[string]any)["sourceIPAddress"]; ip != "10.0.3.17" {
		t.Errorf("sourceIPAddress = %v", ip)
	}
	if id := r["responseElements"].(map[string]any)["x-amz-request-id"]; id != "REQ1" {
		t.Errorf("x-amz-request-id = %v", id)
	}
	s3 := r["s3"].(map[string]any)
	if s3["s3SchemaVersion"] != "1.0" || s3["configurationId"] != "orders-created" {
		t.Errorf("s3 = %v", s3)
	}
	bucket := s3["bucket"].(map[string]any)
	if bucket["name"] != "orders" || bucket["arn"] != "arn:aws:s3:::orders" ||
		bucket["ownerIdentity"].(map[string]any)["principalId"] != "owner-id" {
		t.Errorf("bucket = %v", bucket)
	}
	object := s3["object"].(map[string]any)
	wantObject := map[string]any{
		"key":       "2026/11/red+flower.jpg",
		"size":      float64(1024),
		"eTag":      "d41d8cd98f00b204e9800998ecf8427e",
		"versionId": "v1",
		"sequencer": Sequencer(stamp),
	}
	if len(object) != len(wantObject) {
		t.Errorf("object has fields %v, want %v", object, wantObject)
	}
	for k, v := range wantObject {
		if object[k] != v {
			t.Errorf("object.%s = %v, want %v", k, object[k], v)
		}
	}
}

func TestRemovalRecordOmitsSizeAndETag(t *testing.T) {
	for _, name := range []string{EventObjectRemovedDelete, EventObjectRemovedDeleteMarkerCreated} {
		record := (&Event{Name: name, Key: "k", Size: 7, ETag: "abc", LogTsNs: 1}).Record("id")
		if record.S3.Object.Size != nil || record.S3.Object.ETag != "" {
			t.Errorf("%s: size %v, eTag %q", name, record.S3.Object.Size, record.S3.Object.ETag)
		}
	}
}

func TestCreatedRecordKeepsAZeroSize(t *testing.T) {
	body, err := (&Event{Name: EventObjectCreatedPut, Key: "empty", LogTsNs: 1}).Message("id")
	if err != nil {
		t.Fatal(err)
	}
	var got Records
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	if size := got.Records[0].S3.Object.Size; size == nil || *size != 0 {
		t.Fatalf("size = %v, want 0", size)
	}
}

func TestEncodeKey(t *testing.T) {
	for key, want := range map[string]string{
		"plain.txt":          "plain.txt",
		"dir/red flower.jpg": "dir/red+flower.jpg",
		"a+b/c=d&e":          "a%2Bb/c%3Dd%26e",
		"dir/":               "dir/",
		"café/über~":         "caf%C3%A9/%C3%BCber~",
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

func TestTestEventMessage(t *testing.T) {
	body, err := TestEventMessage("orders", "REQ", time.Date(2026, 1, 2, 3, 4, 5, 6_000_000, time.UTC).UnixNano())
	if err != nil {
		t.Fatal(err)
	}
	var got TestEvent
	if err := json.Unmarshal(body, &got); err != nil {
		t.Fatal(err)
	}
	want := TestEvent{Service: "Amazon S3", Event: "s3:TestEvent", Time: "2026-01-02T03:04:05.006Z", Bucket: "orders", RequestID: "REQ"}
	if got != want {
		t.Fatalf("test event = %+v, want %+v", got, want)
	}
}
