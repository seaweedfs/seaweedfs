package weed_server

import (
	"context"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
)

type recordingSender struct {
	sent []*filer_pb.SubscribeMetadataResponse
}

func (s *recordingSender) Send(resp *filer_pb.SubscribeMetadataResponse) error {
	s.sent = append(s.sent, resp)
	return nil
}

func metadataLogEntry(t *testing.T, dir, name string, tsNs int64) *filer_pb.LogEntry {
	t.Helper()
	data, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{
		Directory: dir,
		TsNs:      tsNs,
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{Name: name},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	return &filer_pb.LogEntry{TsNs: tsNs, Data: data}
}

func TestEachLogEntryFnPrefilterSkipsDecode(t *testing.T) {
	req := &filer_pb.SubscribeMetadataRequest{PathPrefix: "/data/pvc-7/"}
	sender := &recordingSender{}
	var decoded int
	var unsyncedEvents int64
	fn := eachLogEntryFn(context.Background(), req, sender, func(dirPath string, eventNotification *filer_pb.EventNotification, tsNs int64, mutationTsNs int64) error {
		decoded++
		unsyncedEvents = 0 // emulate a delivery, like the notification fn after a send
		return nil
	}, &unsyncedEvents)

	// non-matching entries skip the full decode but keep heartbeating
	for i := 0; i <= MaxUnsyncedEvents; i++ {
		if _, err := fn(metadataLogEntry(t, "/data/pvc-1", "x.log", int64(i+1))); err != nil {
			t.Fatal(err)
		}
	}
	if decoded != 0 {
		t.Fatalf("non-matching entries must not reach the notification fn, got %d", decoded)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("expected one unsynced heartbeat, got %d", len(sender.sent))
	}
	if hb := sender.sent[0]; hb.TsNs != int64(MaxUnsyncedEvents+1) || len(hb.EventNotification.Signatures) != 0 {
		t.Fatalf("unexpected heartbeat %+v", hb)
	}

	// a matching entry reaches the notification fn
	if _, err := fn(metadataLogEntry(t, "/data/pvc-7", "y.log", 9999)); err != nil {
		t.Fatal(err)
	}
	if decoded != 1 {
		t.Fatalf("matching entry must be delivered, got %d", decoded)
	}

	// the delivery reset the shared counter: a fresh full window passes
	// before the next heartbeat
	for i := 0; i <= MaxUnsyncedEvents; i++ {
		if _, err := fn(metadataLogEntry(t, "/data/pvc-1", "x.log", int64(20000+i))); err != nil {
			t.Fatal(err)
		}
	}
	if len(sender.sent) != 2 {
		t.Fatalf("expected a second heartbeat after a full window, got %d sends", len(sender.sent))
	}
}

func TestEachLogEntryFnNoFilterDecodesEverything(t *testing.T) {
	req := &filer_pb.SubscribeMetadataRequest{}
	var decoded int
	var unsyncedEvents int64
	fn := eachLogEntryFn(context.Background(), req, &recordingSender{}, func(dirPath string, eventNotification *filer_pb.EventNotification, tsNs int64, mutationTsNs int64) error {
		decoded++
		return nil
	}, &unsyncedEvents)
	if _, err := fn(metadataLogEntry(t, "/anywhere", "x", 1)); err != nil {
		t.Fatal(err)
	}
	if decoded != 1 {
		t.Fatalf("unfiltered subscriber must decode every entry, got %d", decoded)
	}
}

func TestEachLogEntryFnDeliversStreamPositionTs(t *testing.T) {
	// The event stamp is taken before the store write while the buffer
	// append lands after it, so a delayed append keeps an early stamp in
	// the payload while LogEntry.TsNs is bumped to stay monotone.
	// Subscribers must see the stream position: a cursor saved past the
	// payload stamp would filter the event out forever.
	req := &filer_pb.SubscribeMetadataRequest{}
	var unsyncedEvents int64
	var gotTsNs, gotMutationTsNs int64
	fn := eachLogEntryFn(context.Background(), req, &recordingSender{}, func(dirPath string, eventNotification *filer_pb.EventNotification, tsNs int64, mutationTsNs int64) error {
		gotTsNs = tsNs
		gotMutationTsNs = mutationTsNs
		return nil
	}, &unsyncedEvents)

	data, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b",
		TsNs:      99, // stamped before the store write
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{Name: "expire1/foo"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	// The buffer appended it after a ts=100 write already landed: bumped to 101.
	if _, err := fn(&filer_pb.LogEntry{TsNs: 101, Data: data}); err != nil {
		t.Fatal(err)
	}
	if gotTsNs != 101 {
		t.Fatalf("delivered ts = %d, want stream position 101", gotTsNs)
	}
	if gotMutationTsNs != 99 {
		t.Fatalf("mutation ts = %d, want payload stamp 99", gotMutationTsNs)
	}
}

// A subscriber gets an event as it is in the log, but for its position in the stream
// and the signature of this filer.
func TestEachLogEntryFnDeliversTheWholeEvent(t *testing.T) {
	fs := &FilerServer{
		option: &FilerOption{Host: "127.0.0.1:8888"},
		filer:  &filer.Filer{Signature: 123},
	}
	req := &filer_pb.SubscribeMetadataRequest{ClientName: "whole-event-test", PathPrefix: "/buckets/"}
	sender := &recordingSender{}
	var unsyncedEvents int64
	series := testutil.CollectAndCount(stats.FilerServerLastSendTsOfSubscribeGauge)
	fn := eachLogEntryFn(context.Background(), req, sender, fs.eachEventNotificationFn(req, sender, "client", &unsyncedEvents), &unsyncedEvents)
	if got := testutil.CollectAndCount(stats.FilerServerLastSendTsOfSubscribeGauge); got != series {
		t.Error("nothing was sent yet, so there is no time of it")
	}

	entry := func(name string, chunks int64) *filer_pb.Entry {
		e := &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{FileSize: uint64(chunks), FileMode: 0644}, Extended: map[string][]byte{"key": {0xff}}}
		for i := range chunks {
			e.Chunks = append(e.Chunks, &filer_pb.FileChunk{FileId: "3,01637037d6", Offset: i, Size: 1})
		}
		return e
	}
	event := &filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/b",
		TsNs:      99,
		EventNotification: &filer_pb.EventNotification{
			OldEntry: entry("a", 2), NewEntry: entry("b", 3), NewParentPath: "/buckets/c",
			DeleteChunks: true, IsFromOtherCluster: true, Signatures: []int32{-7},
		},
	}
	data, err := proto.Marshal(event)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fn(&filer_pb.LogEntry{TsNs: 101, Data: data}); err != nil {
		t.Fatal(err)
	}
	if len(sender.sent) != 1 {
		t.Fatalf("sent %d messages, want the event", len(sender.sent))
	}
	clear(data) // another event takes its place in the log buffer
	wire, err := proto.Marshal(sender.sent[0])
	if err != nil {
		t.Fatal(err)
	}
	got := &filer_pb.SubscribeMetadataResponse{}
	if err := proto.Unmarshal(wire, got); err != nil {
		t.Fatal(err)
	}
	event.TsNs, event.MutationTsNs = 101, 99
	event.EventNotification.Signatures = append(event.EventNotification.Signatures, 123)
	if !proto.Equal(got, event) {
		t.Errorf("delivered\n%v\nwant\n%v", got, event)
	}
	if got := testutil.ToFloat64(stats.FilerServerLastSendTsOfSubscribeGauge.WithLabelValues("127.0.0.1:8888", "whole-event-test", "/buckets/")); got != 101 {
		t.Errorf("last sent %v, want 101", got)
	}
}

func TestEachLogEntryFnFilteredHeartbeatUsesStreamPosition(t *testing.T) {
	req := &filer_pb.SubscribeMetadataRequest{PathPrefix: "/buckets/keep/"}
	sender := &recordingSender{}
	unsyncedEvents := int64(MaxUnsyncedEvents)
	fn := eachLogEntryFn(context.Background(), req, sender, func(dirPath string, eventNotification *filer_pb.EventNotification, tsNs int64, mutationTsNs int64) error {
		return nil
	}, &unsyncedEvents)

	data, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{
		Directory: "/buckets/other",
		TsNs:      99,
		EventNotification: &filer_pb.EventNotification{
			NewEntry: &filer_pb.Entry{Name: "x"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fn(&filer_pb.LogEntry{TsNs: 101, Data: data}); err != nil {
		t.Fatal(err)
	}
	if len(sender.sent) != 1 || sender.sent[0].TsNs != 101 {
		t.Fatalf("heartbeat ts = %+v, want stream position 101", sender.sent)
	}
}

func TestEachLogEntryFnPrefilterKeepsMovesIntoPrefix(t *testing.T) {
	req := &filer_pb.SubscribeMetadataRequest{PathPrefix: "/data/pvc-7/"}
	var delivered []string
	var unsyncedEvents int64
	fn := eachLogEntryFn(context.Background(), req, &recordingSender{}, func(dirPath string, eventNotification *filer_pb.EventNotification, tsNs int64, mutationTsNs int64) error {
		delivered = append(delivered, eventNotification.NewParentPath)
		return nil
	}, &unsyncedEvents)

	for i, target := range []string{"/data/pvc-7", "/data/pvc-1/sub"} {
		data, err := proto.Marshal(&filer_pb.SubscribeMetadataResponse{
			Directory: "/data/pvc-1",
			EventNotification: &filer_pb.EventNotification{
				OldEntry:      &filer_pb.Entry{Name: "a.log"},
				NewEntry:      &filer_pb.Entry{Name: "a.log"},
				NewParentPath: target,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		if _, err := fn(&filer_pb.LogEntry{TsNs: int64(i + 1), Data: data}); err != nil {
			t.Fatal(err)
		}
	}
	if len(delivered) != 1 || delivered[0] != "/data/pvc-7" {
		t.Fatalf("only the move into the prefix must reach the notification fn, got %v", delivered)
	}
}
