package broker

import (
	"bytes"
	"maps"
	"path"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

var topicTableRecords = path.Join(s3tables.TablesPath, testTableBucket, testTableNamespace)

func (tables *testTables) attributes(name string) map[string][]byte {
	return maps.Clone(tables.filer.Get(topicTableRecords, name).GetExtended())
}

func (tables *testTables) claim(name string) string {
	return string(tables.attributes(name)[s3tables.ExtendedKeyDeleting])
}

// topicTableChanges are the changes of a topic's table that write the record
// of table events, each with the table the topic names before and after.
var topicTableChanges = []struct {
	name          string
	before, after string
}{
	{"leaves", "events", ""},
	{"moves to another table", "events", "other"},
	{"takes it back", "", "events"},
}

// startTopicTableChange creates table events for a topic and returns the
// configure that changes the topic's table from before to after.
func startTopicTableChange(t *testing.T, b *MessageQueueBroker, before, after string) (change func() error) {
	t.Helper()
	configure := func(name string) error {
		request := &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: &mq_pb.TopicTable{}}
		if name != "" {
			request.Table = testTopicTable(t, name)
		}
		_, err := configureTopic(t, b, request)
		return err
	}
	for _, name := range []string{"events", before} {
		if err := configure(name); err != nil {
			t.Fatal(err)
		}
	}
	return func() error { return configure(after) }
}

// A delete or rename claims the table's record and finishes only if the
// record still is as it claimed it. A topic whose table changes meanwhile
// leaves the record alone and is told to try again.
func TestTopicTableChangeDuringRenameOrDelete(t *testing.T) {
	for _, change := range topicTableChanges {
		t.Run("rename/"+change.name, func(t *testing.T) {
			_, b := newBalancer(t, "127.0.0.1:18888")
			tables := withTableBucket(t, b)
			configure := startTopicTableChange(t, b, change.before, change.after)
			mark := string(tables.leftMark("events"))

			var changed bool
			var changeErr error
			tables.filer.OnUpdate = func(_, name string) {
				if name == "renamed" && tables.claim("events") == "rename" && !changed {
					changed = true
					changeErr = configure()
				}
			}
			err := tables.admin.Execute(t.Context(), tables.client, "RenameTable", &s3tables.RenameTableRequest{TableBucketARN: testTableBucketARN(t),
				SourceNamespace: []string{testTableNamespace}, SourceName: "events", DestNamespace: []string{testTableNamespace}, DestName: "renamed"}, nil, "")
			tables.filer.OnUpdate = nil

			if !changed {
				t.Fatal("precondition: the topic did not change its table under the claim")
			}
			if err != nil {
				t.Errorf("RenameTable: %v", err)
			}
			if status.Code(changeErr) != codes.Unavailable {
				t.Errorf("configure: %v, want Unavailable", changeErr)
			}
			for _, name := range []string{"events", "renamed"} {
				if claim := tables.claim(name); claim != "" {
					t.Errorf("%s stays claimed as %q", name, claim)
				}
			}
			if got := string(tables.leftMark("renamed")); got != mark {
				t.Errorf("the renamed table is marked %q, want %q as before", got, mark)
			}
		})
		t.Run("delete/"+change.name, func(t *testing.T) {
			_, b := newBalancer(t, "127.0.0.1:18888")
			tables := withTableBucket(t, b)
			configure := startTopicTableChange(t, b, change.before, change.after)

			var changeErr error
			tables.filer.BeforeDelete = func() {
				if claim := tables.claim("events"); !s3tables.IsDeleteClaim([]byte(claim)) {
					t.Errorf("precondition: the record is claimed as %q, want delete", claim)
				}
				changeErr = configure()
			}
			if err := tables.admin.Execute(t.Context(), tables.client, "DeleteTable", &s3tables.DeleteTableRequest{TableBucketARN: testTableBucketARN(t),
				Namespace: []string{testTableNamespace}, Name: "events"}, nil, ""); err != nil {
				t.Errorf("DeleteTable: %v", err)
			}
			if status.Code(changeErr) != codes.Unavailable {
				t.Errorf("configure: %v, want Unavailable", changeErr)
			}
			if left := tables.attributes("events"); len(left) != 0 {
				t.Errorf("the record is left behind, claimed as %q", tables.claim("events"))
			}
		})
	}
}

// A rename or delete that backed out lifts its claim, and the configure it
// turned away then goes through. Until it does the topic keeps its table,
// and a table it takes back stays marked, so no copier publishes to it.
func TestTopicTableChangeAfterTheClaimIsLifted(t *testing.T) {
	for _, change := range topicTableChanges {
		for _, claim := range []string{"rename", "delete"} {
			t.Run(claim+"/"+change.name, func(t *testing.T) {
				f, b := newBalancer(t, "127.0.0.1:18888")
				tables := withTableBucket(t, b)
				configure := startTopicTableChange(t, b, change.before, change.after)

				claimed := tables.attributes("events")
				claimed[s3tables.ExtendedKeyDeleting] = []byte(claim)
				tables.filer.Put(topicTableRecords, "events", maps.Clone(claimed))
				if err := configure(); status.Code(err) != codes.Unavailable {
					t.Errorf("configure under the claim: %v, want Unavailable", err)
				}
				if got := tables.attributes("events"); !maps.EqualFunc(got, claimed, func(a, b []byte) bool { return string(a) == string(b) }) {
					t.Errorf("the claimed record changed: %v, want %v", got, claimed)
				}
				if stored := f.topicConf(t).Table; !topictable.SameTable(stored, testTopicTable(t, "events")) {
					t.Errorf("the topic names %v under the claim, want events", stored)
				}

				delete(claimed, s3tables.ExtendedKeyDeleting)
				tables.filer.Put(topicTableRecords, "events", claimed)
				if err := configure(); err != nil {
					t.Fatalf("configure once the claim is lifted: %v", err)
				}
				if marked := tables.leftMark("events") != nil; marked != (change.after != "events") {
					t.Errorf("the table is marked as left = %v", marked)
				}
				if stored := f.topicConf(t).Table; change.after == "" && stored != nil ||
					change.after != "" && !topictable.SameTable(stored, testTopicTable(t, change.after)) {
					t.Errorf("the topic names %v, want %q", stored, change.after)
				}
			})
		}
	}
}

// failMove moves a topic off table events onto one that cannot be created, so
// the configure fails with events marked as left. marked runs once events is
// marked, and unmarking each time the configure then reads its record.
func failMove(t *testing.T, b *MessageQueueBroker, tables *testTables, marked, unmarking func()) {
	t.Helper()
	if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
		t.Fatal(err)
	}
	other := testTopicTable(t, "other")
	other.Namespace = "missing"
	var once sync.Once
	var failing atomic.Bool
	tables.filer.OnLookup = func(_, name string) {
		if name == "missing" && tables.leftMark("events") != nil {
			once.Do(func() {
				marked()
				failing.Store(true)
			})
		}
		if name == "events" && failing.Load() {
			unmarking()
		}
	}
	_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: other})
	if status.Code(err) != codes.FailedPrecondition {
		t.Errorf("configure: %v, want FailedPrecondition", err)
	}
	if !failing.Load() {
		t.Fatal("precondition: the configure did not mark the table")
	}
}

// A configure that fails after it marked the table its topic was leaving
// waits for a rename that claimed the table since, then takes the mark off:
// the topic stays on the table, and the mark would keep its copier away.
func TestFailedTopicTableChangeWaitsForARename(t *testing.T) {
	for _, tc := range []struct {
		name     string
		backsOut bool
	}{{"rename backs out", true}, {"rename goes through", false}} {
		t.Run(tc.name, func(t *testing.T) {
			f, b := newBalancer(t, "127.0.0.1:18888")
			tables := withTableBucket(t, b)
			configure := func(name string) error {
				_, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, name)})
				return err
			}

			claimed, refused, renamed := make(chan struct{}), make(chan struct{}), make(chan error, 1)
			var claimOnce, refuseOnce sync.Once
			release := func() { refuseOnce.Do(func() { close(refused) }) }
			tables.filer.OnUpdate = func(_, name string) {
				if name == "renamed" && tables.claim("events") == "rename" {
					claimOnce.Do(func() {
						if tc.backsOut {
							tables.filer.Put(topicTableRecords, "renamed", tables.attributes("events"))
						}
						close(claimed)
						<-refused
					})
				}
			}
			var reads atomic.Int32
			failMove(t, b, tables, func() {
				go func() {
					renamed <- tables.admin.Execute(t.Context(), tables.client, "RenameTable", &s3tables.RenameTableRequest{TableBucketARN: testTableBucketARN(t),
						SourceNamespace: []string{testTableNamespace}, SourceName: "events", DestNamespace: []string{testTableNamespace}, DestName: "renamed"}, nil, "")
				}()
				<-claimed
			}, func() {
				// the first read met the claim, so the rename may end
				if reads.Add(1) == 2 {
					release()
				}
			})
			release()
			if err := <-renamed; (err != nil) != tc.backsOut {
				t.Errorf("RenameTable: %v", err)
			}
			tables.filer.OnUpdate, tables.filer.OnLookup = nil, nil

			if stored := f.topicConf(t).Table; !topictable.SameTable(stored, testTopicTable(t, "events")) {
				t.Errorf("the topic names %v, want events", stored)
			}
			if claim := tables.claim("events"); claim != "" {
				t.Errorf("events stays claimed as %q", claim)
			}
			if mark := tables.leftMark("events"); mark != nil {
				t.Errorf("events stays marked as left: %q", mark)
			}
			if tc.backsOut {
				return
			}
			// the mark went to the new name, and goes once the topic names it
			if err := configure("renamed"); err != nil {
				t.Errorf("configure with the renamed table: %v", err)
			}
			if mark := tables.leftMark("renamed"); mark != nil {
				t.Errorf("the renamed table stays marked as left: %q", mark)
			}
		})
	}
}

// The wait for a claim nobody lifts ends, also while the filer stalls a read
// of the record, and leaves the claimed record alone. Naming the table again
// once the claim is lifted takes the mark off.
func TestFailedTopicTableChangeGivesUpOnAStuckClaim(t *testing.T) {
	saved := topicTableClaimWait
	topicTableClaimWait = 200 * time.Millisecond
	t.Cleanup(func() { topicTableClaimWait = saved })
	for _, tc := range []struct {
		name   string
		stalls bool
	}{{"filer answers", false}, {"filer stalls", true}} {
		t.Run(tc.name, func(t *testing.T) {
			_, b := newBalancer(t, "127.0.0.1:18888")
			tables := withTableBucket(t, b)
			answer := make(chan struct{})
			var claimed map[string][]byte
			var reads atomic.Int32
			var begin time.Time
			failMove(t, b, tables, func() {
				begin = time.Now()
				claimed = tables.attributes("events")
				claimed[s3tables.ExtendedKeyDeleting] = []byte("rename")
				tables.filer.Put(topicTableRecords, "events", maps.Clone(claimed))
			}, func() {
				// the first read met the claim, so this is one of the wait's
				if reads.Add(1) > 1 && tc.stalls {
					<-answer
				}
			})
			waited := time.Since(begin)
			close(answer)
			if waited > topicTableClaimWait+time.Second {
				t.Errorf("the configure waited %v for the claim, want it to give up after %v", waited, topicTableClaimWait)
			}
			if reads.Load() < 2 {
				t.Error("precondition: the configure did not wait for the claim")
			}
			if got := tables.attributes("events"); !maps.EqualFunc(got, claimed, bytes.Equal) {
				t.Errorf("the claimed record changed: %v, want %v", got, claimed)
			}

			delete(claimed, s3tables.ExtendedKeyDeleting)
			tables.filer.Put(topicTableRecords, "events", claimed)
			if _, err := configureTopic(t, b, &mq_pb.ConfigureTopicRequest{MessageRecordType: testRecordType, Table: testTopicTable(t, "events")}); err != nil {
				t.Fatalf("configure once the claim is lifted: %v", err)
			}
			if mark := tables.leftMark("events"); mark != nil {
				t.Errorf("events stays marked as left: %q", mark)
			}
		})
	}
}
