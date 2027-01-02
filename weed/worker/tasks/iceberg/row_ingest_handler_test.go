package iceberg

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/plugin_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// The run reconciles the channel before it commits: it pages a ring the
// admissions could not page, revokes an overdue reservation whose gateway
// died after its upload and deletes that upload, then commits the batches
// read through the pages and the ring.
func TestRowIngestReconcilesTheChannel(t *testing.T) {
	f := newRowIngestFixtureWith(t, riSchema(), *iceberg.UnpartitionedSpec, rowchannel.Limits{RingCapacity: 6, ReservationTimeout: 1})
	pages := f.table.Root() + "/pages"
	batches := f.table.Root() + "/batches"
	var mu sync.Mutex
	failing, dying := false, false
	f.onCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case req.Directory == pages:
			return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_STORE_NOT_SHARED, Error: "paging fails"}, nil
		case failing && req.Directory == batches:
			dying = true
		case dying && req.Directory == f.table.Root():
			return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_STORE_NOT_SHARED, Error: "gateway died"}, nil
		}
		return nil, nil
	})
	f.admit(t, 1)

	// the gateway dies after its upload: the reservation stays
	meta := f.metadata(t).Metadata
	v, err := rowingest.NewValidator(meta.CurrentSchema())
	if err != nil {
		t.Fatal(err)
	}
	b, err := v.Decode(rowingest.FormatJSON, []byte("{\"id\":100}\n"))
	if err != nil {
		t.Fatal(err)
	}
	defer b.Release()
	mu.Lock()
	failing = true
	mu.Unlock()
	if _, err := f.in.Admit(context.Background(), f.table, 1, rowchannel.Batch{Schema: meta.CurrentSchema(), Spec: meta.PartitionSpec(), Record: b.Record, PayloadBytes: b.Bytes}); err == nil {
		t.Fatal("the admission whose gateway died succeeded")
	}
	mu.Lock()
	failing, dying = false, false
	mu.Unlock()
	f.admit(t, 2)
	f.admit(t, 3)
	f.admit(t, 4)
	state, _, err := f.in.Read(context.Background(), f.table)
	if err != nil || len(state.Reservations) != 1 || len(state.Ring) != 4 || state.PagedThrough != 0 {
		t.Fatalf("channel before the run %+v %v", state, err)
	}
	if left := f.batchFiles(); len(left) != 5 {
		t.Fatalf("batch files %v", left)
	}
	f.onCreate(nil)
	time.Sleep(1100 * time.Millisecond)
	due, errs := scanRowIngestTables(context.Background(), f.fs.Client, time.Now(), rowIngestDueAge)
	if len(errs) != 0 || len(due) != 1 || !strings.Contains(due[0].reason, "ring holds 4 of 6") {
		t.Fatalf("due %+v errors %v", due, errs)
	}

	result := f.mustRun(t)
	if !result.committed || result.last != 4 {
		t.Fatalf("run %+v", result)
	}
	state, _, err = f.in.Read(context.Background(), f.table)
	if err != nil || len(state.Reservations) != 0 || state.PagedThrough == 0 {
		t.Fatalf("channel after the run %+v %v", state, err)
	}
	f.requireCommitted(t, idRange(1, 4))
	if pageFiles := f.names(pages); len(pageFiles) != 0 {
		t.Fatalf("pages the watermark covers are left: %v", pageFiles)
	}
}

// Detection proposes a table with pending rows once its oldest batch is a
// minute old, and not one whose rows are all committed.
func TestRowIngestDetection(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	now := time.Now()
	ctx := context.Background()
	if due, errs := scanRowIngestTables(ctx, f.fs.Client, now, rowIngestDueAge); len(due) != 0 || len(errs) != 0 {
		t.Fatalf("due %+v errors %v with nothing admitted", due, errs)
	}
	f.admit(t, 1)
	if due, _ := scanRowIngestTables(ctx, f.fs.Client, now, rowIngestDueAge); len(due) != 0 {
		t.Fatalf("due %+v with a fresh batch", due)
	}
	due, errs := scanRowIngestTables(ctx, f.fs.Client, now.Add(rowIngestDueAge+time.Second), rowIngestDueAge)
	if len(errs) != 0 || len(due) != 1 || due[0].bucket != riBucket || due[0].namespace != "ns" || due[0].name != "t" || due[0].table != f.table {
		t.Fatalf("due %+v errors %v", due, errs)
	}
	// a shorter due age makes it due sooner
	if due, _ := scanRowIngestTables(ctx, f.fs.Client, now.Add(11*time.Second), rowIngestDueAge); len(due) != 0 {
		t.Fatalf("due %+v after 11s at the default due age", due)
	}
	if due, _ := scanRowIngestTables(ctx, f.fs.Client, now.Add(11*time.Second), 10*time.Second); len(due) != 1 {
		t.Fatalf("due %+v after 11s at a 10s due age", due)
	}
	f.mustRun(t)
	if due, _ := scanRowIngestTables(ctx, f.fs.Client, now.Add(time.Hour), rowIngestDueAge); len(due) != 0 {
		t.Fatalf("due %+v after the commit", due)
	}
}

// The due age comes from the worker config, a minute when unset.
func TestRowIngestDueAgeConfig(t *testing.T) {
	descriptor := NewRowIngestHandler(nil).Descriptor()
	for _, defaults := range []map[string]*plugin_pb.ConfigValue{descriptor.WorkerDefaultValues, descriptor.WorkerConfigForm.DefaultValues} {
		if got := rowIngestDueAgeConfig(defaults); got != time.Minute {
			t.Fatalf("default due age %s", got)
		}
	}
	for value, want := range map[int64]time.Duration{10: 10 * time.Second, 0: 0, -1: time.Minute} {
		values := map[string]*plugin_pb.ConfigValue{"due_age_seconds": {Kind: &plugin_pb.ConfigValue_Int64Value{Int64Value: value}}}
		if got := rowIngestDueAgeConfig(values); got != want {
			t.Fatalf("due_age_seconds %d: %s, want %s", value, got, want)
		}
	}
	if got := rowIngestDueAgeConfig(nil); got != time.Minute {
		t.Fatalf("unset due age %s", got)
	}
}

// The job commits a table's rows end to end through its handler.
func TestRowIngestJob(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1, 2)
	f.admit(t, 3)
	host, port, _ := strings.Cut(f.fs.Address, ":")
	var grpcPort int
	fmt.Sscan(port, &grpcPort)
	address := pb.NewServerAddressWithGrpcPort(host+":"+port, grpcPort)
	handler := NewRowIngestHandler(grpc.WithTransportCredentials(insecure.NewCredentials()))
	sender := &recordingExecutionSender{}
	err := handler.Execute(context.Background(), &plugin_pb.ExecuteJobRequest{Job: &plugin_pb.JobSpec{JobId: "j1", JobType: rowIngestJobType, Parameters: map[string]*plugin_pb.ConfigValue{
		"table_bucket":    stringValue(riBucket),
		"table_namespace": stringValue("ns"),
		"table_name":      stringValue("t"),
		"table_uuid":      stringValue(f.table.TableUUID),
		"incarnation":     stringValue(f.table.Incarnation),
		"filer_address":   stringValue(string(address)),
	}}}, sender)
	if err != nil {
		t.Fatal(err)
	}
	if sender.completed == nil || !sender.completed.Success || sender.completed.Result.OutputValues["rows_committed"].GetInt64Value() != 3 {
		t.Fatalf("job completed %+v", sender.completed)
	}
	f.requireCommitted(t, idRange(1, 3))
}

// A run that died between its commit and its trim leaves the committed
// batches; detection proposes the table though nothing new is pending, and
// the run deletes them without committing again.
func TestRowIngestDetectsUntrimmedBatches(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1, 2)
	f.admit(t, 3)
	batches := f.table.Root() + "/batches"
	f.onDelete(func(dir, name string) string {
		if dir == batches {
			return "worker died"
		}
		return ""
	})
	result, err := f.run(t)
	f.onDelete(nil)
	if err == nil || result == nil || !result.committed || len(f.batchFiles()) != 2 {
		t.Fatalf("run %+v %v batches %v, want a commit and no trim", result, err, f.batchFiles())
	}

	due, errs := scanRowIngestTables(context.Background(), f.fs.Client, time.Now(), rowIngestDueAge)
	if len(errs) != 0 || len(due) != 1 || !strings.Contains(due[0].reason, "not deleted") {
		t.Fatalf("due %+v errors %v", due, errs)
	}
	if result := f.mustRun(t); result.committed {
		t.Fatalf("the trimming run committed again: %+v", result)
	}
	f.requireCommitted(t, idRange(1, 3))
	if n := len(f.snapshots(t)); n != 1 {
		t.Fatalf("%d snapshots", n)
	}
	if due, errs := scanRowIngestTables(context.Background(), f.fs.Client, time.Now(), rowIngestDueAge); len(due) != 0 || len(errs) != 0 {
		t.Fatalf("due %+v errors %v after the trim", due, errs)
	}
}
