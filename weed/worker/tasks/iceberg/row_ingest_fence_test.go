package iceberg

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
)

// evolve moves the table to schema 1, which adds the optional column note,
// in the write that publishes hold's change.
func (f *rowIngestFixture) evolve(t *testing.T, hold *s3tables.FenceHold) *iceberg.Schema {
	t.Helper()
	state := f.metadata(t)
	builder, err := table.MetadataBuilderFromBase(state.Metadata, absoluteIcebergPath(riBucket, state.DataPath, "metadata", state.MetadataFileName))
	if err != nil {
		t.Fatal(err)
	}
	evolved := iceberg.NewSchema(1, append(state.Metadata.CurrentSchema().Fields(),
		iceberg.NestedField{ID: 3, Name: "note", Type: iceberg.PrimitiveTypes.String})...)
	if err := builder.AddSchema(evolved); err != nil {
		t.Fatal(err)
	}
	if err := builder.SetCurrentSchemaID(1); err != nil {
		t.Fatal(err)
	}
	meta, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	version := extractMetadataVersion(state.MetadataFileName)
	location := absoluteIcebergPath(riBucket, state.DataPath, "metadata", fmt.Sprintf("v%d.metadata.json", version+1))
	err = s3tables.MutateCatalogEntry(context.Background(), f.fs.Client, riCatalogPath, nil, func(entry *filer_pb.Entry) error {
		if err := hold.Publish(entry.Extended); err != nil {
			return err
		}
		return setTableMetadata(entry, version, full, location)
	})
	if err != nil {
		t.Fatalf("publish the schema change: %v", err)
	}
	return evolved
}

func (f *rowIngestFixture) channel(t *testing.T) *rowchannel.State {
	t.Helper()
	state, _, err := f.in.Read(context.Background(), f.table)
	if err != nil {
		t.Fatal(err)
	}
	return state
}

// A schema change waits for the worker to commit what was admitted before
// it: the worker commits under the closing fence, the change lands with the
// fence releasing, and rows admitted after the reopen commit under the new
// schema. No batch is committed under a schema it was not validated
// against, and none is lost.
func TestRowIngestDrainsAClosingFence(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	ctx := context.Background()
	f.admit(t, 1, 2)
	f.admit(t, 3)
	generation := f.channel(t).Generation

	type closed struct {
		hold *s3tables.FenceHold
		err  error
	}
	done := make(chan closed, 1)
	go func() {
		hold, err := s3tables.CloseFence(ctx, f.fs.Client, riCatalogPath, s3tables.IngestState{}, "alice", false, 30*time.Second)
		done <- closed{hold, err}
	}()
	deadline := time.Now().Add(10 * time.Second)
	for f.ingest(t).Fence.State != s3tables.FenceClosing || f.channel(t).State != rowchannel.StateClosed {
		if time.Now().After(deadline) {
			t.Fatal("the fence did not close")
		}
		time.Sleep(10 * time.Millisecond)
	}
	if _, err := f.in.Admit(ctx, f.table, generation, f.batchOf(t, f.metadata(t).Metadata.CurrentSchema(), 4)); !errors.Is(err, rowchannel.ErrClosed) {
		t.Fatalf("admit behind the closing fence: %v", err)
	}
	if result := f.mustRun(t); !result.committed || result.last != 2 {
		t.Fatalf("run under the closing fence: %+v", result)
	}
	got := <-done
	if got.err != nil || got.hold.Head != 2 {
		t.Fatalf("close: %+v %v", got.hold, got.err)
	}

	evolved := f.evolve(t, got.hold)
	if err := s3tables.ReleaseFence(ctx, f.fs.Client, riCatalogPath, got.hold.State); err != nil {
		t.Fatal(err)
	}
	if fence := f.ingest(t).Fence; fence.State != s3tables.FenceOpen || fence.Epoch != 1 {
		t.Fatalf("fence %+v", fence)
	}
	f.admitAs(t, evolved, *iceberg.UnpartitionedSpec, 4, 5)
	if result := f.mustRun(t); !result.committed || result.first != 3 || result.last != 3 {
		t.Fatalf("run after the change: %+v", result)
	}
	f.requireCommitted(t, idRange(1, 5))
	// each snapshot is written under the schema its batches were validated against
	snapshots := f.snapshots(t)
	if len(snapshots) != 2 {
		t.Fatalf("snapshots %+v", snapshots)
	}
	for _, snapshot := range snapshots {
		if want := int(snapshot.SequenceNumber) - 1; *snapshot.SchemaID != want {
			t.Fatalf("snapshot %d has schema %d, want %d", snapshot.SequenceNumber, *snapshot.SchemaID, want)
		}
	}
}

// A commit reaching a releasing fence, whose external change its rows were
// not validated against, is refused and publishes nothing.
func TestRowIngestRefusesAReleasingFence(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	entry := f.fs.Get(riCatalogDir, "t")
	record, err := rowchannel.ReadRecord(entry)
	if err != nil {
		t.Fatal(err)
	}
	for _, fence := range []s3tables.Fence{{State: s3tables.FenceOpen}, {State: s3tables.FenceClosing, Epoch: 1}, {State: s3tables.FenceReleasing, Epoch: 1}} {
		state := record.Ingest
		state.Fence = fence
		data, err := state.Encode()
		if err != nil {
			t.Fatal(err)
		}
		probe := &filer_pb.Entry{Extended: map[string][]byte{}}
		for k, v := range entry.Extended {
			probe.Extended[k] = v
		}
		probe.Extended[s3tables.ExtendedKeyIngest] = data
		err = advanceWatermark(probe, f.table, s3tables.Watermark{}, s3tables.Watermark{Sequence: 1, Rows: 1, Bytes: 1})
		if refused := errors.Is(err, errRowIngestFenceReleasing); refused != (fence.State == s3tables.FenceReleasing) || !refused && err != nil {
			t.Fatalf("fence %+v: %v", fence, err)
		}
	}
}

// A holder that died after publishing left the fence releasing; the
// worker finishes the release before it commits.
func TestRowIngestFinishesAnAbandonedRelease(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	ctx := context.Background()
	hold, err := s3tables.CloseFence(ctx, f.fs.Client, riCatalogPath, s3tables.IngestState{}, "alice", false, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s3tables.MutateCatalogEntry(ctx, f.fs.Client, riCatalogPath, nil, func(entry *filer_pb.Entry) error {
		return hold.Publish(entry.Extended)
	}); err != nil {
		t.Fatal(err)
	}
	due, err := rowIngestDueReason(ctx, f.in, f.record(t), time.Now(), rowIngestDueAge)
	if err != nil || due == "" {
		t.Fatalf("detection of a releasing fence: %q %v", due, err)
	}
	f.mustRun(t)
	if fence := f.ingest(t).Fence; fence.State != s3tables.FenceOpen || fence.Epoch != 1 {
		t.Fatalf("fence %+v", fence)
	}
	if s := f.channel(t); s.State != rowchannel.StateOpen || s.Epoch != 1 {
		t.Fatalf("channel %+v", s)
	}
	f.admit(t, 1)
	f.mustRun(t)
	f.requireCommitted(t, idRange(1, 1))
}

// A closing fence with rows pending makes the table due at once.
func TestRowIngestDetectsAClosingFenceWithRowsPending(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	ctx := context.Background()
	f.admit(t, 1)
	if due, err := rowIngestDueReason(ctx, f.in, f.record(t), time.Now(), rowIngestDueAge); err != nil || due != "" {
		t.Fatalf("a fresh small batch is due: %q %v", due, err)
	}
	go s3tables.CloseFence(ctx, f.fs.Client, riCatalogPath, s3tables.IngestState{}, "alice", false, 5*time.Second)
	deadline := time.Now().Add(5 * time.Second)
	for {
		due, err := rowIngestDueReason(ctx, f.in, f.record(t), time.Now(), rowIngestDueAge)
		if err != nil {
			t.Fatal(err)
		}
		if due != "" {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("a closing fence with rows pending is not due")
		}
		time.Sleep(10 * time.Millisecond)
	}
	f.mustRun(t)
	f.requireCommitted(t, idRange(1, 1))
}

// The worker leaves a channel its table's delete closed: the delete
// discards its rows.
func TestRowIngestSkipsADeletingChannel(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	f.admit(t, 1)
	if _, err := s3tables.CloseFence(context.Background(), f.fs.Client, riCatalogPath, s3tables.IngestState{}, "alice", true, 0); err != nil {
		t.Fatal(err)
	}
	if result := f.mustRun(t); result.committed {
		t.Fatalf("committed into a table being deleted: %+v", result)
	}
	if f.ingest(t).Watermark.Sequence != 0 || len(f.snapshots(t)) != 0 {
		t.Fatal("rows landed")
	}
}

// A table deleted and created again under the name is a new incarnation
// with a lock, channel and root of its own; the old incarnation's batches
// never land in it.
func TestRowIngestOldIncarnationNeverLandsInARecreatedTable(t *testing.T) {
	f := newRowIngestFixture(t, *iceberg.UnpartitionedSpec)
	ctx := context.Background()
	f.admit(t, 1, 2)
	old := f.table

	// delete and create again: the record goes, with its attribute and mark
	entry := f.fs.Get(riCatalogDir, "t")
	f.fs.Put(riCatalogDir, "t", map[string][]byte{
		s3tables.ExtendedKeyMetadata:        entry.Extended[s3tables.ExtendedKeyMetadata],
		s3tables.ExtendedKeyEntryType:       entry.Extended[s3tables.ExtendedKeyEntryType],
		s3tables.ExtendedKeyMetadataVersion: entry.Extended[s3tables.ExtendedKeyMetadataVersion],
	})
	if _, err := f.runner("worker").run(ctx, riBucket, riTablePath, &old); !errors.Is(err, errRowIngestNotEnabled) {
		t.Fatalf("run for the old incarnation: %v", err)
	}
	fresh, err := rowchannel.Enable(ctx, f.fs.Client, riCatalogPath, rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatal(err)
	}
	if fresh.Incarnation == old.Incarnation || fresh.LockName() == old.LockName() || fresh.Root() == old.Root() {
		t.Fatalf("recreated table %+v shares the old incarnation %+v", fresh, old)
	}
	f.table = fresh
	f.admit(t, 10)
	if _, err := f.runner("worker").run(ctx, riBucket, riTablePath, &old); !errors.Is(err, errRowIngestNotEnabled) {
		t.Fatalf("run for the old incarnation: %v", err)
	}
	f.mustRun(t)
	f.requireCommitted(t, []int64{10})
	if err := advanceWatermark(f.fs.Get(riCatalogDir, "t"), old, f.ingest(t).Watermark, s3tables.Watermark{Sequence: 99, Rows: 99, Bytes: 99}); !errors.Is(err, errRowIngestNotEnabled) {
		t.Fatalf("an old incarnation's commit: %v", err)
	}
}

func (f *rowIngestFixture) record(t *testing.T) *rowchannel.Record {
	t.Helper()
	record, err := rowchannel.ReadRecord(f.fs.Get(riCatalogDir, "t"))
	if err != nil {
		t.Fatal(err)
	}
	return record
}

func (f *rowIngestFixture) batchOf(t *testing.T, schema *iceberg.Schema, ids ...int) rowchannel.Batch {
	t.Helper()
	b := f.validated(t, schema, ids...)
	t.Cleanup(b.Release)
	return rowchannel.Batch{Schema: schema, Spec: *iceberg.UnpartitionedSpec, Record: b.Record, PayloadBytes: b.Bytes}
}
