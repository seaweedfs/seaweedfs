package rowchannel

import (
	"context"
	"errors"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func (h *harness) tableEntry(t *testing.T) *filer_pb.Entry {
	t.Helper()
	entry := h.fs.Get(path.Dir(testTablePath), path.Base(testTablePath))
	if entry == nil {
		t.Fatal("no table entry")
	}
	return entry
}

func (h *harness) ingest(t *testing.T) s3tables.IngestState {
	t.Helper()
	record, err := ReadRecord(h.tableEntry(t))
	if err != nil {
		t.Fatal(err)
	}
	return record.Ingest
}

// commit advances the table's watermark through the channel's head, as the
// row-ingest worker's commit does.
func (h *harness) commit(t *testing.T) {
	t.Helper()
	head := h.state(t).Head
	err := s3tables.MutateCatalogEntry(context.Background(), h.fs.Client, testTablePath, nil, func(entry *filer_pb.Entry) error {
		record, err := ReadRecord(entry)
		if err != nil {
			return err
		}
		state := record.Ingest
		state.Watermark = s3tables.Watermark{Sequence: head.Sequence, Rows: head.Rows, Bytes: head.Bytes}
		data, err := state.Encode()
		if err != nil {
			return err
		}
		entry.Extended[s3tables.ExtendedKeyIngest] = data
		return nil
	})
	if err != nil {
		t.Fatalf("commit through %d: %v", head.Sequence, err)
	}
}

// A fence closes the channel at its epoch in a new generation: a request
// validated before can neither reserve nor publish, so the head it reports
// is final. The release reopens it at the epoch in another generation.
func TestFenceClosesAndReopensTheChannel(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1, 2)
	before := h.state(t)
	h.commit(t)

	hold, err := s3tables.CloseFence(ctx, h.fs.Client, testTablePath, "alice", false, time.Second)
	if err != nil {
		t.Fatalf("close: %v", err)
	}
	closed := h.state(t)
	if closed.State != StateClosed || closed.Epoch != 1 || closed.Generation != before.Generation+1 || hold.Head != 1 {
		t.Fatalf("closed channel %+v, head %d", closed, hold.Head)
	}
	if _, err := h.in.Admit(ctx, h.table, before.Generation, h.batch(t, 3)); !errors.Is(err, ErrClosed) {
		t.Fatalf("admit in the generation before the close: %v", err)
	}
	if _, err := h.in.Admit(ctx, h.table, closed.Generation, h.batch(t, 3)); !errors.Is(err, ErrClosed) {
		t.Fatalf("admit while closed: %v", err)
	}

	if err := s3tables.ReleaseFence(ctx, h.fs.Client, testTablePath, hold.State); err != nil {
		t.Fatalf("release: %v", err)
	}
	open := h.state(t)
	if open.State != StateOpen || open.Epoch != 1 || open.Generation != closed.Generation+1 {
		t.Fatalf("reopened channel %+v", open)
	}
	if fence := h.ingest(t).Fence; fence.State != s3tables.FenceOpen || fence.Epoch != 1 {
		t.Fatalf("catalog fence %+v", fence)
	}
	if ref := h.admit(t, 3); ref.Sequence != 2 {
		t.Fatalf("first batch after the release has sequence %d", ref.Sequence)
	}

	// a delayed close of epoch 1 cannot close the channel reopened at it
	if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, h.tableEntry(t), 1, false); !errors.Is(err, s3tables.ErrFenceLost) {
		t.Fatalf("delayed close: %v", err)
	}
	if h.state(t).State != StateOpen {
		t.Fatal("a delayed close closed the channel")
	}
}

// A request validated before the close and uploading across it cannot
// publish: its batch is deleted and the head the fence read stays the head.
func TestFenceRacingAnAdmission(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	generation := h.state(t).Generation
	var hold *s3tables.FenceHold
	h.blobs.setOnPut(func(string) error {
		var err error
		hold, err = s3tables.CloseFence(ctx, h.fs.Client, testTablePath, "alice", false, time.Second)
		return err
	})
	if _, err := h.in.Admit(ctx, h.table, generation, h.batch(t, 1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("admit across the close: %v", err)
	}
	h.blobs.setOnPut(nil)
	if hold == nil || hold.Head != 0 {
		t.Fatalf("hold %+v", hold)
	}
	s := h.state(t)
	if s.Admitted() || len(s.Reservations) != 0 || len(h.files(t, h.table.batchesDir())) != 0 {
		t.Fatalf("state %+v, batches %v", s, h.files(t, h.table.batchesDir()))
	}
	if err := s3tables.ReleaseFence(ctx, h.fs.Client, testTablePath, hold.State); err != nil {
		t.Fatal(err)
	}
}

// Disable waits for the admitted rows, then unmarks the table with its
// channel closed; enabling it again reopens the channel where it stopped.
func TestDisableDrainsAndEnableResumes(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)

	err := Disable(ctx, h.fs.Client, testTablePath, "operator", 200*time.Millisecond)
	if !errors.Is(err, s3tables.ErrRowsPending) {
		t.Fatalf("disable with rows pending: %v", err)
	}
	if mark := s3tables.TableLockName(h.tableEntry(t)); mark != h.table.LockName() {
		t.Fatalf("table mark %q after a refused disable", mark)
	}
	if s := h.state(t); s.State != StateOpen || s.Epoch != 1 {
		t.Fatalf("channel %+v after a refused disable", s)
	}

	go func() {
		time.Sleep(200 * time.Millisecond)
		h.commit(t)
	}()
	if err := Disable(ctx, h.fs.Client, testTablePath, "operator", 10*time.Second); err != nil {
		t.Fatalf("disable: %v", err)
	}
	if mark := s3tables.TableLockName(h.tableEntry(t)); mark != "" {
		t.Fatalf("table still marked %s", mark)
	}
	if fence := h.ingest(t).Fence; fence.State != s3tables.FenceOpen || fence.Epoch != 2 {
		t.Fatalf("fence %+v", fence)
	}
	closed := h.state(t)
	if closed.State != StateClosed || closed.Epoch != 2 {
		t.Fatalf("channel %+v after disable", closed)
	}
	status, err := ReadStatus(ctx, h.fs.Client, testTablePath)
	if err != nil || status.Enabled || status.PendingRows() != 0 || status.Channel == nil {
		t.Fatalf("status %+v: %v", status, err)
	}
	if err := Disable(ctx, h.fs.Client, testTablePath, "operator", time.Second); err != nil {
		t.Fatalf("disable a disabled table: %v", err)
	}

	tbl, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"})
	if err != nil || tbl != h.table {
		t.Fatalf("enable again: %v %+v", err, tbl)
	}
	open := h.state(t)
	if open.State != StateOpen || open.Epoch != 2 || open.Generation <= closed.Generation {
		t.Fatalf("channel %+v after enabling again", open)
	}
	if ref := h.admit(t, 2); ref.Sequence != 2 {
		t.Fatalf("sequence %d after enabling again", ref.Sequence)
	}
}

// A filer that does not report enforcing the lock-required mark refuses
// the enable.
func TestEnableRefusesAnOlderFiler(t *testing.T) {
	h := newBareHarness(t)
	h.fs.OlderRelease = true
	_, err := Enable(context.Background(), h.fs.Client, testTablePath, EnableOptions{Replication: "001"})
	if !errors.Is(err, ErrLocksUnchecked) {
		t.Fatalf("enable: %v", err)
	}
	if mark := s3tables.TableLockName(h.tableEntry(t)); mark != "" {
		t.Fatalf("table marked %s", mark)
	}
	if _, _, err := readChannel(context.Background(), h.fs.Client, Table{Owner: testOwner, TableUUID: "x", Incarnation: "y"}); !errors.Is(err, ErrNotEnabled) {
		t.Fatalf("read channel: %v", err)
	}
}

// Discarding a deleted table's channel closes it as deleting and removes
// its ingest root with every batch.
func TestDiscardRemovesTheIngestRoot(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)
	entry := h.tableEntry(t)
	if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, entry, 1, true); err != nil {
		t.Fatal(err)
	}
	if s := h.state(t); s.State != StateDeleting {
		t.Fatalf("channel %+v", s)
	}
	if err := (fenceChannels{}).Discard(ctx, h.fs.Client, entry); err != nil {
		t.Fatalf("discard: %v", err)
	}
	if _, _, err := h.in.Read(ctx, h.table); !errors.Is(err, ErrNotEnabled) {
		t.Fatalf("read discarded channel: %v", err)
	}
	if files := h.files(t, h.table.batchesDir()); len(files) != 0 {
		t.Fatalf("batches left: %v", files)
	}
	if e := h.fs.Get(path.Dir(h.table.Root()), path.Base(h.table.Root())); e != nil {
		t.Fatalf("ingest root left: %+v", e)
	}
}
