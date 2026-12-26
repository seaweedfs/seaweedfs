package rowchannel

import (
	"context"
	"errors"
	"path"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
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

	hold, err := s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", false, time.Second)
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
	if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, testTablePath, h.tableEntry(t), 1, false); !errors.Is(err, s3tables.ErrFenceLost) {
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
		hold, err = s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", false, time.Second)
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

// beforeConfig runs once before the first GetFilerConfiguration, which
// Enable sends between reading the table and taking its lock.
type beforeConfig struct {
	filer_pb.SeaweedFilerClient
	once *sync.Once
	fn   func()
}

func (c beforeConfig) GetFilerConfiguration(ctx context.Context, in *filer_pb.GetFilerConfigurationRequest, opts ...grpc.CallOption) (*filer_pb.GetFilerConfigurationResponse, error) {
	c.once.Do(c.fn)
	return c.SeaweedFilerClient.GetFilerConfiguration(ctx, in, opts...)
}

// An enable that read the table disabled, overtaken before it took the
// lock by enables and a disable that moved the epoch, keeps the channel at
// the table's epoch.
func TestEnableOvertakenBeforeItsLock(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	if err := Disable(ctx, h.fs.Client, testTablePath, "operator", time.Second); err != nil {
		t.Fatalf("disable: %v", err)
	}
	client := beforeConfig{SeaweedFilerClient: h.fs.Client, once: &sync.Once{}, fn: func() {
		if _, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"}); err != nil {
			t.Errorf("competing enable: %v", err)
		}
		if err := Disable(ctx, h.fs.Client, testTablePath, "operator", time.Second); err != nil {
			t.Errorf("competing disable: %v", err)
		}
		if _, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"}); err != nil {
			t.Errorf("second competing enable: %v", err)
		}
	}}
	if _, err := Enable(ctx, client, testTablePath, EnableOptions{Replication: "001"}); err != nil {
		t.Fatalf("overtaken enable: %v", err)
	}
	fence := h.ingest(t).Fence
	if s := h.state(t); s.State != StateOpen || s.Epoch != fence.Epoch {
		t.Fatalf("channel %+v, table fence %+v", s, fence)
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
	if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, testTablePath, entry, 1, true); err != nil {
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

// An upload that outlasts a discard's wait recreates its batch after the
// discard removed the ingest root; its failed publication deletes it.
func TestUploadOutlastingADiscardDeletesItsBatch(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)
	saved := discardWait
	discardWait = 0
	t.Cleanup(func() { discardWait = saved })
	generation := h.state(t).Generation
	entry := h.tableEntry(t)
	h.blobs.setOnPut(func(string) error {
		h.blobs.setOnPut(nil)
		if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, testTablePath, entry, 1, true); err != nil {
			return err
		}
		return (fenceChannels{}).Discard(ctx, h.fs.Client, entry)
	})
	if _, err := h.in.Admit(ctx, h.table, generation, h.batch(t, 2)); !errors.Is(err, ErrNotEnabled) {
		t.Fatalf("admit across a discard: %v", err)
	}
	if files := h.files(t, h.table.batchesDir()); len(files) != 0 {
		t.Fatalf("batches left: %v", files)
	}
}

// lookupHookClient runs after on the outcome of every lookup.
type lookupHookClient struct {
	filer_pb.SeaweedFilerClient
	after func(req *filer_pb.LookupDirectoryEntryRequest, err error)
}

func (c lookupHookClient) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, opts ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.LookupDirectoryEntry(ctx, req, opts...)
	c.after(req, err)
	return resp, err
}

// A request cancelled once its publication found the channel discarded
// still deletes its batch.
func TestCancelledAdmitDeletesTheBatchOfADiscardedChannel(t *testing.T) {
	h := newHarness(t, Limits{})
	h.admit(t, 1)
	saved := discardWait
	discardWait = 0
	t.Cleanup(func() { discardWait = saved })
	generation := h.state(t).Generation
	entry := h.tableEntry(t)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var discarded atomic.Bool
	h.in.filer = testFiler{lookupHookClient{h.fs.Client, func(req *filer_pb.LookupDirectoryEntryRequest, err error) {
		if discarded.Load() && req.Directory == h.table.Root() && req.Name == channelName && err != nil {
			cancel()
		}
	}}}
	h.blobs.setOnPut(func(string) error {
		h.blobs.setOnPut(nil)
		if _, err := (fenceChannels{}).Close(context.Background(), h.fs.Client, testTablePath, entry, 1, true); err != nil {
			return err
		}
		discarded.Store(true)
		return (fenceChannels{}).Discard(context.Background(), h.fs.Client, entry)
	})
	if _, err := h.in.Admit(ctx, h.table, generation, h.batch(t, 2)); !errors.Is(err, ErrNotEnabled) {
		t.Fatalf("admit across a discard: %v", err)
	}
	if files := h.files(t, h.table.batchesDir()); len(files) != 0 {
		t.Fatalf("batches left: %v", files)
	}
}

// A batch linked after a discard removed its channel, with the reply lost,
// is deleted: no publication can name it.
func TestLostUploadReplyAfterADiscardDeletesItsBatch(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)
	saved := discardWait
	discardWait = 0
	t.Cleanup(func() { discardWait = saved })
	generation := h.state(t).Generation
	entry := h.tableEntry(t)
	h.blobs.setOnPut(func(string) error {
		h.blobs.setOnPut(nil)
		if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, testTablePath, entry, 1, true); err != nil {
			return err
		}
		return (fenceChannels{}).Discard(ctx, h.fs.Client, entry)
	})
	h.fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, _ *filer_pb.CreateEntryResponse) error {
		if req.Directory == h.table.batchesDir() {
			return errors.New("reply lost")
		}
		return nil
	})
	t.Cleanup(func() { h.fs.AfterCreate(nil) })
	if _, err := h.in.Admit(ctx, h.table, generation, h.batch(t, 2)); err == nil {
		t.Fatal("admit with its upload reply lost succeeded")
	}
	if files := h.files(t, h.table.batchesDir()); len(files) != 0 {
		t.Fatalf("batches left: %v", files)
	}
}

// A page written after a discard removed its channel is deleted: no state
// can name it.
func TestPageWrittenAfterADiscardIsDeleted(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 4})
	ctx := context.Background()
	h.admit(t, 1)
	h.admit(t, 2)
	saved := discardWait
	discardWait = 0
	t.Cleanup(func() { discardWait = saved })
	entry := h.tableEntry(t)
	var discarded atomic.Bool
	h.blobs.setOnPut(func(fullPath string) error {
		if path.Dir(fullPath) != h.table.pagesDir() {
			return nil
		}
		h.blobs.setOnPut(nil)
		if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, testTablePath, entry, 1, true); err != nil {
			return err
		}
		discarded.Store(true)
		return (fenceChannels{}).Discard(ctx, h.fs.Client, entry)
	})
	h.admit(t, 3)
	if !discarded.Load() {
		t.Fatal("the third batch did not page the ring")
	}
	if files := h.files(t, h.table.pagesDir()); len(files) != 0 {
		t.Fatalf("pages left: %v", files)
	}
}

// A discard removes the pages a trim kept before the channel entry, so a
// discard cut short after it leaves no ingest root without a channel.
func TestDiscardRemovesTrimmedPagesFirst(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 4})
	ctx := context.Background()
	for i := 1; i <= 8; i++ {
		h.admit(t, i)
	}
	if err := h.in.Trim(ctx, h.table, 5); err != nil {
		t.Fatal(err)
	}
	if len(h.files(t, h.table.trimmedDir())) == 0 {
		t.Fatal("the trim kept no page")
	}
	entry := h.tableEntry(t)
	if _, err := (fenceChannels{}).Close(ctx, h.fs.Client, testTablePath, entry, 1, true); err != nil {
		t.Fatal(err)
	}
	var trimmedLeft []string
	h.fs.RejectDelete = func(dir, name string) string {
		if dir == h.table.Root() && name == channelName {
			trimmedLeft = h.files(t, h.table.trimmedDir())
		}
		return ""
	}
	if err := (fenceChannels{}).Discard(ctx, h.fs.Client, entry); err != nil {
		t.Fatalf("discard: %v", err)
	}
	if len(trimmedLeft) != 0 {
		t.Fatalf("trimmed pages left when the channel went: %v", trimmedLeft)
	}
	if e := h.fs.Get(path.Dir(h.table.Root()), path.Base(h.table.Root())); e != nil {
		t.Fatalf("ingest root left: %+v", e)
	}
}

// putParents makes the parents of tbl's channel entry, as the filer does and
// MemFiler does not.
func (h *harness) putParents(tbl Table) {
	for dir := tbl.Root(); dir != IngestRoot; dir = path.Dir(dir) {
		if h.fs.Get(path.Dir(dir), path.Base(dir)) == nil {
			h.fs.Put(path.Dir(dir), path.Base(dir), nil)
		}
	}
}

// sweepFinds reports whether DeletedChannels lists the harness's channel.
func (h *harness) sweepFinds(t *testing.T) bool {
	t.Helper()
	h.putParents(h.table)
	found, err := DeletedChannels(context.Background(), h.fs.Client)
	if err != nil {
		t.Fatalf("deleted channels: %v", err)
	}
	return slices.Contains(found, h.table)
}

// A delete that removed the catalog record and stopped before its discard
// left the channel deleting; the sweep finishes the discard.
func TestSweepDiscardsTheChannelOfADeletedTable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		delete func(t *testing.T, h *harness)
	}{
		{"record gone", func(t *testing.T, h *harness) {
			h.fs.Put(path.Dir(testTablePath), path.Base(testTablePath), nil)
			if err := filer_pb.DoRemove(context.Background(), h.fs.Client, path.Dir(testTablePath), path.Base(testTablePath), true, true, true, false, nil); err != nil {
				t.Fatal(err)
			}
		}},
		{"record cleared, data kept", func(t *testing.T, h *harness) {
			h.fs.Put(path.Dir(testTablePath), path.Base(testTablePath), map[string][]byte{
				filer_pb.ExtLockRequiredKey: []byte(h.table.LockName()),
			})
		}},
		{"table created again", func(t *testing.T, h *harness) {
			putTable(t, h.fs)
		}},
		{"view created at the name", func(t *testing.T, h *harness) {
			h.fs.Put(path.Dir(testTablePath), path.Base(testTablePath), map[string][]byte{
				s3tables.ExtendedKeyMetadata:  []byte(`{}`),
				s3tables.ExtendedKeyEntryType: []byte(s3tables.EntryTypeView),
			})
		}},
		{"table created again and enabled", func(t *testing.T, h *harness) {
			putTable(t, h.fs)
			fresh, err := Enable(context.Background(), h.fs.Client, testTablePath, EnableOptions{Replication: "001"})
			if err != nil || fresh == h.table {
				t.Fatalf("enable the new table: %+v %v", fresh, err)
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			h := newHarness(t, Limits{})
			ctx := context.Background()
			h.admit(t, 1)
			h.admit(t, 2)
			if _, err := s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", true, 0); err != nil {
				t.Fatal(err)
			}
			// the delete runs: the record is still there
			if h.sweepFinds(t) {
				t.Fatal("the sweep found the channel of a table being deleted")
			}
			if discarded, err := SweepDeleted(ctx, h.fs.Client, h.table); discarded || err != nil {
				t.Fatalf("sweep while the record is there: %v %v", discarded, err)
			}
			// it removes the record and stops
			tc.delete(t, h)
			if !h.sweepFinds(t) {
				t.Fatal("the sweep did not find the channel of a deleted table")
			}
			if discarded, err := SweepDeleted(ctx, h.fs.Client, h.table); !discarded || err != nil {
				t.Fatalf("sweep: %v %v", discarded, err)
			}
			if e := h.fs.Get(path.Dir(h.table.Root()), path.Base(h.table.Root())); e != nil {
				t.Fatalf("ingest root left: %+v", e)
			}
			if discarded, err := SweepDeleted(ctx, h.fs.Client, h.table); discarded || err != nil {
				t.Fatalf("sweep again: %v %v", discarded, err)
			}
		})
	}
}

// A channel the sweep cannot read is reported, and the channels of deleted
// tables listed after it are still found.
func TestSweepPassesOverAChannelItCannotRead(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)
	if _, err := s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", true, 0); err != nil {
		t.Fatal(err)
	}
	h.fs.Put(path.Dir(testTablePath), path.Base(testTablePath), nil)
	if err := filer_pb.DoRemove(ctx, h.fs.Client, path.Dir(testTablePath), path.Base(testTablePath), true, true, true, false, nil); err != nil {
		t.Fatal(err)
	}
	// listed first, with no table lock mark
	broken := Table{Owner: h.table.Owner, TableUUID: "00000000-0000-0000-0000-000000000000", Incarnation: h.table.Incarnation}
	h.putParents(broken)
	h.fs.Put(broken.Root(), channelName, nil)
	h.putParents(h.table)
	deleted, err := DeletedChannels(ctx, h.fs.Client)
	if err == nil || !strings.Contains(err.Error(), broken.Root()) {
		t.Fatalf("the sweep answered %v, want an error naming %s", err, broken.Root())
	}
	if !slices.Contains(deleted, h.table) {
		t.Fatalf("the sweep found %v, want the channel of the deleted table", deleted)
	}
}

// A table deleted while disabled has its channel discarded without the
// path; a discard cut short there is finished by the sweep.
func TestSweepFinishesTheDiscardOfADisabledTable(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	if err := Disable(ctx, h.fs.Client, testTablePath, "alice", time.Second); err != nil {
		t.Fatal(err)
	}
	h.fs.Put(path.Dir(testTablePath), path.Base(testTablePath), nil)
	if err := filer_pb.DoRemove(ctx, h.fs.Client, path.Dir(testTablePath), path.Base(testTablePath), true, true, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := mutateChannel(ctx, h.fs.Client, h.table, func(s *State) (bool, error) {
		s.State = StateDeleting
		return true, nil
	}); err != nil {
		t.Fatal(err)
	}
	if !h.sweepFinds(t) {
		t.Fatal("the sweep did not find the channel of a table deleted while disabled")
	}
	if discarded, err := SweepDeleted(ctx, h.fs.Client, h.table); !discarded || err != nil {
		t.Fatalf("sweep: %v %v", discarded, err)
	}
	if e := h.fs.Get(path.Dir(h.table.Root()), path.Base(h.table.Root())); e != nil {
		t.Fatalf("ingest root left: %+v", e)
	}
}

// A discard cut short after it removed the batches left the channel; the
// sweep finishes it.
func TestSweepFinishesADiscardCutShort(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)
	if _, err := s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", true, 0); err != nil {
		t.Fatal(err)
	}
	h.fs.Put(path.Dir(testTablePath), path.Base(testTablePath), nil)
	if err := filer_pb.DoRemove(ctx, h.fs.Client, path.Dir(testTablePath), path.Base(testTablePath), true, true, true, false, nil); err != nil {
		t.Fatal(err)
	}
	if err := removeAll(ctx, h.fs.Client, h.table.Root(), batchesDir); err != nil {
		t.Fatal(err)
	}
	if discarded, err := SweepDeleted(ctx, h.fs.Client, h.table); !discarded || err != nil {
		t.Fatalf("sweep: %v %v", discarded, err)
	}
	if e := h.fs.Get(path.Dir(h.table.Root()), path.Base(h.table.Root())); e != nil {
		t.Fatalf("ingest root left: %+v", e)
	}
}

// The sweep never discards a live table's channel: open, closed by a fence
// or a disable, or left deleting by a delete that failed and was released.
func TestSweepLeavesALiveChannel(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	h.admit(t, 1)
	live := func(when string) {
		t.Helper()
		if h.sweepFinds(t) {
			t.Fatalf("%s: the sweep found a live channel", when)
		}
		if discarded, err := SweepDeleted(ctx, h.fs.Client, h.table); discarded || err != nil {
			t.Fatalf("%s: sweep: %v %v", when, discarded, err)
		}
		if _, _, err := h.in.Read(ctx, h.table); err != nil {
			t.Fatalf("%s: read the channel: %v", when, err)
		}
	}
	live("open")

	hold, err := s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", false, time.Second)
	if !errors.Is(err, s3tables.ErrRowsPending) || hold != nil {
		t.Fatalf("close with a row pending: %+v %v", hold, err)
	}
	h.commit(t)
	if hold, err = s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", false, time.Second); err != nil {
		t.Fatal(err)
	}
	live("closed by a fence")
	if err := s3tables.ReleaseFence(ctx, h.fs.Client, testTablePath, hold.State); err != nil {
		t.Fatal(err)
	}

	if hold, err = s3tables.CloseFence(ctx, h.fs.Client, testTablePath, s3tables.IngestState{}, "alice", true, 0); err != nil {
		t.Fatal(err)
	}
	live("deleting")
	// the delete fails and releases its fence
	if err := s3tables.ReleaseFence(ctx, h.fs.Client, testTablePath, hold.State); err != nil {
		t.Fatal(err)
	}
	if s := h.state(t); s.State != StateOpen || s.DeletedFrom != "" {
		t.Fatalf("channel after a failed delete: %+v", s)
	}
	live("after a failed delete")

	if err := Disable(ctx, h.fs.Client, testTablePath, "alice", time.Second); err != nil {
		t.Fatal(err)
	}
	live("disabled")
}
