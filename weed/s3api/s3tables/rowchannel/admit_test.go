package rowchannel

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (h *harness) channelWrites() []*filer_pb.CreateEntryRequest {
	var out []*filer_pb.CreateEntryRequest
	for _, req := range h.creates.all() {
		if req.Directory == h.table.Root() && req.Entry.GetName() == channelName {
			out = append(out, req)
		}
	}
	return out
}

func decodeWritten(t *testing.T, h *harness, req *filer_pb.CreateEntryRequest) *State {
	t.Helper()
	s, err := decodeState(h.table, req.Entry.Content)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// Enabling creates the marked channel entry, then marks the table entry with
// the same lock; a channel write that does not name the lock is refused.
func TestEnableMarksChannelAndTable(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	table := h.fs.Get(path.Dir(testTablePath), path.Base(testTablePath))
	record, err := ReadRecord(table)
	if err != nil {
		t.Fatal(err)
	}
	if !record.Enabled(table) || record.Table() != h.table {
		t.Fatalf("table not enabled for %+v: mark %q", h.table, s3tables.TableLockName(table))
	}
	if h.table.Root() != path.Join(IngestRoot, testOwner, record.Ingest.TableUUID, record.Ingest.Incarnation) {
		t.Fatalf("ingest root %s", h.table.Root())
	}
	s := h.state(t)
	if s.State != StateOpen || s.Admitted() || s.Collection != testBucket || s.Replication != "001" || s.Limits.RingCapacity != DefaultRingCapacity {
		t.Fatalf("new channel %+v", s)
	}

	if _, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"}); err != nil {
		t.Fatalf("enable again: %v", err)
	}
	if got := h.state(t); got.Generation != s.Generation || got.Collection != s.Collection {
		t.Fatalf("enable again changed the channel: %+v", got)
	}

	entry := h.fs.Get(h.table.Root(), channelName)
	resp, err := h.fs.Client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{Directory: h.table.Root(), Entry: entry})
	if err != nil || resp.ErrorCode != filer_pb.FilerError_LOCK_NOT_HELD {
		t.Fatalf("unlocked channel write: %v %v", resp, err)
	}
	if _, err := h.fs.Client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{Directory: path.Dir(testTablePath), Entry: table}); !errors.Is(filer_pb.FilerErrorFromStatus(err), filer_pb.ErrLockNotHeld) {
		t.Fatalf("unlocked table write: %v", err)
	}
}

// A filer whose lock ring peers may use another store, one that ignores the
// lock fields, and a TTL rule on the ingest root each refuse the enable and
// leave the table unmarked.
func TestEnableRefusals(t *testing.T) {
	ctx := context.Background()
	unmarked := func(t *testing.T, h *harness) {
		t.Helper()
		if mark := s3tables.TableLockName(h.fs.Get(path.Dir(testTablePath), path.Base(testTablePath))); mark != "" {
			t.Fatalf("table marked %s after a refused enable", mark)
		}
	}
	setup := newBareHarness

	t.Run("store not shared", func(t *testing.T) {
		h := setup(t)
		h.fs.StoreNotShared = true
		_, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"})
		if !errors.Is(err, filer_pb.ErrStoreNotShared) {
			t.Fatalf("enable: %v", err)
		}
		unmarked(t, h)
	})

	t.Run("filer ignores locks", func(t *testing.T) {
		h := setup(t)
		h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
			if req.LockName != "" {
				// An older filer: the lock fields are unknown to it.
				h.fs.Put(req.Directory, req.Entry.Name, nil)
				return &filer_pb.CreateEntryResponse{}, nil
			}
			return nil, nil
		})
		_, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"})
		if !errors.Is(err, ErrLocksUnchecked) {
			t.Fatalf("enable: %v", err)
		}
		unmarked(t, h)
	})

	t.Run("ttl rule on the ingest root", func(t *testing.T) {
		h := setup(t)
		h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
			if strings.HasPrefix(req.Directory, IngestRoot) && req.RequireNoTtl {
				return &filer_pb.CreateEntryResponse{Error: "resolves to ttl 60s", ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED}, nil
			}
			return nil, nil
		})
		_, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"})
		if !errors.Is(err, filer_pb.ErrTtlNotAllowed) {
			t.Fatalf("enable: %v", err)
		}
		unmarked(t, h)
	})

	t.Run("not an iceberg table", func(t *testing.T) {
		h := setup(t)
		table := h.fs.Get(path.Dir(testTablePath), path.Base(testTablePath))
		table.Extended[s3tables.ExtendedKeyMetadata] = []byte(`{"format":"LANCE","ownerAccountId":"a"}`)
		if _, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{Replication: "001"}); err == nil || !strings.Contains(err.Error(), "not an Iceberg table") {
			t.Fatalf("enable: %v", err)
		}
	})
}

// newBareHarness is a filer holding the unmarked table, not yet enabled.
func newBareHarness(t *testing.T) *harness {
	h := &harness{fs: s3tablestest.Start(t), blobs: newMemBlobs(), creates: &createRecorder{}}
	putTable(t, h.fs)
	return h
}

// A put reserves, uploads and publishes: every channel write names the
// table lock and is durable and non-expiring, and so is every batch file,
// placed in the table bucket's collection with explicit replication.
func TestAdmitWritesDurablyUnderTheLock(t *testing.T) {
	h := newHarness(t, Limits{})
	refs := []BatchRef{h.admit(t, 1, 2), h.admit(t, 3), h.admit(t, 4, 5, 6)}
	s := h.state(t)
	if s.Head != (Head{Sequence: 3, Rows: 6, Bytes: refs[0].Bytes + refs[1].Bytes + refs[2].Bytes}) || len(s.Ring) != 3 || len(s.Reservations) != 0 {
		t.Fatalf("state after three puts: %+v", s)
	}
	for i, ref := range refs {
		if ref.Sequence != uint64(i+1) || s.Ring[i] != ref {
			t.Fatalf("ref %d: %+v, ring %+v", i, ref, s.Ring[i])
		}
	}
	if got := h.ids(t, refs[2]); len(got) != 3 || got[0] != 4 || got[2] != 6 {
		t.Fatalf("batch 3 ids %v", got)
	}

	writes := h.channelWrites()
	if len(writes) != 1+2*3 {
		t.Fatalf("%d channel writes, want the create and two per put", len(writes))
	}
	for _, req := range writes {
		if req.LockName != h.table.LockName() || req.LockToken == "" || !req.Fsync || !req.RequireNoTtl {
			t.Fatalf("channel write lock %q token %q fsync %v require_no_ttl %v", req.LockName, req.LockToken, req.Fsync, req.RequireNoTtl)
		}
		if string(req.Entry.Extended[filer_pb.ExtLockRequiredKey]) != h.table.LockName() {
			t.Fatalf("channel write without the lock mark")
		}
	}
	var batches int
	for _, req := range h.creates.all() {
		if req.Directory == h.table.batchesDir() {
			batches++
			if !req.Fsync || !req.RequireNoTtl {
				t.Fatalf("batch write fsync %v require_no_ttl %v", req.Fsync, req.RequireNoTtl)
			}
		}
	}
	if batches != 3 {
		t.Fatalf("%d batch writes", batches)
	}
	for _, put := range h.blobs.putPaths() {
		if put.at != (placement{collection: testBucket, replication: "001"}) {
			t.Fatalf("upload of %s placed %+v", put.path, put.at)
		}
	}
}

// Concurrent puts each publish once, at distinct consecutive sequences.
func TestConcurrentAdmissions(t *testing.T) {
	h := newHarness(t, Limits{})
	const n = 12
	var wg sync.WaitGroup
	errs := make(chan error, n)
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			_, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, i))
			errs <- err
		}(i)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		if err != nil {
			t.Fatal(err)
		}
	}
	s := h.state(t)
	if s.Head.Sequence != n || s.Head.Rows != n || len(s.Ring) != n {
		t.Fatalf("head %+v ring %d", s.Head, len(s.Ring))
	}
	seen := map[string]bool{}
	for _, ref := range s.Ring {
		if seen[ref.BatchID] {
			t.Fatalf("batch %s published twice", ref.BatchID)
		}
		seen[ref.BatchID] = true
	}
}

// A reply lost after the filer applied a channel write is reconciled against
// the stored channel: the reservation is not taken twice and the batch is
// published exactly once.
func TestLostReplies(t *testing.T) {
	for _, lose := range []string{"reservation", "publication"} {
		t.Run(lose, func(t *testing.T) {
			h := newHarness(t, Limits{})
			h.admit(t, 1)
			var lost bool
			h.fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, resp *filer_pb.CreateEntryResponse) error {
				if req.Entry.GetName() != channelName || resp.GetErrorCode() != filer_pb.FilerError_OK || lost {
					return nil
				}
				s := decodeWritten(t, h, req)
				reserving := len(s.Reservations) == 1 && s.Head.Sequence == 1
				publishing := len(s.Reservations) == 0 && s.Head.Sequence == 2
				if lose == "reservation" && reserving || lose == "publication" && publishing {
					lost = true
					return status.Error(codes.Unavailable, "connection reset")
				}
				return nil
			})
			ref := h.admit(t, 2, 3)
			if !lost {
				t.Fatalf("no %s reply was lost", lose)
			}
			s := h.state(t)
			if ref.Sequence != 2 || s.Head.Sequence != 2 || s.Head.Rows != 3 || len(s.Ring) != 2 || len(s.Reservations) != 0 {
				t.Fatalf("after a lost %s reply: ref %+v state %+v", lose, ref, s)
			}
		})
	}
}

// A reservation revoked during a slow upload can never be published: the
// put restages under a fresh ID, and the revoked batch is gone.
func TestStaleReservationAfterRevocation(t *testing.T) {
	h := newHarness(t, Limits{ReservationTimeout: 10})
	var once sync.Once
	var revokedPath string
	h.blobs.setOnPut(func(fullPath string) error {
		once.Do(func() {
			revokedPath = fullPath
			h.advance(time.Minute)
			if n, err := h.in.RevokeExpired(context.Background(), h.table); err != nil || n != 1 {
				t.Errorf("revoke: %d %v", n, err)
			}
		})
		return nil
	})
	ref := h.admit(t, 7)
	s := h.state(t)
	if s.Head.Sequence != 1 || len(s.Ring) != 1 || len(s.Reservations) != 0 || path.Join(h.table.batchesDir(), ref.BatchID) == revokedPath {
		t.Fatalf("state %+v, published %s, revoked %s", s, ref.BatchID, revokedPath)
	}
	if h.fs.Get(path.Dir(revokedPath), path.Base(revokedPath)) != nil {
		t.Fatalf("revoked batch %s kept", revokedPath)
	}

	// Directly: the old token cannot publish after the revocation won.
	ctx := context.Background()
	res, _, err := h.in.reserve(ctx, h.table, s.Generation, "stale", 10)
	if err != nil {
		t.Fatal(err)
	}
	h.advance(time.Minute)
	if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
		t.Fatalf("revoke: %d %v", n, err)
	}
	if _, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "stale", Rows: 1, Bytes: 10}); !errors.Is(err, ErrRevoked) {
		t.Fatalf("publish after revocation: %v", err)
	}
	if got := h.state(t); got.Head != s.Head {
		t.Fatalf("a revoked reservation moved the head to %+v", got.Head)
	}

	// The reverse order: once published, a revocation leaves it alone.
	res, _, err = h.in.reserve(ctx, h.table, s.Generation, "won", 10)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := h.in.publish(ctx, h.table, res, BatchRef{BatchID: "won", Rows: 1, Bytes: 10}); err != nil {
		t.Fatal(err)
	}
	h.advance(time.Hour)
	if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 0 {
		t.Fatalf("revoke after publication: %d %v", n, err)
	}
	if _, ok := h.state(t).ringRef("won"); !ok {
		t.Fatal("published batch lost to a revocation")
	}
}

// A put validated in a generation the channel has left is refused and its
// batch dropped.
func TestPublishRefusedAfterGenerationChange(t *testing.T) {
	h := newHarness(t, Limits{})
	h.blobs.setOnPut(func(string) error {
		_, err := h.in.mutate(context.Background(), h.table, func(s *State) (bool, error) {
			s.Generation++
			return true, nil
		})
		return err
	})
	_, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 1))
	if !errors.Is(err, ErrClosed) {
		t.Fatalf("admit across a generation change: %v", err)
	}
	s := h.state(t)
	if s.Admitted() || len(s.Reservations) != 0 || len(h.files(t, h.table.batchesDir())) != 0 {
		t.Fatalf("state %+v, batches %v", s, h.files(t, h.table.batchesDir()))
	}
	h.blobs.setOnPut(nil)
	if _, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 1)); !errors.Is(err, ErrClosed) {
		t.Fatalf("admit in the old generation: %v", err)
	}
}

// A failed upload or a TTL rule on the ingest root fails the put before any
// publication and gives the reservation back.
func TestFailedUploadReleasesReservation(t *testing.T) {
	t.Run("upload", func(t *testing.T) {
		h := newHarness(t, Limits{})
		h.blobs.setOnPut(func(string) error { return errors.New("volume full") })
		if _, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 1)); err == nil {
			t.Fatal("admit succeeded without an upload")
		}
		if s := h.state(t); s.Admitted() || len(s.Reservations) != 0 {
			t.Fatalf("state %+v", s)
		}
	})
	t.Run("cancelled request", func(t *testing.T) {
		h := newHarness(t, Limits{})
		ctx, cancel := context.WithCancel(context.Background())
		h.blobs.setOnPut(func(string) error {
			cancel()
			return context.Canceled
		})
		if _, err := h.in.Admit(ctx, h.table, 1, h.batch(t, 1)); err == nil {
			t.Fatal("admit succeeded without an upload")
		}
		if s := h.state(t); s.Admitted() || len(s.Reservations) != 0 {
			t.Fatalf("state %+v", s)
		}
	})
	t.Run("ttl rule", func(t *testing.T) {
		h := newHarness(t, Limits{})
		h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
			if req.Directory == h.table.batchesDir() && req.RequireNoTtl {
				return &filer_pb.CreateEntryResponse{Error: "resolves to ttl 60s", ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED}, nil
			}
			return nil, nil
		})
		_, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 1))
		if !errors.Is(err, filer_pb.ErrTtlNotAllowed) {
			t.Fatalf("admit under a ttl rule: %v", err)
		}
		if s := h.state(t); s.Admitted() || len(s.Reservations) != 0 {
			t.Fatalf("state %+v", s)
		}
	})
}

// The volume assignment of a batch names the collection, the replication
// and the no-TTL requirement, and a TTL the path resolves to fails it.
func TestVolumeAssignment(t *testing.T) {
	fs := s3tablestest.Start(t)
	var got *filer_pb.AssignVolumeRequest
	fs.OnAssignVolume(func(req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
		got = req
		return &filer_pb.AssignVolumeResponse{Error: "resolves to ttl 60s", ErrorCode: filer_pb.FilerError_TTL_NOT_ALLOWED}, nil
	})
	v := volumeBlobs{filer: testFiler{fs.Client}}
	_, _, err := v.put(context.Background(), "/etc/s3tables/ingest/o/u/i/batches/b", placement{collection: "tb", replication: "010"}, []byte("data"))
	if !errors.Is(err, filer_pb.ErrTtlNotAllowed) {
		t.Fatalf("upload under a ttl rule: %v", err)
	}
	if got == nil || got.Collection != "tb" || got.Replication != "010" || !got.RequireNoTtl || got.Path != "/etc/s3tables/ingest/o/u/i/batches/b" {
		t.Fatalf("assign request %+v", got)
	}
}

// A lock lost between the read and the write is taken again and the
// mutation applied once.
func TestLockLostMidMutation(t *testing.T) {
	h := newHarness(t, Limits{})
	var once sync.Once
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if req.Entry.GetName() == channelName {
			once.Do(func() { h.fs.ExpireLock(h.table.LockName()) })
		}
		return nil, nil
	})
	h.admit(t, 1)
	if s := h.state(t); s.Head.Sequence != 1 || len(s.Ring) != 1 {
		t.Fatalf("state %+v", s)
	}
}

// Outstanding reservations are bounded by count.
func TestReservationLimit(t *testing.T) {
	h := newHarness(t, Limits{MaxReservations: 1})
	if _, _, err := h.in.reserve(context.Background(), h.table, 1, "held", 10); err != nil {
		t.Fatal(err)
	}
	if _, err := h.in.Admit(context.Background(), h.table, 1, h.batch(t, 1)); !errors.Is(err, ErrThrottled) {
		t.Fatalf("admit past the reservation limit: %v", err)
	}
}

// Through real volume uploads, every chunk of a batch and of a page is
// written with fsync, assigned with the collection, replication and no-TTL
// requirement, and reads back.
func TestVolumeUploadsAreDurable(t *testing.T) {
	h := newHarness(t, Limits{RingCapacity: 4})
	volume := h.fs.ServeVolumes(t)
	h.in.blobs = volumeBlobs{filer: testFiler{h.fs.Client}}
	var refs []BatchRef
	for i := 1; i <= 4; i++ {
		refs = append(refs, h.admit(t, i, i*10))
	}
	if s := h.state(t); s.PagedThrough == 0 {
		t.Fatalf("no page written: %+v", s)
	}
	if got := h.ids(t, refs[0]); len(got) != 2 || got[1] != 10 {
		t.Fatalf("batch 1 ids %v", got)
	}
	if all, _, err := h.in.Refs(context.Background(), h.table, 0); err != nil || len(all) != 4 {
		t.Fatalf("refs %v %v", refIDs(all), err)
	}
	uploads := volume.Uploads()
	if len(uploads) < 5 {
		t.Fatalf("%d uploads", len(uploads))
	}
	for _, u := range uploads {
		if !u.Fsync {
			t.Fatalf("upload %s without fsync", u.FileID)
		}
	}
	for _, a := range volume.Assigns() {
		if a.Collection != testBucket || a.Replication != "001" || !a.RequireNoTtl || !strings.HasPrefix(a.Path, h.table.Root()+"/") {
			t.Fatalf("assign %+v", a)
		}
	}
}

// A batch whose stored header names another schema or partition spec than
// its reference is refused, though its bytes match their checksum.
func TestReadBatchChecksSchemaAndSpec(t *testing.T) {
	for _, field := range []string{"schemaId", "specId"} {
		t.Run(field, func(t *testing.T) {
			h := newHarness(t, Limits{})
			ref := h.admit(t, 1)
			entry := h.fs.Get(h.table.batchesDir(), ref.BatchID)
			var header map[string]any
			if err := json.Unmarshal(entry.Extended[BatchHeaderKey], &header); err != nil {
				t.Fatal(err)
			}
			header[field] = 7
			data, err := json.Marshal(header)
			if err != nil {
				t.Fatal(err)
			}
			entry.Extended[BatchHeaderKey] = data
			if _, rec, err := h.in.ReadBatch(context.Background(), h.table, ref); err == nil {
				rec.Release()
				t.Fatalf("read a batch whose header has %s 7", field)
			}
		})
	}
}

// A reservation timeout whose deadline cannot be represented is refused at
// enable, and the largest one allowed gives a deadline after now.
func TestEnableBoundsReservationTimeout(t *testing.T) {
	h := newBareHarness(t)
	if _, err := Enable(context.Background(), h.fs.Client, testTablePath, EnableOptions{Replication: "001", Limits: Limits{ReservationTimeout: 10_000_000_000}}); err == nil {
		t.Fatal("enabled with a reservation timeout of 10^10 seconds")
	}
	h = newHarness(t, Limits{ReservationTimeout: MaxReservationTimeout})
	res, _, err := h.in.reserve(context.Background(), h.table, 1, "b", 10)
	if err != nil {
		t.Fatal(err)
	}
	if res.DeadlineNs <= h.now().UnixNano() {
		t.Fatalf("deadline %d before now %d", res.DeadlineNs, h.now().UnixNano())
	}
}

// Enabling an enabled table returns its channel without resolving a
// replication, as the first enable named one the filer and master do not
// give; a marked table whose channel is invalid is not taken as enabled.
func TestEnableEnabledTable(t *testing.T) {
	h := newHarness(t, Limits{})
	ctx := context.Background()
	again, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{})
	if err != nil || again != h.table {
		t.Fatalf("enable again: %+v %v", again, err)
	}
	h.fs.Put(h.table.Root(), channelName, nil)
	if _, err := Enable(ctx, h.fs.Client, testTablePath, EnableOptions{}); err == nil {
		t.Fatal("a marked table whose channel is invalid taken as enabled")
	}
}

// A mutation waiting at the table's gate behind one that holds it ends
// when its request does.
func TestGateWaitEndsWithRequest(t *testing.T) {
	h := newHarness(t, Limits{})
	held, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	h.fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if req.Entry.GetName() == channelName {
			once.Do(func() {
				close(held)
				<-release
			})
		}
		return nil, nil
	})
	first := make(chan error, 1)
	go func() {
		_, _, err := h.in.reserve(context.Background(), h.table, 1, "holder", 10)
		first <- err
	}()
	<-held
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	waited := make(chan error, 1)
	go func() {
		_, _, err := h.in.reserve(ctx, h.table, 1, "waiter", 10)
		waited <- err
	}()
	var err error
	select {
	case err = <-waited:
	case <-time.After(5 * time.Second):
		t.Error("waiter still blocked at the gate after its request ended")
	}
	close(release)
	if ferr := <-first; ferr != nil {
		t.Fatal(ferr)
	}
	if t.Failed() {
		<-waited
	} else if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiter: %v", err)
	}
}

// A revocation whose reply is lost after the filer applied it still deletes
// the revoked batches, whether a reservation or the periodic pass revoked
// them, and the pass counts them.
func TestLostRevocationReplyDeletesStaged(t *testing.T) {
	for _, by := range []string{"reservation", "pass"} {
		t.Run(by, func(t *testing.T) {
			h := newHarness(t, Limits{ReservationTimeout: 10})
			ctx := context.Background()
			if _, _, err := h.in.reserve(ctx, h.table, 1, "stale", 10); err != nil {
				t.Fatal(err)
			}
			if err := h.in.writeFile(ctx, h.table.batchesDir(), "stale", placement{}, []byte("staged"), nil, batchMime); err != nil {
				t.Fatal(err)
			}
			h.advance(time.Minute)
			var lost bool
			h.fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, resp *filer_pb.CreateEntryResponse) error {
				if req.Entry.GetName() != channelName || resp.GetErrorCode() != filer_pb.FilerError_OK || lost {
					return nil
				}
				if s := decodeWritten(t, h, req); s.reservation("stale") < 0 {
					lost = true
					return status.Error(codes.Unavailable, "connection reset")
				}
				return nil
			})
			if by == "pass" {
				if n, err := h.in.RevokeExpired(ctx, h.table); err != nil || n != 1 {
					t.Fatalf("revoke: %d %v", n, err)
				}
			} else if _, _, err := h.in.reserve(ctx, h.table, 1, "fresh", 10); err != nil {
				t.Fatal(err)
			}
			if !lost {
				t.Fatal("no revocation reply was lost")
			}
			if h.fs.Get(h.table.batchesDir(), "stale") != nil {
				t.Fatal("revoked batch kept")
			}
		})
	}
}

// A chunk read ends with the request that asked for it.
func TestVolumeReadEndsWithRequest(t *testing.T) {
	fs := s3tablestest.Start(t)
	fs.ServeVolumes(t)
	v := volumeBlobs{filer: testFiler{fs.Client}}
	chunks, _, err := v.put(context.Background(), "/etc/s3tables/ingest/o/u/i/batches/b", placement{collection: "tb", replication: "000"}, []byte("data"))
	if err != nil {
		t.Fatal(err)
	}
	entry := &filer_pb.Entry{Name: "b", Chunks: chunks, Attributes: &filer_pb.FuseAttributes{FileSize: 4}}
	if data, err := v.get(context.Background(), entry); err != nil || string(data) != "data" {
		t.Fatalf("read %q %v", data, err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if data, err := v.get(ctx, entry); !errors.Is(err, context.Canceled) {
		t.Fatalf("read with an ended request: %q %v", data, err)
	}
}

// A table written before ingestion records existed, dropped and created
// again while it is being enabled, is not enabled in its place.
func TestEnableRefusesReplacedLegacyTable(t *testing.T) {
	for name, put := range map[string]func(t *testing.T, fs *s3tablestest.MemFiler){
		"inline metadata": func(t *testing.T, fs *s3tablestest.MemFiler) { putTable(t, fs) },
		// no table UUID, and the same creation second
		"metadata location": func(t *testing.T, fs *s3tablestest.MemFiler) {
			putTableRecord(t, fs, "metadataLocation", "s3://tb/ns/t/metadata/00001.metadata.json")
		},
	} {
		t.Run(name, func(t *testing.T) {
			h := &harness{fs: s3tablestest.Start(t), blobs: newMemBlobs(), creates: &createRecorder{}}
			put(t, h.fs)
			h.fs.BeforeUpdate = func() { put(t, h.fs) }
			if _, err := Enable(context.Background(), h.fs.Client, testTablePath, EnableOptions{Replication: "001"}); err == nil {
				t.Fatal("enabled the table that replaced the one checked")
			}
			if mark := s3tables.TableLockName(h.fs.Get(path.Dir(testTablePath), path.Base(testTablePath))); mark != "" {
				t.Fatalf("replacement marked %s", mark)
			}
		})
	}
}

// The channel keeps a revocation for its retention past the deadline, and
// at most maxRevokedKept of them.
func TestRevokedRecordRetention(t *testing.T) {
	s := &State{}
	revoke := func(id string, deadline time.Time, now time.Time) {
		s.Reservations = append(s.Reservations, Reservation{BatchID: id, DeadlineNs: deadline.UnixNano()})
		if n := len(s.revokeExpired(now)); n != 1 {
			t.Fatalf("revoked %d", n)
		}
	}
	start := time.Unix(1_700_000_000, 0)
	revoke("old", start, start.Add(time.Second))
	for i := 0; i < 100; i++ {
		revoke(fmt.Sprintf("b%d", i), start, start.Add(time.Second))
	}
	if !s.revoked("old") || len(s.Revoked) != 101 {
		t.Fatalf("within the retention: %d recorded", len(s.Revoked))
	}
	late := start.Add(revokedRetention + time.Minute)
	revoke("new", late, late.Add(time.Second))
	if s.revoked("old") || s.revoked("b99") || !s.revoked("new") || len(s.Revoked) != 1 {
		t.Fatalf("past the retention: %v", s.Revoked)
	}
	for i := 0; i < maxRevokedKept+1; i++ {
		revoke(fmt.Sprintf("c%d", i), late, late.Add(time.Second))
	}
	if s.revoked("new") || len(s.Revoked) != maxRevokedKept {
		t.Fatalf("past the bound: %d recorded", len(s.Revoked))
	}
}

// A batch's upload ends half the revocation retention past its
// reservation's deadline, so its publication still finds the revocation.
func TestUploadEndsWithinRevocationRetention(t *testing.T) {
	h := newHarness(t, Limits{ReservationTimeout: 10})
	h.admit(t, 1)
	h.blobs.mu.Lock()
	budgets := append([]time.Duration(nil), h.blobs.uploadBudgets...)
	h.blobs.mu.Unlock()
	want := 10*time.Second + revokedRetention/2
	if len(budgets) != 1 || budgets[0] > want || budgets[0] < want-time.Minute {
		t.Fatalf("upload budgets %v, want about %v", budgets, want)
	}
}
