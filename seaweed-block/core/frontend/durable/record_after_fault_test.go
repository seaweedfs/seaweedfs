package durable

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// faultStore is a store at whose calls a test can have the disk fault.
type faultStore struct {
	*chunkstore.MemFiler
	mu      sync.Mutex
	calls   int
	records int               // record writes that came
	late    int               // of them, after the fault
	faulted bool              // the fault was met at an earlier call
	when    func(string) bool // "record write", "record read" or "other": the fault comes at this call
	fault   func()
	refuse  func(string) error // the store's own answer to a call
}

// come: the fault comes before the call that meets it goes on. That one took its
// leave before; every record write that comes after it is one too many.
func (f *faultStore) come(dir, name string, write bool) error {
	kind := "other"
	if isRecordEntry(dir, name) {
		kind = map[bool]string{false: "record read", true: "record write"}[write]
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls++
	if kind == "record write" {
		f.records++
		if f.faulted {
			f.late++
		}
	}
	if !f.faulted && f.when != nil && f.when(kind) {
		f.fault()
		f.faulted = true
	}
	if f.refuse != nil {
		return f.refuse(kind)
	}
	return nil
}

func (f *faultStore) arm(when func(string) bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls, f.records, f.when = 0, 0, when
}

func (f *faultStore) meet() {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.fault()
	f.faulted = true
}

func (f *faultStore) refuses(refuse func(string) error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.refuse = refuse
}

func (f *faultStore) seen() (calls, records, late int, faulted bool) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls, f.records, f.late, f.faulted
}

func (f *faultStore) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if err := f.come(dir, name, false); err != nil {
		return nil, err
	}
	return f.MemFiler.LookupEntry(ctx, dir, name)
}

func (f *faultStore) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	if err := f.come(dir, e.GetName(), true); err != nil {
		return err
	}
	return f.MemFiler.CreateEntry(ctx, dir, e, oExcl)
}

func (f *faultStore) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if err := f.come(dir, e.GetName(), true); err != nil {
		return err
	}
	return f.MemFiler.UpdateEntry(ctx, dir, e, expected)
}

// faultHolder serves a named volume with one answered write that no cut has yet.
func faultHolder(t *testing.T, ctx context.Context, change func(*ProviderConfig)) (*faultStore, *DurableProvider, func() layout.Head) {
	t.Helper()
	gate := new(frontend.FaultGate)
	f := &faultStore{MemFiler: chunkstore.NewMemFiler(), fault: gate.Close}
	cat, err := chunkstore.NewBCatalog(f, &kzLayoutBlobs{b: map[string][]byte{}}, "/open-at")
	if err != nil {
		t.Fatal(err)
	}
	cat.AskBeforeRecordWrite(gate.Give)
	res, err := cat.CreateNamed(ctx, "v1", layout.Geometry{SizeBytes: 256 * 4096, BlockSize: 4096, ChunkBytes: 16 * 4096})
	if err != nil {
		t.Fatal(err)
	}
	p := openAtProvider(t, t.TempDir(), cat, res.Ref, "srv-a", noMaster)
	p.cfg.OnDiskFault = func(error) { gate.Close() }
	if change != nil {
		change(&p.cfg)
	}
	if _, err := p.EnsureStorage("v1"); err != nil {
		t.Fatal(err)
	}
	if err := p.OpenAt(ctx, "v1", layout.At{VolumeID: res.Ref.ID, Gen: res.Gen}); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(second(p.Backend("v1").Write(ctx, 0, bytes.Repeat([]byte{0x5a}, 4096))), p.Backend("v1").Sync(ctx)); err != nil {
		t.Fatal(err)
	}
	return f, p, func() layout.Head { // as the store has it, past everything of the holder
		t.Helper()
		reader, err := chunkstore.NewBCatalog(f.MemFiler, &kzLayoutBlobs{b: map[string][]byte{}}, "/open-at")
		if err != nil {
			t.Fatal(err)
		}
		h, _, err := reader.ReadHead(ctx, res.Ref)
		if err != nil {
			t.Fatal(err)
		}
		return h
	}
}

func second[T any](_ T, err error) error { return err }

// After a disk fault this process writes the record no more. It may not know what
// its disk has, and a restore goes by the record. The fault comes at each call that
// an operation makes to the store, one after the other: whatever took its leave
// before it may land, and no write of the record is sent after it. A write that was
// not sent is said to be not committed, never to be unknown.
func TestNoRecordWriteAfterADiskFault(t *testing.T) {
	givenUp := func(ctx context.Context, f *faultStore, p *DurableProvider) error { // it leaves its session to the next one
		ctx, cancel := context.WithCancel(ctx)
		defer cancel()
		begun := false
		f.refuses(func(kind string) error {
			if begun = begun || kind == "record write"; begun && kind == "other" {
				cancel()
				return ctx.Err()
			}
			return nil
		})
		defer f.refuses(nil)
		if v, _, err := p.StopCutVolume(ctx, "v1"); err == nil || v != StopCutNotCommitted {
			return fmt.Errorf("setup: the cut that is given up: %v, %v", v, err)
		}
		return nil
	}
	cut := func(ctx context.Context, p *DurableProvider) (bool, bool, error) {
		v, _, err := p.StopCutVolume(ctx, "v1")
		return v == StopCutCovered, v == StopCutOutcomeUnknown, err
	}
	for _, c := range []struct {
		name  string
		first func(context.Context, *faultStore, *DurableProvider) error
		do    func(context.Context, *DurableProvider) (done, unknown bool, err error)
		least int // record writes without a fault
	}{
		{"a cut", nil, cut, 2},
		{"a cut after one that was given up", givenUp, cut, 3},
		{"a detach", nil, func(ctx context.Context, p *DurableProvider) (bool, bool, error) {
			_, _, err := p.DetachVolumePlain(ctx, "v1")
			return err == nil, false, err // the abort of its session is not sent either, so it cannot say more
		}, 2},
		{"a save that an agent asks for", nil, func(ctx context.Context, p *DurableProvider) (bool, bool, error) {
			save, err := p.AdmitManualCut(ctx, "v1", 0, "s1")
			if err != nil {
				return false, false, err
			}
			_, err = save(ctx)
			return err == nil, errors.Is(err, storage.ErrChunkCASOutcomeUnknown), err
		}, 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			t.Parallel()
			landed, refused := 0, 0
			for at := 0; ; at++ { // 0: the control, without a fault; 1: before the first call
				if at > 200 {
					t.Fatal("NOT VALID: the calls have no end")
				}
				ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
				f, p, record := faultHolder(t, ctx, nil)
				if c.first != nil {
					if err := c.first(ctx, f, p); err != nil {
						t.Fatal(err)
					}
				}
				was, n := record(), 0
				f.arm(func(string) bool { n++; return n == at-1 })
				if at == 1 {
					f.meet()
				}
				done, unknown, err := c.do(ctx, p)
				calls, records, late, faulted := f.seen()
				now := record()
				cancel()
				covered := now.Position > was.Position
				if at == 0 {
					if err != nil || !done || !covered || records < c.least {
						t.Fatalf("the control: %v; %d calls, %d record writes; the record is at %d, was at %d", err, calls, records, now.Position, was.Position)
					}
					continue
				}
				if !faulted {
					break // the operation has fewer calls
				}
				if late != 0 {
					t.Errorf("the fault at call %d: %d record writes were sent after it", at-1, late)
				}
				if done != covered || (err == nil) != done {
					t.Errorf("the fault at call %d: done %t (%v), and the record covers the write: %t", at-1, done, err, covered)
				}
				if unknown {
					t.Errorf("the fault at call %d: a write that was not sent is unknown: %v", at-1, err)
				}
				if covered {
					landed++
				} else {
					refused++
				}
				_ = p.Close()
				if _, _, late, _ := f.seen(); late != 0 {
					t.Errorf("the fault at call %d: %d record writes with the close", at-1, late)
				}
			}
			t.Logf("%d places of the fault: %d with the write landed, %d without", landed+refused, landed, refused)
			if (landed == 0 || refused < 3) && !t.Failed() {
				t.Errorf("NOT VALID: the write landed %d times and was not sent %d times", landed, refused)
			}
		})
	}
}

// A write whose answer was lost stays unknown, and the settlement beside the
// volume's work does not send it again after the fault.
func TestALostRecordWriteIsNotSentAgainAfterADiskFault(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	f, p, record := faultHolder(t, ctx, nil)
	was, writes, lost := record(), 0, false
	f.arm(func(kind string) bool { return lost && kind == "record read" }) // where the settlement begins
	f.refuses(func(kind string) error {
		if kind == "record write" {
			if writes++; writes == 2 { // the first is the begin of its session
				lost = true
				return errors.New("connection reset: the write is lost")
			}
		}
		return nil
	})
	for i := range 3 { // the next cuts meet the same unresolved write
		if v, _, err := p.StopCutVolume(ctx, "v1"); err == nil || v != StopCutOutcomeUnknown {
			t.Errorf("cut %d after a lost answer: %v, %v; want it unknown", i+1, v, err)
		}
	}
	calls, _, _, _ := f.seen()
	if err := waits.Absent(ctx, "a record write after the fault, or a settlement that tries again", time.Second, func() bool {
		now, _, late, _ := f.seen()
		return late != 0 || now > calls+1 // one that has just begun reads once
	}); err != nil {
		t.Error(err)
	}
	if _, _, _, faulted := f.seen(); !faulted || record().Gen != was.Gen+1 {
		t.Errorf("the fault came: %t; the record is at %d, was at %d", faulted, record().Gen, was.Gen)
	}
}

// The real fault, in a cut that the volume makes by itself, right before its commit.
// The sync that fails is not the cut's own, as one of the copy's record is not.
func TestATimedCutAfterADiskFaultWritesNoRecord(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 60*time.Second)
	defer cancel()
	f, p, _ := faultHolder(t, ctx, nil)
	others, last, writes := 0, 0, 0
	f.arm(func(kind string) bool {
		switch kind {
		case "other":
			others++
		case "record write":
			if writes++; writes == 2 {
				last = others
			}
		}
		return false
	})
	if _, _, err := p.StopCutVolume(ctx, "v1"); err != nil || last == 0 {
		t.Fatalf("the control: %v, %d calls before the commit", err, last)
	}

	f, p, record := faultHolder(t, ctx, func(cfg *ProviderConfig) {
		cfg.ChunkCaptureInterval, cfg.ChunkCaptureIntervalSet = 2*time.Second, true
	})
	ws := p.volumes["v1"].storage.(*storage.WALStore)
	was, n := record(), 0
	f.fault = func() { // under the store's own lock: nothing of the cut goes on meanwhile
		ws.WrapSyncForTest(func(func() error) error { return errors.New("the sync failed") })
		if _, err := ws.Sync(); err == nil {
			t.Error("the control: the sync did not fail")
		}
	}
	f.arm(func(kind string) bool {
		if kind == "other" {
			n++
		}
		return kind == "other" && n == last
	})
	if err := waits.Poll(ctx, "the fault in a timed cut", 20*time.Millisecond, func(context.Context) (bool, error) { _, _, _, faulted := f.seen(); return faulted, nil }); err != nil {
		t.Fatal(err)
	}
	if err := waits.Absent(ctx, "a record write after the fault", time.Second, func() bool { _, _, late, _ := f.seen(); return late != 0 }); err != nil {
		t.Error(err)
	}
	if _, records, _, _ := f.seen(); ws.Stopped() == nil || records == 0 || record().Position != was.Position {
		t.Errorf("the store stopped: %v; %d record writes; the record covers %d, was %d", ws.Stopped(), records, record().Position, was.Position)
	}
}
