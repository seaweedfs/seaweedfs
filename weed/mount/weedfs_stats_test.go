package mount

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestDiskSizes(t *testing.T) {
	wfs := &WFS{option: &Option{}}
	wfs.stats.TotalSize = 3000
	wfs.stats.UsedSize = 2000
	wfs.stats.LogicalTotalSize = 1500
	wfs.stats.LogicalUsedSize = 1000

	total, used := wfs.diskSizes()
	if total != 3000 || used != 2000 {
		t.Errorf("raw sizes: got %d/%d, want 3000/2000", total, used)
	}

	wfs.option.LogicalDiskUsage = true
	total, used = wfs.diskSizes()
	if total != 1500 || used != 1000 {
		t.Errorf("logical sizes: got %d/%d, want 1500/1000", total, used)
	}

	// a filer that does not report logical sizes must not read as an empty
	// filesystem
	wfs.stats.LogicalTotalSize = 0
	wfs.stats.LogicalUsedSize = 0
	total, used = wfs.diskSizes()
	if total != 3000 || used != 2000 {
		t.Errorf("sizes from a filer without logical support: got %d/%d, want 3000/2000", total, used)
	}
}

// statsFiler answers Statistics with total as the total size, once release is
// closed if it is set.
type statsFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	calls   atomic.Int32
	used    atomic.Uint64
	total   uint64
	files   uint64
	release chan struct{}
}

func (f *statsFiler) Statistics(ctx context.Context, req *filer_pb.StatisticsRequest) (*filer_pb.StatisticsResponse, error) {
	f.calls.Add(1)
	if f.release != nil {
		select {
		case <-f.release:
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	return &filer_pb.StatisticsResponse{TotalSize: f.total, UsedSize: f.used.Load(), FileCount: f.files}, nil
}

func statfsBlocks(t *testing.T, wfs *WFS) uint64 {
	t.Helper()
	var out fuse.StatfsOut
	if status := wfs.StatFs(nil, &fuse.InHeader{}, &out); status != fuse.OK {
		t.Fatalf("statfs: %v", status)
	}
	return out.Blocks
}

// The first statfs waits for the first stats from the filer.
func TestStatFsWaitsForTheFirstStats(t *testing.T) {
	filer := &statsFiler{total: 1 << 30}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, filer)

	if blocks := statfsBlocks(t, wfs); blocks != (1<<30)/blockSize {
		t.Fatalf("statfs reported %d blocks, want the filer's %d", blocks, (1<<30)/blockSize)
	}
}

// Once it has stats, statfs answers from them while the filer is slow to give
// newer ones, and asks the filer once, not once per statfs.
func TestStatFsDoesNotWaitForASlowFiler(t *testing.T) {
	filer := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	wfs := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, wfs, filer)
	wfs.filerCallTimeout = 3 * time.Second
	// Stats from an earlier refresh, old enough to be refreshed.
	wfs.stats.TotalSize = 1 << 20
	wfs.stats.refreshed = true

	start := time.Now()
	for i := 0; i < 3; i++ {
		if blocks := statfsBlocks(t, wfs); blocks != (1<<20)/blockSize {
			t.Fatalf("statfs %d reported %d blocks, want the last known %d", i, blocks, (1<<20)/blockSize)
		}
	}
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("three statfs took %v: they waited for the filer", took)
	}
	waitUntil(t, "the refresh to reach the filer", func() bool { return filer.calls.Load() > 0 })

	close(filer.release)
	waitUntil(t, "the refreshed stats", func() bool {
		total, _ := wfs.diskSizes()
		return total == 1<<30
	})
	if blocks := statfsBlocks(t, wfs); blocks != (1<<30)/blockSize {
		t.Fatalf("statfs after the refresh reported %d blocks, want %d", blocks, (1<<30)/blockSize)
	}
	if calls := filer.calls.Load(); calls != 1 {
		t.Fatalf("%d stats requests reached the filer, want 1", calls)
	}
}

// The first statfs, held behind the startup quota poll, answers from that
// poll's stats instead of waiting for its own.
func TestStatFsTakesTheQuotaPollSnapshot(t *testing.T) {
	f := &statsFiler{total: 1 << 30, release: make(chan struct{})}
	defer close(f.release)
	w := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, w, f)
	w.option.Quota = 4 << 20
	w.stats.poll.Lock()
	var unlockPoll sync.Once
	t.Cleanup(func() { unlockPoll.Do(w.stats.poll.Unlock) })
	cancel := make(chan struct{})
	t.Cleanup(func() { close(cancel) })
	answered := make(chan uint64, 1)
	go func() {
		var out fuse.StatfsOut
		w.StatFs(cancel, &fuse.InHeader{}, &out)
		answered <- out.Blocks
	}()
	waitUntil(t, "statfs to wait for the first stats", func() bool {
		w.stats.Lock()
		defer w.stats.Unlock()
		return w.stats.lastChecked != 0
	})
	w.quotaMu.Lock()
	w.installQuotaStats(&filer_pb.StatisticsResponse{TotalSize: 1 << 20}, time.Now(), 0)
	w.quotaMu.Unlock()
	unlockPoll.Do(w.stats.poll.Unlock)
	select {
	case blocks := <-answered:
		if blocks != (1<<20)/blockSize {
			t.Fatalf("statfs reported %d blocks, want the quota poll's %d", blocks, (1<<20)/blockSize)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("statfs waited for its own poll after the quota poll installed stats")
	}
}

type refusingStatsFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	calls atomic.Int32
	fail  chan struct{}
	hold  chan struct{}
}

func (f *refusingStatsFiler) Statistics(ctx context.Context, _ *filer_pb.StatisticsRequest) (*filer_pb.StatisticsResponse, error) {
	wait := f.hold
	if f.calls.Add(1) == 1 {
		wait = f.fail
	}
	select {
	case <-wait:
	case <-ctx.Done():
	}
	return nil, errors.New("statistics refused")
}

// When the startup quota poll fails, the first statfs answers from the last
// known stats instead of waiting for a poll of its own.
func TestStatFsSharesAFailedQuotaPoll(t *testing.T) {
	f := &refusingStatsFiler{fail: make(chan struct{}), hold: make(chan struct{})}
	defer close(f.hold)
	w := newPagingWFS(t, util.FullPath("/"), nil, 0)
	startFakeFiler(t, w, f)
	w.option.Quota = 4 << 20
	go w.checkQuotaOnce()
	waitUntil(t, "the quota poll to reach the filer", func() bool { return f.calls.Load() > 0 })
	cancel := make(chan struct{})
	t.Cleanup(func() { close(cancel) })
	answered := make(chan fuse.Status, 1)
	go func() {
		var out fuse.StatfsOut
		answered <- w.StatFs(cancel, &fuse.InHeader{}, &out)
	}()
	waitUntil(t, "statfs to wait for the first stats", func() bool {
		w.stats.Lock()
		defer w.stats.Unlock()
		return w.stats.lastChecked != 0
	})
	close(f.fail)
	select {
	case st := <-answered:
		if st != fuse.OK {
			t.Fatalf("statfs: %v", st)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("statfs waited for its own poll after the quota poll failed")
	}
}
