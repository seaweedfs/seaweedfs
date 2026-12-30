package weed_server

import (
	"slices"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
)

func newLeaveTestFilerServer(priorOwnerWindow time.Duration, ring ...pb.ServerAddress) *FilerServer {
	const self = pb.ServerAddress("filer1:18888")
	dlm := lock_manager.NewDistributedLockManager(self)
	dlm.LockRing = lock_manager.NewLockRing(priorOwnerWindow)
	dlm.LockRing.SetSnapshot(ring, 1)
	return &FilerServer{
		option: &FilerOption{Host: self},
		filer: &filer.Filer{
			Dlm:          dlm,
			MasterClient: wdclient.NewMasterClient(grpc.EmptyDialOption{}, "", "filer", self, "", "", pb.ServerDiscovery{}),
		},
	}
}

func TestLeaveLockRingWaitsForRemovalThenPriorOwnerWindow(t *testing.T) {
	const window = 300 * time.Millisecond
	fs := newLeaveTestFilerServer(window, "filer1:18888", "filer2:18888")

	removed := make(chan time.Time, 1)
	go func() {
		time.Sleep(100 * time.Millisecond)
		before := time.Now()
		fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{"filer2:18888"}, 2)
		removed <- before
	}()

	fs.leaveLockRing(5 * time.Second)
	returned := time.Now()

	select {
	case removedAt := <-removed:
		if want := window + priorOwnerWindowSkew; returned.Sub(removedAt) < want-20*time.Millisecond {
			t.Errorf("returned %v after the ring dropped this filer, want the %v prior-owner window plus peer skew", returned.Sub(removedAt), want)
		}
	default:
		t.Fatal("returned before the master dropped this filer from the lock ring")
	}
}

func TestLeaveLockRingGivesUpWhenTheMasterKeepsTheFiler(t *testing.T) {
	fs := newLeaveTestFilerServer(5*time.Second, "filer1:18888", "filer2:18888")

	start := time.Now()
	fs.leaveLockRing(200 * time.Millisecond)
	if elapsed := time.Since(start); elapsed < 200*time.Millisecond || elapsed > 2*time.Second {
		t.Errorf("leave took %v, want about the 200ms removal timeout", elapsed)
	}
}

func TestLeaveLockRingSkipsALoneFiler(t *testing.T) {
	fs := newLeaveTestFilerServer(5*time.Second, "filer1:18888")

	start := time.Now()
	fs.leaveLockRing(5 * time.Second)
	if elapsed := time.Since(start); elapsed > time.Second {
		t.Errorf("a lone filer waited %v to leave a ring with no peer to take its keys", elapsed)
	}
}

func TestLeaveLockRingIsBoundedBySlowLockTransfers(t *testing.T) {
	fs := newLeaveTestFilerServer(5*time.Second, "filer1:18888", "filer2:18888")
	transferring := make(chan struct{})
	release := make(chan struct{})
	t.Cleanup(func() { close(release) })
	fs.filer.Dlm.LockRing.SetTakeSnapshotCallback(func([]pb.ServerAddress) {
		close(transferring)
		<-release
	})
	go fs.filer.Dlm.LockRing.SetSnapshot([]pb.ServerAddress{"filer2:18888"}, 2)
	<-transferring

	start := time.Now()
	fs.leaveLockRingWithin(5*time.Second, 300*time.Millisecond)
	if elapsed := time.Since(start); elapsed < 300*time.Millisecond || elapsed > 2*time.Second {
		t.Errorf("leave took %v behind lock transfers, want the 300ms budget", elapsed)
	}
}

// A filer that leaves keeps serving until its locks are with their new owners: also when that
// takes longer than the prior-owner window, and when the ring changed before it began to leave.
func TestLeaveLockRingWaitsForLockTransfers(t *testing.T) {
	const window = 100 * time.Millisecond
	for _, tc := range []struct {
		name          string
		ring          []pb.ServerAddress
		changesBefore bool
	}{
		{"the ring drops the filer while it leaves", []pb.ServerAddress{"filer2:18888"}, false},
		{"the ring had dropped the filer before", []pb.ServerAddress{"filer2:18888"}, true},
		{"the ring takes a new filer and keeps this one", []pb.ServerAddress{"filer1:18888", "filer2:18888", "filer3:18888"}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			fs := newLeaveTestFilerServer(window, "filer1:18888", "filer2:18888")
			transferring, transferred := make(chan struct{}), make(chan struct{})
			fs.filer.Dlm.LockRing.SetTakeSnapshotCallback(func([]pb.ServerAddress) {
				close(transferring)
				time.Sleep(window + priorOwnerWindowSkew + 700*time.Millisecond)
				close(transferred)
			})
			go func() {
				if !tc.changesBefore {
					time.Sleep(100 * time.Millisecond)
				}
				fs.filer.Dlm.LockRing.SetSnapshot(tc.ring, 2)
			}()
			if tc.changesBefore {
				<-transferring
			}

			fs.leaveLockRing(500 * time.Millisecond)

			select {
			case <-transferred:
			default:
				t.Error("the filer left while its locks were being transferred")
			}
		})
	}
}

// The ring drops a filer only once it is done with the change before. When the lock transfers of
// that change outlast the removal timeout, the filer still has to wait until it is out of the ring.
func TestLeaveLockRingAfterASlowRingChange(t *testing.T) {
	const removalTimeout = 500 * time.Millisecond
	fs := newLeaveTestFilerServer(100*time.Millisecond, "filer1:18888", "filer2:18888")
	ring := fs.filer.Dlm.LockRing
	transferring := make(chan struct{})
	ring.SetTakeSnapshotCallback(func(servers []pb.ServerAddress) {
		if slices.Contains(servers, fs.option.Host) {
			close(transferring)
			time.Sleep(removalTimeout + 300*time.Millisecond)
		}
	})
	go func() { // as the stream from the master does, one update after the other
		ring.SetSnapshot([]pb.ServerAddress{"filer1:18888", "filer2:18888", "filer3:18888"}, 2)
		time.Sleep(100 * time.Millisecond)
		ring.SetSnapshot([]pb.ServerAddress{"filer2:18888"}, 3)
	}()
	<-transferring

	fs.leaveLockRing(removalTimeout)

	if members := ring.GetSnapshot(); slices.Contains(members, fs.option.Host) {
		t.Errorf("the filer left while it was still in the ring %v", members)
	}
}
