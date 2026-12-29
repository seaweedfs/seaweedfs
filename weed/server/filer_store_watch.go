package weed_server

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var (
	// storeCheckInterval is how often a filer reads from its store to see that
	// it answers, and how long the answer may take.
	storeCheckInterval = 2 * time.Second
	// storeSilenceLimit is how long the store may go without an answer before
	// the filer leaves the lock ring.
	storeSilenceLimit = 10 * time.Second
)

// storeCheckPath is what the checks read, there or not. It is not the root, which
// a filer answers for without its store.
const storeCheckPath = util.FullPath(filer.TopicsDir)

// watchStore keeps this filer out of the lock ring while its store does not
// answer. The ring sends it the writes to its share of the paths, and they fail
// here, while the other filers could make them: one that is cut off from the
// store, or that is back on the network before its connections to the store are.
//
// That is for a store that refuses conflicting commits and holds every path: the
// ring has the filer's share of all of them. To any other store, a write that is
// under way here when it is cut off can still get through after a write of the
// next owner, and undo it. So can one to a store that this filer has for itself.
func (fs *FilerServer) watchStore(ctx context.Context) {
	if !fs.filer.DefaultStoreHolds("/") || !fs.filer.RefusesConflictingCommits(ctx, storeCheckPath) {
		return
	}
	ticker := time.NewTicker(storeCheckInterval)
	defer ticker.Stop()
	answeredAt, out := time.Now(), false
	for {
		if fs.storeAnswers(ctx) {
			answeredAt = time.Now()
			if out {
				glog.V(0).Infof("LockRing: %s rejoins, its store answers", fs.option.Host)
				fs.filer.MasterClient.StayOutOfLockRing(false)
				out = false
			}
		} else if silence := time.Since(answeredAt); !out && silence > storeSilenceLimit && fs.othersMayTakeOver(ctx) {
			if fs.storeAnswers(ctx) {
				// A store that was away for all of them is back for this one, too.
				answeredAt = time.Now()
			} else {
				glog.Warningf("LockRing: %s leaves until its store answers, silent for %v", fs.option.Host, silence.Round(time.Second))
				fs.filer.MasterClient.StayOutOfLockRing(true)
				out = true
			}
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

// storeAnswers reads from the store.
func (fs *FilerServer) storeAnswers(ctx context.Context) bool {
	ctx, cancel := context.WithTimeout(ctx, storeCheckInterval)
	defer cancel()
	answer := make(chan error, 1)
	go func() { // not every store gives up a read when ctx ends
		_, err := fs.filer.Store.FindEntry(ctx, storeCheckPath)
		answer <- err
	}()
	select {
	case err := <-answer:
		return err == nil || errors.Is(err, filer_pb.ErrNotFound)
	case <-ctx.Done():
		return false
	}
}

// othersMayTakeOver reports whether the other filers of the lock ring run on
// this store and it answers one of them. If it answers none, leaving helps nobody,
// and the ring would change for every filer that leaves and comes back. A filer that has lost the masters
// too is cut off itself: to stay out is what it tells them once it is back.
func (fs *FilerServer) othersMayTakeOver(ctx context.Context) bool {
	if fs.filer.Dlm == nil {
		return false
	}
	others := slices.DeleteFunc(slices.Clone(fs.filer.Dlm.LockRing.GetSnapshot()), fs.option.Host.Equals)
	ma := fs.filer.MetaAggregator
	if ma == nil || slices.ContainsFunc(others, func(other pb.ServerAddress) bool { return !ma.SharesStore(other) }) {
		return false
	}
	if len(others) > 0 && !fs.filer.MasterClient.IsRegistered() {
		return true
	}
	return slices.ContainsFunc(others, func(other pb.ServerAddress) bool {
		ctx, cancel := context.WithTimeout(ctx, storeCheckInterval)
		defer cancel()
		dir, name := storeCheckPath.DirAndName()
		err := pb.WithFilerClient(false, 0, other, fs.grpcDialOption, func(client filer_pb.SeaweedFilerClient) error {
			_, err := filer_pb.LookupEntry(fs.peerContext(ctx), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
			return err
		})
		return err == nil || errors.Is(err, filer_pb.ErrNotFound)
	})
}
