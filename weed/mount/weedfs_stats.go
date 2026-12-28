package mount

import (
	"context"
	"fmt"
	"math"
	"sync"
	"time"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

const blockSize = 512

// statsRefreshInterval is how old the stats may be before StatFs asks the
// filer for new ones.
const statsRefreshInterval = 20 * time.Second

type statsCache struct {
	// Statistics carries no sampling timestamp. Serialize the RPCs, not
	// reads of the cache or quota reservations, to order competing replies.
	poll sync.Mutex
	sync.Mutex
	filer_pb.StatisticsResponse
	quotaRefresh uint64        // invalidates statfs requests started before a quota refresh
	lastChecked  int64         // unix time in seconds the last refresh started
	refreshed    bool          // stats were installed or a statfs refresh finished
	refreshing   chan struct{} // closed when the statfs refresh in flight finishes; nil if none
	ready        chan struct{} // closed once refreshed is set; nil until a statfs waits
}

func (s *statsCache) markRefreshedLocked() {
	if !s.refreshed && s.ready != nil {
		close(s.ready)
	}
	s.refreshed = true
}

// diskSizes reports the sizes df and the quota work from. By default that is
// the space the cluster gives up to the data, counting every replica and every
// EC shard. Under -df.logical it is the data itself, with the free space
// converted to how much more of it the mount's replication setting allows.
func (wfs *WFS) diskSizes() (totalSize, usedSize uint64) {
	wfs.stats.Lock()
	defer wfs.stats.Unlock()
	// a filer older than the logical sizes sends zeros, so keep reporting the
	// raw ones rather than an empty filesystem
	if wfs.option.LogicalDiskUsage && wfs.stats.LogicalTotalSize > 0 {
		return wfs.stats.LogicalTotalSize, wfs.stats.LogicalUsedSize
	}
	return wfs.stats.TotalSize, wfs.stats.UsedSize
}

// refreshStats starts a refresh of the stats from the filer when they are
// older than statsRefreshInterval and no refresh is in flight. It returns a
// channel to wait on until the first stats arrive from either poll, and nil after.
func (wfs *WFS) refreshStats() <-chan struct{} {
	wfs.stats.Lock()
	defer wfs.stats.Unlock()
	now := time.Now().Unix()
	if wfs.stats.refreshing == nil && wfs.stats.lastChecked < now-int64(statsRefreshInterval/time.Second) {
		wfs.stats.lastChecked = now
		wfs.stats.refreshing = make(chan struct{})
		go wfs.pollStats(wfs.stats.refreshing)
	}
	if wfs.stats.refreshed {
		return nil
	}
	if wfs.stats.ready == nil {
		wfs.stats.ready = make(chan struct{})
	}
	return wfs.stats.ready
}

func (wfs *WFS) pollStats(done chan struct{}) {
	wfs.stats.poll.Lock()
	defer wfs.stats.poll.Unlock()
	wfs.stats.Lock()
	generation := wfs.stats.quotaRefresh
	wfs.stats.Unlock()
	wfs.fetchStats(done, generation)
}

// fetchStats asks the filer for the stats and closes done when it is through.
// When the filer does not answer, the last known stats stay.
func (wfs *WFS) fetchStats(done chan struct{}, quotaRefresh uint64) {
	request := &filer_pb.StatisticsRequest{
		Collection:  wfs.option.Collection,
		Replication: wfs.option.Replication,
		Ttl:         fmt.Sprintf("%ds", wfs.option.TtlSec),
		DiskType:    string(wfs.option.DiskType),
	}
	requested := time.Now()
	var resp *filer_pb.StatisticsResponse
	err := wfs.withFilerClient(context.Background(), false, wfs.filerRPCWait(), func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		glog.V(4).Infof("reading filer stats: %+v", request)
		var err error
		resp, err = client.Statistics(ctx, request)
		return err
	})

	wfs.quotaMu.Lock()
	defer wfs.quotaMu.Unlock()
	wfs.stats.Lock()
	if err == nil && wfs.stats.quotaRefresh == quotaRefresh {
		glog.V(4).Infof("read filer stats: %+v", resp)
		wfs.replaceStatsLocked(resp, requested)
	} else if err != nil {
		// the last known sizes beat the empty filesystem a bare return reports
		glog.V(0).Infof("reading filer stats %v: %v", request, err)
	}
	wfs.stats.markRefreshedLocked()
	wfs.stats.refreshing = nil
	wfs.stats.Unlock()
	close(done)
}

func (wfs *WFS) StatFs(cancel <-chan struct{}, in *fuse.InHeader, out *fuse.StatfsOut) (code fuse.Status) {

	// Answer from the stats at hand and refresh them in the background, so a
	// slow filer does not hold statfs: a node agent that probes the mount with
	// statfs would take the mount for hung. Only the first statfs waits, for
	// the first refresh.
	if first := wfs.refreshStats(); first != nil {
		ctx, cancelFunc := ctxFromCancel(cancel)
		defer cancelFunc()
		select {
		case <-first:
		case <-ctx.Done():
			return fuse.EINTR
		}
	}

	totalDiskSize, usedDiskSize := wfs.diskSizes()
	wfs.stats.Lock()
	actualFileCount := wfs.stats.FileCount
	wfs.stats.Unlock()

	if wfs.option.Quota > 0 && totalDiskSize > uint64(wfs.option.Quota) {
		totalDiskSize = uint64(wfs.option.Quota)
		if usedDiskSize > totalDiskSize {
			totalDiskSize = usedDiskSize
		}
	}

	// 	http://man.he.net/man2/statfs
	/*
		   struct statfs {
			   __fsword_t f_type;    // Type of filesystem (see below)
			   __fsword_t f_bsize;   // Optimal transfer block size
			   fsblkcnt_t f_blocks;  // Total data blocks in filesystem
			   fsblkcnt_t f_bfree;   // Free blocks in filesystem
			   fsblkcnt_t f_bavail;  // Free blocks available to
										unprivileged user
			   fsfilcnt_t f_files;   // Total file nodes in filesystem
			   fsfilcnt_t f_ffree;   // Free file nodes in filesystem
			   fsid_t     f_fsid;    // Filesystem ID
			   __fsword_t f_namelen; // Maximum length of filenames
			   __fsword_t f_frsize;  // Fragment size (since Linux 2.6)
			   __fsword_t f_flags;   // Mount flags of filesystem
										(since Linux 2.6.36)
			   __fsword_t f_spare[xxx];
							   // Padding bytes reserved for future use
		   };
	*/

	// Compute the total number of available blocks
	out.Blocks = totalDiskSize / blockSize
	if out.Blocks <= 0 {
		out.Blocks = 1
	}
	// Compute the number of used blocks
	numBlocks := usedDiskSize / blockSize

	remainingBlocks := int64(out.Blocks) - int64(numBlocks)
	if remainingBlocks < 0 {
		remainingBlocks = 0
	}

	// Report the number of free and available blocks for the block size
	out.Bfree = uint64(remainingBlocks)
	out.Bavail = uint64(remainingBlocks)
	out.Bsize = uint32(blockSize)

	// Report the total number of possible files in the file system (and those free)
	out.Files = math.MaxInt64
	out.Ffree = math.MaxInt64 - actualFileCount

	// Report the maximum length of a name and the minimum fragment size
	out.NameLen = 255
	out.Frsize = uint32(blockSize)

	return fuse.OK
}
