package weed_server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// catchUpRecent is how long before the server stopped a write may have been made
// and still not be on disk. The kernel takes far less.
const catchUpRecent = 10 * time.Minute

// replicaCatchUp runs once after a start. A write is acknowledged when every
// replica has it in memory, so a server that died comes back without the last
// ones, and the other replicas have them.
type replicaCatchUp struct {
	vs            *VolumeServer
	disks         []*storage.DiskToCatchUp
	retryInterval time.Duration
	stallTimeout  time.Duration

	unsaved map[*storage.DiskToCatchUp]error

	mu        sync.Mutex // guards what follows
	throttler *util.WriteThrottler
	pulled    int
}

type catchUpTask struct {
	vid  needle.VolumeId
	disk *storage.DiskToCatchUp
	err  error

	// These start anew when the volume is mounted again.
	volume   *storage.Volume
	compared map[pb.ServerAddress]bool
	syncErr  error
}

// StartReplicaCatchUp is to be called before the server takes any write.
func (vs *VolumeServer) StartReplicaCatchUp() {
	ctx, cancel := context.WithCancel(context.Background())
	vs.stopCatchUp = cancel
	go func() {
		select {
		case <-vs.stopChan:
		case <-ctx.Done():
		}
		cancel()
	}()
	c, tasks := newReplicaCatchUp(vs)
	go c.run(ctx, tasks)
}

func newReplicaCatchUp(vs *VolumeServer) (c *replicaCatchUp, tasks []*catchUpTask) {
	disks := vs.store.ReplicasToCatchUp(uint64(time.Now().UnixNano()))
	for _, disk := range disks {
		for vid, v := range disk.Volumes {
			t := &catchUpTask{vid: vid, disk: disk}
			t.mounted(v)
			tasks = append(tasks, t)
		}
	}
	c = &replicaCatchUp{vs: vs, disks: disks, retryInterval: time.Minute, stallTimeout: time.Minute, throttler: util.NewWriteThrottler(vs.maintenanceBytePerSecond)}
	c.save()
	return c, tasks
}

func (t *catchUpTask) mounted(v *storage.Volume) {
	t.volume, t.compared, t.syncErr = v, make(map[pb.ServerAddress]bool), nil
	t.disk.LastAppends[t.vid] = min(t.disk.LastAppends[t.vid], v.LastAppendAtNs())
	if v.ReadOnlyByCheck() {
		t.disk.Torn[t.vid] = true
	}
}

// save is for a server that stops again before it is done. The volumes of a disk
// are left alone until that worked.
func (c *replicaCatchUp) save() {
	c.unsaved = make(map[*storage.DiskToCatchUp]error)
	for _, disk := range c.disks {
		if err := disk.Save(); err != nil {
			glog.Warningf("replica catch-up: keep what is left for the next start: %v", err)
			c.unsaved[disk] = err
		}
	}
}

// run tries until every volume was compared with its other replicas: one that
// is down for long may be the only one with a write.
func (c *replicaCatchUp) run(ctx context.Context, tasks []*catchUpTask) {
	start, total, left, interval, wait := time.Now(), len(tasks), -1, c.retryInterval, time.Duration(0)
	for len(tasks) > 0 {
		select {
		case <-ctx.Done():
			return
		case <-time.After(wait):
		}
		if !c.vs.confirmedLeaderOnce.Load() {
			// The master knows the other replicas once it knows this server.
			start, wait = time.Now(), time.Second
			continue
		}
		tasks = c.tryAll(ctx, tasks)
		if len(tasks) != left {
			left = len(tasks)
			glog.V(0).Infof("replica catch-up: compared %d of %d volumes after %v, read %d bytes, left %v",
				total-left, total, time.Since(start).Round(time.Millisecond), c.pulled, tasks[:min(left, 10)])
		}
		if left > 0 && interval == c.retryInterval && time.Since(start) > 60*c.retryInterval {
			interval *= 10
			glog.Warningf("replica catch-up: trying the %d volumes left only every %v from now on: %v", left, interval, tasks[:min(left, 10)])
		}
		wait = min(2*wait+time.Second, interval) // the other servers may be starting, too
	}
}

func (t *catchUpTask) String() string { return fmt.Sprintf("%d (%v)", t.vid, t.err) }

// tryAll returns the tasks to try again.
func (c *replicaCatchUp) tryAll(ctx context.Context, tasks []*catchUpTask) []*catchUpTask {
	vids := make([]string, len(tasks))
	for i, t := range tasks {
		vids[i] = t.vid.String()
		if v := c.vs.store.GetVolume(t.vid); v != nil && v != t.volume {
			t.mounted(v)
		}
	}
	c.save()
	found, err := operation.LookupVolumeIdsWithContext(ctx, c.vs.GetMaster, c.vs.grpcDialOption, vids, false)
	if err != nil {
		for _, t := range tasks {
			t.err = fmt.Errorf("look it up: %w", err)
		}
		return tasks
	}
	var g errgroup.Group
	g.SetLimit(4)
	for i, t := range tasks {
		g.Go(func() error {
			t.err = c.compare(ctx, t, found[vids[i]])
			return nil
		})
	}
	g.Wait()
	tasks = slices.DeleteFunc(tasks, func(t *catchUpTask) bool {
		if t.err == nil {
			delete(t.disk.LastAppends, t.vid)
			delete(t.disk.Torn, t.vid)
		}
		return t.err == nil
	})
	c.save()
	return tasks
}

// compare returns no error when there is nothing left to do for the volume.
func (c *replicaCatchUp) compare(ctx context.Context, t *catchUpTask, replicas *operation.LookupResult) (err error) {
	if c.vs.store.GetVolume(t.vid) == nil {
		if util.FileExists(t.volume.FileName(".dat")) {
			return errors.New("it is not mounted")
		}
		return nil // deleted, or moved away
	}
	if err := c.unsaved[t.disk]; err != nil {
		return err
	}
	if replicas != nil {
		for _, location := range replicas.Locations {
			peer := location.ServerAddress()
			if location.Url == util.JoinHostPort(c.vs.store.Ip, c.vs.store.Port) || t.compared[peer] {
				continue
			}
			if peerErr := c.catchUpWith(ctx, t, peer); peerErr != nil {
				err = errors.Join(err, fmt.Errorf("%s: %w", peer, peerErr))
			} else {
				t.compared[peer] = true
			}
		}
	}
	if err == nil && len(t.compared) < t.volume.ReplicaPlacement.GetCopyCount()-1 {
		err = errors.New("another replica is not up")
	}
	if err == nil && c.vs.store.GetVolume(t.vid) != t.volume {
		err = errors.New("it was unmounted meanwhile")
	}
	return errors.Join(err, t.syncErr)
}

func (c *replicaCatchUp) catchUpWith(ctx context.Context, t *catchUpTask, peer pb.ServerAddress) error {
	var file *volume_server_pb.ReadVolumeFileStatusResponse
	err := operation.WithVolumeServerClient(false, peer, c.vs.grpcDialOption, func(client volume_server_pb.VolumeServerClient) (err error) {
		ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		file, err = client.ReadVolumeFileStatus(ctx, &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: uint32(t.vid)})
		return err
	})
	if err != nil {
		return err
	}
	if file.Collection != t.volume.Collection { // the id was given out twice
		return fmt.Errorf("the volume there is another one, of collection %q", file.Collection)
	}
	last, recent := t.disk.LastAppends[t.vid], t.disk.Newest-min(t.disk.Newest, uint64(catchUpRecent))
	if last > t.disk.Newest && file.DatFileTimestampSeconds < (last-min(last, uint64(catchUpRecent)))/uint64(time.Second) {
		last = recent // no write there was that late, so the clock was wrong here
	}
	// Older writes are on disk, so an idle volume has lost none, unless an
	// earlier power loss left the ends of its files not to match.
	if last < recent && file.DatFileTimestampSeconds < recent/uint64(time.Second) && !t.disk.Torn[t.vid] {
		return nil
	}
	if err := c.vs.CheckMaintenanceMode(); err != nil {
		return err
	}
	if t.volume.IsReadOnly() {
		// Rows in the .idx for records that a power loss took are of no use: the
		// other replica has those.
		if _, err := t.volume.CutIndexToDat(); err != nil {
			return err
		}
	}
	if t.volume.IsReadOnly() {
		if !errors.Is(t.err, storage.ErrorReadOnly) { // log it once
			glog.Warningf("volume %d is read only, so it stays without what it may have lost and %s has", t.vid, peer)
		}
		return storage.ErrorReadOnly
	}

	// A delete of a needle that is not back yet leaves no trace here, but it is
	// in what the other replica has appended since. So read on from there until
	// nothing was missing.
	//
	// Servers before 4.52 also send what was appended meanwhile, up to somewhere
	// within a record. In a damaged .dat, that one is not whole the next time either.
	u := &storage.CatchUp{Volume: t.volume}
	since := last - min(last, uint64(storage.CatchUpOverlap))
	for first, again := true, true; again && err == nil; first = false {
		before, whole := u.Written+u.Deleted, true
		if err = u.Begin(); err == nil {
			whole, err = c.pull(ctx, u, peer, since)
		}
		if !whole && err == nil && u.Last <= since {
			err = errors.New("damaged .dat: it ends within a record")
		}
		again = u.Written+u.Deleted > before || first && !whole
		since = u.Last
	}
	if u.Written+u.Deleted > 0 {
		glog.V(0).Infof("volume %d: this replica had lost %d writes and %d deletes, took them from %s", t.vid, u.Written, u.Deleted, peer)
		// The next start looks no further back than the newest record here. An
		// error stays: the kernel tells only once that it gave data up.
		t.syncErr = errors.Join(t.syncErr, t.volume.SyncToDisk())
	}
	if left := slices.Sorted(maps.Keys(u.Left)); err == nil && len(left) > 0 {
		glog.Warningf("volume %d: %d needles differ from %s and stay as they are, as it is not known which replica is right: %v",
			t.vid, len(left), peer, left[:min(len(left), 10)])
	}
	return err
}

// pull applies what the other replica has appended after since, and tells
// whether that ended with a whole record.
func (c *replicaCatchUp) pull(ctx context.Context, u *storage.CatchUp, peer pb.ServerAddress, since uint64) (whole bool, err error) {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)
	// A server whose disk hangs still answers pings. The time that writes and the
	// throttler take here does not count.
	stalled := time.AfterFunc(c.stallTimeout, func() { cancel(fmt.Errorf("sent nothing for %v", c.stallTimeout)) })
	defer stalled.Stop()
	maxSize := max(c.vs.fileSizeLimitBytes, 256*1024*1024) + 1024*1024
	err = operation.WithVolumeServerClient(true, peer, c.vs.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		has := func(n *needle.Needle) (bool, error) {
			stalled.Reset(c.stallTimeout)
			there, err := replicaHas(ctx, client, u.Volume.Id, n)
			stalled.Stop()
			return there, cmp.Or(err, c.vs.CheckMaintenanceMode())
		}
		stream, err := client.VolumeIncrementalCopy(ctx, &volume_server_pb.VolumeIncrementalCopyRequest{VolumeId: uint32(u.Volume.Id), SinceNs: since})
		var dat []byte
		var failed error
		for err == nil {
			stalled.Reset(c.stallTimeout)
			var resp *volume_server_pb.VolumeIncrementalCopyResponse
			resp, err = stream.Recv()
			stalled.Stop()
			if err != nil {
				break
			}
			c.mu.Lock()
			c.pulled += len(resp.FileContent)
			c.throttler.MaybeSlowdown(int64(len(resp.FileContent)))
			c.mu.Unlock()
			dat, err = storage.ForEachRecord(u.Volume.Id, append(dat, resp.FileContent...), maxSize, func(n *needle.Needle) {
				if err := u.Apply(n, has); err != nil && failed == nil {
					failed = fmt.Errorf("needle %s: %w", n.Id, err)
				}
			})
		}
		if err == io.EOF {
			whole, err = len(dat) == 0, nil
		}
		return errors.Join(failed, err, context.Cause(ctx))
	})
	return whole, err
}

// replicaHas tells whether n is what the other replica has now, or if n is a
// delete, whether it has the needle at all.
func replicaHas(ctx context.Context, client volume_server_pb.VolumeServerClient, vid needle.VolumeId, n *needle.Needle) (bool, error) {
	now, err := client.VolumeNeedleStatus(ctx, &volume_server_pb.VolumeNeedleStatusRequest{VolumeId: uint32(vid), NeedleId: uint64(n.Id)})
	if err != nil {
		msg := status.Convert(err).Message() // older servers have no code for it
		if strings.HasPrefix(msg, "needle not found") || msg == storage.ErrorNotFound.Error() || msg == storage.ErrorDeleted.Error() {
			err = nil
		}
		return false, err
	}
	return n.Size == 0 || now.Cookie == uint32(n.Cookie) && now.Size == uint32(n.Size) && now.Crc == n.Checksum.Value(), nil
}
