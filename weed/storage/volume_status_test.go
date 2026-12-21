package storage

import (
	"os"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
)

// The heartbeat reads every writable volume twice per pulse. A write holds the
// volume's dataFileAccessLock for its whole append, which under memory
// pressure takes seconds, so a heartbeat that waited for each write in turn
// went silent past the master's timeout and the master dropped the server.
func TestStatusReadsDoNotWaitForAWriteInProgress(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	location := &DiskLocation{volumes: map[needle.VolumeId]*Volume{v.Id: v}}
	v.location = location
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	const sizeLimit = 1 << 30
	idle := location.UnUsedSpace(sizeLimit)
	if _, m := v.ToVolumeInformationMessage(nil); m == nil || m.FileCount != 3 {
		t.Fatalf("status before the write = %+v, want 3 files", m)
	}

	// A write in progress: the locks syncWrite holds while it appends. Released
	// on every exit, so a failing check does not leave v.Close waiting.
	v.dataFileSyncLock.Lock()
	v.dataFileAccessLock.Lock()
	endWrite := sync.OnceFunc(func() {
		v.dataFileAccessLock.Unlock()
		v.dataFileSyncLock.Unlock()
	})
	defer endWrite()
	if _, _, _, err := v.doWriteRequest(newRandomNeedle(4), true, false); err != nil {
		t.Fatalf("write 4: %v", err)
	}

	type status struct {
		message *master_pb.VolumeInformationMessage
		unused  uint64
	}
	reported := make(chan status, 1)
	go func() {
		unused := location.UnUsedSpace(sizeLimit)
		_, m := v.ToVolumeInformationMessage(nil)
		reported <- status{m, unused}
	}()
	var during status
	select {
	case during = <-reported:
	case <-time.After(5 * time.Second):
		endWrite()
		t.Fatal("status read waited for the write in progress")
	}
	if m := during.message; m == nil || m.FileCount != 3 {
		t.Fatalf("status during the write = %+v, want the volume as last read, 3 files", m)
	}
	if during.unused != idle {
		t.Fatalf("unused space during the write = %d, want %d as last read", during.unused, idle)
	}

	endWrite()
	// The read skipped during the write runs once the write is done, and
	// keeps what it found.
	deadline := time.Now().Add(5 * time.Second)
	for {
		v.statusLock.Lock()
		known := v.known
		v.statusLock.Unlock()
		if known != nil && known.status.fileCount == 4 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatal("the status read after the write did not finish")
		}
		time.Sleep(time.Millisecond)
	}

	// The next write in progress reports the volume as that read found it.
	v.dataFileAccessLock.Lock()
	_, m := v.ToVolumeInformationMessage(nil)
	unused := location.UnUsedSpace(sizeLimit)
	v.dataFileAccessLock.Unlock()
	if m == nil || m.FileCount != 4 {
		t.Fatalf("status during the next write = %+v, want 4 files", m)
	}
	if unused >= idle {
		t.Fatalf("unused space during the next write = %d, want less than %d", unused, idle)
	}
}

// A volume nothing has read yet has no status to report but its own, so the
// first read waits for the write in progress.
func TestFirstStatusReadWaitsForTheVolume(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	v.location = &DiskLocation{}

	v.dataFileAccessLock.Lock()
	reported := make(chan *master_pb.VolumeInformationMessage, 1)
	go func() {
		_, m := v.ToVolumeInformationMessage(nil)
		reported <- m
	}()
	select {
	case m := <-reported:
		v.dataFileAccessLock.Unlock()
		t.Fatalf("first status read did not wait: %+v", m)
	case <-time.After(100 * time.Millisecond):
	}
	v.dataFileAccessLock.Unlock()
	select {
	case m := <-reported:
		if m == nil || m.Id != uint32(v.Id) {
			t.Fatalf("first status = %+v, want volume %d", m, v.Id)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first status read never finished")
	}
}

// A closed volume is not reported from what was read before it closed.
func TestClosedVolumeIsNotReportedFromAnEarlierRead(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	v.location = &DiskLocation{}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, m := v.ToVolumeInformationMessage(nil); m == nil {
		t.Fatal("open volume not reported")
	}
	v.Close()
	if _, m := v.ToVolumeInformationMessage(nil); m != nil {
		t.Fatalf("closed volume reported as %+v", m)
	}
	// Held by a writer, the volume still has no earlier read to fall back on.
	v.dataFileAccessLock.Lock()
	v.statusLock.Lock()
	known := v.known
	v.statusLock.Unlock()
	v.dataFileAccessLock.Unlock()
	if known != nil {
		t.Fatalf("closed volume keeps %+v to report", known.status)
	}
}

// A volume being closed holds dataFileAccessLock while it syncs its files,
// with closed already set. A status read in that window, as when unloading
// races the heartbeat's DropUnreportedVolumes, waits for the close instead of
// reporting the volume as read before.
func TestClosingVolumeIsNotReportedFromAnEarlierRead(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	v.location = &DiskLocation{}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	if _, m := v.ToVolumeInformationMessage(nil); m == nil {
		t.Fatal("open volume not reported")
	}

	// What doClose holds, and has set, while it syncs the files.
	v.dataFileAccessLock.Lock()
	v.closed.Store(true)
	reported := make(chan *master_pb.VolumeInformationMessage, 1)
	go func() {
		_, m := v.ToVolumeInformationMessage(nil)
		reported <- m
	}()
	select {
	case m := <-reported:
		v.dataFileAccessLock.Unlock()
		t.Fatalf("status read during the close reported %+v from an earlier read", m)
	case <-time.After(100 * time.Millisecond):
	}
	// The close finishes: the files are gone.
	nm, backend := v.nm, v.DataBackend
	v.nm, v.DataBackend = nil, nil
	v.dataFileAccessLock.Unlock()
	select {
	case m := <-reported:
		if m != nil {
			t.Fatalf("closed volume reported as %+v", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("status read during the close never finished")
	}
	nm.Close()
	backend.Close()
}

// The heartbeat picks the volumes it deletes for expiry from the status last
// read, which does not wait for a write in progress, and from the modified
// time, which that write renews only once it is done. A volume it finds
// expired while a write holds it is kept for that heartbeat, without the
// delete waiting for the write under the location's volumesLock, and a write
// that lands before the next delete keeps it for good: the client was told
// the write succeeded.
func TestExpiredVolumeWrittenDuringTheHeartbeatIsKept(t *testing.T) {
	const sizeLimit = 30 << 30
	store := newTestStore(t, 1)
	store.SetVolumeSizeLimit(sizeLimit)
	location := store.Locations[0]
	v := mountTestVolume(t, location, 1, "")
	v.Ttl = &needle.TTL{Count: 1, Unit: needle.Minute}
	fillTestVolume(t, v)
	if _, m := v.ToVolumeInformationMessage(nil); m == nil {
		t.Fatal("volume not reported")
	}
	v.lastModifiedTsSeconds = uint64(time.Now().Add(-time.Hour).Unix())

	// A write in progress: the locks syncWrite holds while it appends.
	v.dataFileSyncLock.Lock()
	v.dataFileAccessLock.Lock()
	endWrite := sync.OnceFunc(func() {
		v.dataFileAccessLock.Unlock()
		v.dataFileSyncLock.Unlock()
	})
	defer endWrite()

	// What CollectHeartbeat decides from while the write holds the volume.
	_, m := v.ToVolumeInformationMessage(nil)
	if m == nil || !v.expired(m.Size, sizeLimit) || !v.expiredLongEnough(MAX_TTL_VOLUME_REMOVAL_DELAY) {
		t.Fatalf("the heartbeat would not delete the volume, reported as %+v", m)
	}
	type result struct {
		deleted bool
		err     error
	}
	deleteExpired := func() chan result {
		deleting := make(chan result, 1)
		go func() {
			location.volumesLock.Lock()
			defer location.volumesLock.Unlock()
			deleted, err := location.deleteExpiredVolumeById(v.Id, sizeLimit)
			deleting <- result{deleted, err}
		}()
		return deleting
	}
	var r result
	select {
	case r = <-deleteExpired():
	case <-time.After(5 * time.Second):
		endWrite()
		t.Fatal("the delete waited for the write in progress")
	}
	if r.deleted || r.err != nil {
		t.Fatalf("delete during the write = %+v, want the volume kept", r)
	}
	if v.isCompactionInProgress.Load() {
		t.Fatal("the delete kept the volume claimed")
	}

	// The write lands, renewing the volume's TTL, before the next heartbeat.
	n := newRandomNeedle(2)
	n.LastModified = uint64(time.Now().Unix())
	if _, _, _, err := v.doWriteRequest(n, true, false); err != nil {
		t.Fatalf("write 2: %v", err)
	}
	endWrite()

	// A delete that still goes by the earlier status checks the volume live.
	select {
	case r = <-deleteExpired():
	case <-time.After(5 * time.Second):
		t.Fatal("the delete never finished")
	}
	if r.deleted || r.err != nil {
		t.Fatalf("delete after the write = %+v, want the volume kept", r)
	}
	if found, ok := location.FindVolume(v.Id); !ok || found != v {
		t.Fatal("the written volume was unmounted")
	}
	if v.closed.Load() {
		t.Fatal("the written volume was closed")
	}
	if _, err := os.Stat(v.FileName(".dat")); err != nil {
		t.Fatalf("the written volume's .dat: %v", err)
	}
}

// A volume past its TTL and removal delay that no write holds is deleted by
// the heartbeat that finds it so.
func TestExpiredVolumeIsDeletedByTheHeartbeat(t *testing.T) {
	const sizeLimit = 30 << 30
	store := newTestStore(t, 1)
	store.SetVolumeSizeLimit(sizeLimit)
	location := store.Locations[0]
	v := mountTestVolume(t, location, 1, "")
	v.Ttl = &needle.TTL{Count: 1, Unit: needle.Minute}
	fillTestVolume(t, v)
	v.lastModifiedTsSeconds = uint64(time.Now().Add(-time.Hour).Unix())
	dat := v.FileName(".dat")

	heartbeat := store.CollectHeartbeat()
	for _, m := range heartbeat.Volumes {
		if m.Id == uint32(v.Id) {
			t.Fatalf("expired volume reported as %+v", m)
		}
	}
	if _, ok := location.FindVolume(v.Id); ok {
		t.Fatal("expired volume still mounted")
	}
	if _, err := os.Stat(dat); !os.IsNotExist(err) {
		t.Fatalf("expired volume's .dat: %v, want it removed", err)
	}
}

// A write landing on a TTL volume past its TTL renews it once done, and the
// heartbeat no longer waits for it. Taken for expired, the volume went
// unreported for the pulse, its locations dropped by the master, though the
// write kept it.
func TestExpiredVolumeBeingWrittenIsReported(t *testing.T) {
	const sizeLimit = 30 << 30
	for name, expiredFor := range map[string]time.Duration{
		"within the removal delay": 2 * time.Minute,
		"past the removal delay":   time.Hour,
	} {
		for phase, inFsync := range map[string]bool{"appending": false, "in fsync": true} {
			t.Run(name+" "+phase, func(t *testing.T) {
				store := newTestStore(t, 1)
				store.SetVolumeSizeLimit(sizeLimit)
				location := store.Locations[0]
				v := mountTestVolume(t, location, 1, "")
				v.Ttl = &needle.TTL{Count: 1, Unit: needle.Hour}
				fillTestVolume(t, v)
				if _, m := v.ToVolumeInformationMessage(nil); m == nil {
					t.Fatal("volume not reported")
				}
				v.lastModifiedTsSeconds = uint64(time.Now().Add(-time.Hour - expiredFor).Unix())

				// A write in progress: the locks syncWrite holds while it appends,
				// and the one it keeps while it fsyncs.
				v.dataFileSyncLock.Lock()
				if !inFsync {
					v.dataFileAccessLock.Lock()
				}
				endWrite := sync.OnceFunc(func() {
					if !inFsync {
						v.dataFileAccessLock.Unlock()
					}
					v.dataFileSyncLock.Unlock()
				})
				defer endWrite()

				collected := make(chan *master_pb.Heartbeat, 1)
				go func() { collected <- store.CollectHeartbeat() }()
				var heartbeat *master_pb.Heartbeat
				select {
				case heartbeat = <-collected:
				case <-time.After(5 * time.Second):
					endWrite()
					t.Fatal("the heartbeat waited for the write in progress")
				}
				endWrite()

				if !slices.ContainsFunc(heartbeat.Volumes, func(m *master_pb.VolumeInformationMessage) bool {
					return m.Id == uint32(v.Id)
				}) {
					t.Fatal("volume being written not reported")
				}
				if _, ok := location.FindVolume(v.Id); !ok {
					t.Fatal("volume being written unmounted")
				}
			})
		}
	}
}

// gatedStatBackend holds the next GetStat once armed, so a test can keep a
// status read inside the volume's read lock.
type gatedStatBackend struct {
	backend.BackendStorageFile
	armed   atomic.Bool
	entered chan struct{}
	gate    chan struct{}
}

func (b *gatedStatBackend) GetStat() (int64, time.Time, error) {
	if b.armed.CompareAndSwap(true, false) {
		close(b.entered)
		<-b.gate
	}
	return b.BackendStorageFile.GetStat()
}

// A write can queue for the volume while the background status read holds
// it. A status read during that write found that read under way and started
// none, though it came before the write, so nothing read the volume once the
// write was done, and status reads during later writes reported the volume
// from before it.
func TestStatusReadDuringAWriteQueuedBehindARefreshIsRefreshedAfterIt(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	v.location = &DiskLocation{}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write: %v", err)
	}
	gated := &gatedStatBackend{BackendStorageFile: v.DataBackend, entered: make(chan struct{}), gate: make(chan struct{})}
	v.DataBackend = gated
	openGate := sync.OnceFunc(func() { close(gated.gate) })
	defer openGate()
	if _, m := v.ToVolumeInformationMessage(nil); m == nil {
		t.Fatal("volume not reported")
	}

	// A status read during a write starts a background read, which holds the
	// volume's read lock once the write is done.
	v.dataFileAccessLock.Lock()
	if _, m := v.ToVolumeInformationMessage(nil); m == nil {
		v.dataFileAccessLock.Unlock()
		t.Fatal("volume not reported during the first write")
	}
	gated.armed.Store(true)
	v.dataFileAccessLock.Unlock()
	select {
	case <-gated.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("the background read never ran")
	}

	// The next write queues for the volume behind that read.
	locked, release := make(chan struct{}), make(chan struct{})
	// Released on every exit, so a failed check does not leave the writer
	// holding the volume that the deferred Close waits for.
	releaseWriter := sync.OnceFunc(func() { close(release) })
	defer releaseWriter()
	go func() {
		v.dataFileAccessLock.Lock()
		close(locked)
		<-release
		v.dataFileAccessLock.Unlock()
	}()
	deadline := time.Now().Add(5 * time.Second)
	for v.dataFileAccessLock.TryRLock() {
		v.dataFileAccessLock.RUnlock()
		if time.Now().After(deadline) {
			t.Fatal("the second write never queued")
		}
		time.Sleep(time.Millisecond)
	}
	if _, m := v.ToVolumeInformationMessage(nil); m == nil {
		t.Fatal("volume not reported during the second write")
	}

	openGate()
	select {
	case <-locked:
	case <-time.After(5 * time.Second):
		t.Fatal("the second write never got the volume")
	}
	written := time.Now()
	releaseWriter()

	// The volume is read again once the second write is done.
	deadline = time.Now().Add(5 * time.Second)
	for {
		v.statusLock.Lock()
		readAt := v.knownAt
		v.statusLock.Unlock()
		if readAt.After(written) {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("the volume was last read at %v, before the second write was done at %v", readAt, written)
		}
		time.Sleep(time.Millisecond)
	}
}

// A compaction commit reads the volume before it starts, and that read is the
// one a write right after the commit would get reported: the size, revision
// and deleted counts from before the commit.
func TestStatusAfterCommitIsNotTheOneReadBeforeIt(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	v.location = &DiskLocation{}
	for i := uint64(1); i <= 3; i++ {
		if _, _, _, err := v.writeNeedle2(newRandomNeedle(i), true, false, false); err != nil {
			t.Fatalf("write %d: %v", i, err)
		}
	}
	if _, err := v.deleteNeedle2(newEmptyNeedle(2), false); err != nil {
		t.Fatalf("delete: %v", err)
	}
	_, before := v.ToVolumeInformationMessage(nil)
	if before == nil || before.DeleteCount != 1 || before.CompactRevision != 0 {
		t.Fatalf("status before the commit = %+v, want 1 deleted at revision 0", before)
	}
	if err := v.CompactByIndex(nil); err != nil {
		t.Fatalf("compact: %v", err)
	}
	if err := v.CommitCompact(); err != nil {
		t.Fatalf("commit: %v", err)
	}

	// A write right after the commit.
	v.dataFileAccessLock.Lock()
	reported := make(chan *master_pb.VolumeInformationMessage, 1)
	go func() {
		_, m := v.ToVolumeInformationMessage(nil)
		reported <- m
	}()
	select {
	case m := <-reported:
		v.dataFileAccessLock.Unlock()
		t.Fatalf("status during the write after the commit = %+v, read before the commit", m)
	case <-time.After(100 * time.Millisecond):
	}
	v.dataFileAccessLock.Unlock()
	select {
	case m := <-reported:
		if m == nil || m.DeleteCount != 0 || m.CompactRevision != 1 || m.Size >= before.Size {
			t.Fatalf("status after the commit = %+v, want 0 deleted at revision 1, smaller than %d", m, before.Size)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("status read after the commit never finished")
	}
}

// A heartbeat stream's first report reads the volumes, not a status kept from
// before the connection: writes landed while no master heard from the server,
// and a new leader checks the file ids of a first report against the ids other
// masters recorded.
func TestFirstReportOfAStreamWaitsForTheVolume(t *testing.T) {
	dir := t.TempDir()
	v, err := NewVolume(dir, dir, "", 1, NeedleMapInMemory, &super_block.ReplicaPlacement{}, &needle.TTL{}, 0, needle.GetCurrentVersion(), 0, 0)
	if err != nil {
		t.Fatalf("volume creation: %v", err)
	}
	defer v.Close()
	location := &DiskLocation{volumes: map[needle.VolumeId]*Volume{v.Id: v}}
	v.location = location
	s := &Store{Locations: []*DiskLocation{location}}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(1), true, false, false); err != nil {
		t.Fatalf("write 1: %v", err)
	}
	if _, m := v.ToVolumeInformationMessage(nil); m == nil || m.FileCount != 1 {
		t.Fatalf("status before the reconnect = %+v, want 1 file", m)
	}
	if _, _, _, err := v.writeNeedle2(newRandomNeedle(2), true, false, false); err != nil {
		t.Fatalf("write 2: %v", err)
	}

	s.ResetVolumeReporting()
	v.dataFileAccessLock.Lock()
	endWrite := sync.OnceFunc(v.dataFileAccessLock.Unlock)
	defer endWrite()
	reported := make(chan *master_pb.VolumeInformationMessage, 1)
	go func() {
		_, m := v.ToVolumeInformationMessage(nil)
		reported <- m
	}()
	select {
	case m := <-reported:
		endWrite()
		t.Fatalf("first report of the stream did not wait: %+v", m)
	case <-time.After(100 * time.Millisecond):
	}
	endWrite()
	select {
	case m := <-reported:
		if m == nil || m.FileCount != 2 {
			t.Fatalf("first report of the stream = %+v, want 2 files", m)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("first report of the stream never finished")
	}
}
