package storage

import (
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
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
	// The read skipped during the write runs once the write is done.
	deadline := time.Now().Add(5 * time.Second)
	for v.refreshing.Load() {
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
