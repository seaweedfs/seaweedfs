package recovery

import (
	"bytes"
	"context"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/storage/memorywal"
)

// The historical test name is retained for CI selectors. A frame index is
// not a concurrency proof: an unblocked BASE can finish before WAL gets CPU.
// Hold BASE inside its first storage read, require WAL on the wire while it
// is held, then release BASE and require the complete successful session.
func TestC3_BaseWalParallel_FramesInterleave(t *testing.T) {
	const numBlocks, blockSize, seedN = 64, 1024, 30
	raw := memorywal.NewStore(numBlocks, blockSize)
	for lba := uint32(0); lba < seedN; lba++ {
		if _, err := raw.Write(lba, bytes.Repeat([]byte{byte(lba)}, blockSize)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := raw.Sync(); err != nil {
		t.Fatal(err)
	}
	primary := newBlockFirstReadStore(raw)
	primaryConn, replicaConn := net.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	runDone, readDone := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(primary.release) }) }
	t.Cleanup(func() {
		release()
		cancel()
		_ = primaryConn.Close()
		_ = replicaConn.Close()
		for _, worker := range []struct {
			name string
			done <-chan struct{}
		}{{"sender", runDone}, {"reader", readDone}} {
			select {
			case <-worker.done:
			case <-time.After(5 * time.Second):
				t.Errorf("%s did not join", worker.name)
			}
		}
	})
	walSeen := make(chan struct{})
	var walOnce sync.Once
	var baseFrames, walFrames int
	var readErr, runErr error
	var achieved uint64
	go func() {
		defer close(readDone)
		for {
			ft, payload, err := readFrame(replicaConn)
			if err != nil {
				readErr = err
				return
			}
			switch ft {
			case frameBaseBlock:
				baseFrames++
			case frameWALEntry:
				if _, _, _, _, err := decodeWALEntry(payload); err != nil {
					readErr = err
					return
				}
				walFrames++
				walOnce.Do(func() { close(walSeen) })
			case frameBarrierReq:
				readErr = writeFrame(replicaConn, frameBarrierResp, encodeBarrierResp(seedN))
				return
			}
		}
	}()
	coord := NewPeerShipCoordinator()
	if err := coord.StartSessionLegacyBand("r1", 7, 0, seedN); err != nil {
		// No sender owns the connection if admission fails.
		close(runDone)
		t.Fatal(err)
	}
	sender := NewSenderWithBacklogRelay(primary, coord, primaryConn, "r1")
	go func() { defer close(runDone); achieved, runErr = sender.Run(ctx, 7, 0, seedN) }()
	select {
	case <-primary.entered:
	case <-time.After(2 * time.Second):
		t.Fatal("BASE did not enter its held read")
	}
	select {
	case <-walSeen:
	case <-readDone:
		t.Fatalf("reader stopped before WAL progressed: %v", readErr)
	case <-time.After(2 * time.Second):
		t.Fatal("WAL made no progress while BASE was held")
	}
	release()
	select {
	case <-runDone:
	case <-time.After(5 * time.Second):
		t.Fatal("sender did not finish after BASE release")
	}
	select {
	case <-readDone:
	case <-time.After(5 * time.Second):
		t.Fatal("receiver did not finish")
	}
	if runErr != nil || readErr != nil || achieved != seedN || baseFrames != numBlocks || walFrames != seedN {
		t.Fatalf("session: sender=%v reader=%v achieved=%d BASE=%d WAL=%d", runErr, readErr, achieved, baseFrames, walFrames)
	}
}
