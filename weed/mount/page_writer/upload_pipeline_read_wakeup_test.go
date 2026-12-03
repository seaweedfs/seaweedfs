package page_writer

import (
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

const wakeupTestChunkSize = 2 * 1024 * 1024

// parkedUploads returns the goroutine ids of the uploads waiting on
// readerCountCond. The wait keeps no state to look at, so the goroutines'
// stack frames are the witness.
func parkedUploads() map[string]bool {
	buf := make([]byte, 1<<20)
	buf = buf[:runtime.Stack(buf, true)]
	parked := make(map[string]bool)
	for _, stack := range strings.Split(string(buf), "\n\n") {
		if strings.Contains(stack, "(*UploadPipeline).moveToSealed") && strings.Contains(stack, "sync.(*Cond).Wait") {
			parked[strings.Fields(stack)[1]] = true
		}
	}
	return parked
}

// parkedSince counts the uploads waiting on readerCountCond that were not
// waiting in before.
func parkedSince(before map[string]bool) int {
	parked := 0
	for id := range parkedUploads() {
		if !before[id] {
			parked++
		}
	}
	return parked
}

// parkUploads seals a gated chunk at each index while a read holds them, lets
// every upload finish, and returns once each of them waits on the read.
// Uploads that an earlier test left waiting are counted out, even when they
// go on in the meantime.
func parkUploads(t *testing.T, up *UploadPipeline, indexes ...LogicChunkIndex) []*gatedChunk {
	t.Helper()
	before := parkedUploads()
	chunks := make([]*gatedChunk, len(indexes))
	up.chunksLock.Lock()
	for i, index := range indexes {
		chunks[i] = newGatedChunk()
		up.moveToSealed(chunks[i], index)
	}
	up.chunksLock.Unlock()
	for _, c := range chunks {
		close(c.gate)
		<-c.saved
	}
	deadline := time.Now().Add(5 * time.Second)
	for parkedSince(before) < len(indexes) {
		if time.Now().After(deadline) {
			t.Fatalf("the %d uploads never waited on the read", len(indexes))
		}
		runtime.Gosched()
	}
	return chunks
}

// waitUploadsDone waits for each upload to drop its chunk, which it does only
// once it is past the read.
func waitUploadsDone(t *testing.T, chunks ...*gatedChunk) {
	t.Helper()
	deadline := time.Now().Add(3 * time.Second)
	for i, c := range chunks {
		for c.freeCount.Load() == 0 {
			if time.Now().After(deadline) {
				t.Fatalf("upload %d is still parked 3s after the read ended", i)
			}
			time.Sleep(5 * time.Millisecond)
		}
	}
}

// executorIdle checks that all n slots of the executor are free again. A
// parked upload keeps its slot, and a mount shares one executor between all
// of its files.
func executorIdle(t *testing.T, executor *util.LimitedConcurrentExecutor, n int) {
	t.Helper()
	started, release := make(chan struct{}, n), make(chan struct{})
	defer close(release)
	for i := 0; i < n; i++ {
		go executor.Execute(func() {
			started <- struct{}{}
			<-release
		})
	}
	for i := 0; i < n; i++ {
		select {
		case <-started:
		case <-time.After(3 * time.Second):
			t.Fatalf("only %d of the executor's %d slots are free", i, n)
		}
	}
}

// An upload that finishes while a read holds its chunk waits for the read to
// end, and must go on when it does. A read that ends before its dirty-page
// pass, because its chunk fetch failed or the request was interrupted, used to
// leave the upload parked for good, with the executor slot and the buffer it
// holds.
func TestUploadParkedOnAReadGoesOnWhenTheReadEnds(t *testing.T) {
	for _, tc := range []struct {
		name            string
		readsDirtyPages bool
	}{
		{"read that ended before its dirty-page pass", false},
		{"read that reached its dirty-page pass", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			executor := util.NewLimitedConcurrentExecutor(1)
			up := NewUploadPipeline(executor, wakeupTestChunkSize, nil, 16, "", nil)

			up.LockForRead(0, 4096)
			chunks := parkUploads(t, up, 0)
			if tc.readsDirtyPages {
				up.MaybeReadDataAt(make([]byte, 4096), 0, 0)
			}
			up.UnlockForRead(0, 4096)

			waitUploadsDone(t, chunks...)
			executorIdle(t, executor, 1)
		})
	}
}

// A read across a chunk boundary holds both chunks, and the uploads parked on
// either of them all go on when it ends.
func TestReadAcrossChunksReleasesEveryParkedUpload(t *testing.T) {
	executor := util.NewLimitedConcurrentExecutor(2)
	up := NewUploadPipeline(executor, wakeupTestChunkSize, nil, 16, "", nil)

	start, stop := int64(wakeupTestChunkSize-4096), int64(wakeupTestChunkSize+4096)
	up.LockForRead(start, stop)
	chunks := parkUploads(t, up, 0, 1)
	up.UnlockForRead(start, stop)

	waitUploadsDone(t, chunks...)
	executorIdle(t, executor, 2)
}
