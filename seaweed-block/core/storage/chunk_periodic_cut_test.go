package storage

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"
)

// A periodic cut decided before another cut completed is skipped; decided
// after the last cut, it cuts.
func TestChunkPeriodicCut_SkipsAfterANewerCut(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	layer := mustAttach(t, s, f, ctConfig(1))
	pc, ok := layer.(ChunkPeriodicCutter)
	if !ok {
		t.Fatal("the chunk layer has no periodic cut")
	}
	w := newWriteLog()
	w.write(t, s, 2, 0x22)
	decided := layer.Stats().CutSeq                    // the timer decides here...
	if _, err := layer.Cut(ctTimeout(t)); err != nil { // ...then another cut completes first
		t.Fatal(err)
	}
	w.write(t, s, 9, 0x29)
	casBefore := f.stats().cas
	if _, skipped, err := pc.CutUnlessCutSince(ctTimeout(t), decided); err != nil || !skipped {
		t.Fatalf("periodic cut decided before a newer cut: skipped=%v err=%v; want skipped", skipped, err)
	}
	if f.stats().cas != casBefore {
		t.Fatal("a skipped periodic cut published")
	}
	r, skipped, err := pc.CutUnlessCutSince(ctTimeout(t), layer.Stats().CutSeq)
	if err != nil || skipped || r.Noop {
		t.Fatalf("periodic cut decided after the last cut: skipped=%v noop=%v err=%v; want a cut", skipped, r.Noop, err)
	}
	if f.stats().cas != casBefore+1 {
		t.Fatalf("CAS calls %d -> %d; want one", casBefore, f.stats().cas)
	}
}

// Cuts are ordered by CutSeq, not by their wall stamps: a newer cut whose
// stamp reads earlier than the one the timer decided on (a backward clock
// step between them) still makes the stale periodic decision skip.
func TestChunkPeriodicCut_SkipsANewerCutWithAnOlderStamp(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	layer := mustAttach(t, s, f, ctConfig(1))
	pc := layer.(ChunkPeriodicCutter)
	impl := layer.(*chunkLayerImpl)
	w := newWriteLog()
	w.write(t, s, 2, 0x22)
	if _, err := layer.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	decided, decidedNs := layer.Stats().CutSeq, layer.Stats().LastCutNs
	w.write(t, s, 5, 0x25)
	if _, err := layer.Cut(ctTimeout(t)); err != nil { // a newer cut completes...
		t.Fatal(err)
	}
	impl.stMu.Lock()
	impl.stats.LastCutNs = decidedNs - int64(time.Hour) // ...stamped by a clock stepped back an hour
	impl.stMu.Unlock()
	w.write(t, s, 9, 0x29)
	casBefore := f.stats().cas
	if _, skipped, err := pc.CutUnlessCutSince(ctTimeout(t), decided); err != nil || !skipped {
		t.Fatalf("stale periodic decision after a newer cut with an older stamp: skipped=%v err=%v; want skipped", skipped, err)
	}
	if f.stats().cas != casBefore {
		t.Fatal("the stale periodic decision published")
	}
}

// The timer's cut runs through CutUnlessCutSince. A stop preempts it there
// too, and then takes its own cut at once, which uploads every chunk again.
func TestChunkPeriodicCut_IsPreemptedByAStop(t *testing.T) {
	s, _ := newChunkTestStore(t)
	f := newFakeChunkRemote()
	f.putGate = make(chan struct{})
	answerPuts := sync.OnceFunc(func() { close(f.putGate) })
	defer answerPuts()
	layer := mustAttach(t, s, f, ctConfig(1))
	w := newWriteLog()
	w.write(t, s, 2, 0x22)
	w.write(t, s, ctChunkBlocks+2, 0x33)
	timer := make(chan error, 1)
	go func() {
		_, _, err := layer.(ChunkPeriodicCutter).CutUnlessCutSince(WithScheduledCut(ctTimeout(t)), layer.Stats().CutSeq)
		timer <- err
	}()
	select {
	case f.putGate <- struct{}{}: // the timer's cut has the capture lock, and one of its two uploads ends
	case err := <-timer:
		t.Fatalf("the timer's cut ended before an upload: %v", err)
	}
	if !PreemptScheduledCapture(layer) {
		t.Fatal("the timer's cut was not preempted")
	}
	if err := <-timer; !errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("the preempted cut: %v, want canceled before its deadline", err)
	}
	answerPuts()
	r, err := layer.Cut(ctTimeout(t))
	if err != nil || r.Noop {
		t.Fatalf("the stop's own cut: noop=%v err=%v; want a cut", r.Noop, err)
	}
	if r.Stats.UploadedChunks != 2 {
		t.Fatalf("the stop's own cut uploaded %d chunks, want both", r.Stats.UploadedChunks)
	}
}
