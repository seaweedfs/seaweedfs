package storage

import (
	"context"
	"sync/atomic"
	"time"
)

// CutWorkSpan identifies diagnostic work that may be repeated by a cut retry.
// Spans include time spent before a failure; they never decide a cut outcome.
type CutWorkSpan uint8

const (
	CutManifestRead CutWorkSpan = iota
	CutSegmentWrites
	CutCommitCheck
	cutWorkSpanCount
)

type cutAttemptObservation struct {
	compared, staged, uploaded atomic.Int64
	// progress renews the attempt's host hold (set at its admission, before
	// any worker starts; nil without a budget).
	progress func()
	// yield asks the attempt's host hold whether to give its slot to a
	// waiting cut (set at its admission; nil without a yielding budget).
	yield  func() bool
	spans  [cutWorkSpanCount]atomic.Int64
	counts [cutWorkCountCount]atomic.Int64
}
type cutObservationKey struct{}

// shouldYield asks, at a staging batch boundary, whether the attempt gives
// its host slot to a waiting cut.
func (w *cutAttemptObservation) shouldYield() bool {
	return w != nil && w.yield != nil && w.yield()
}

// progressed reports one unit of the attempt's work to its host hold.
func (w *cutAttemptObservation) progressed() {
	if w != nil && w.progress != nil {
		w.progress()
	}
}

func cutObservation(ctx context.Context) *cutAttemptObservation {
	w, _ := ctx.Value(cutObservationKey{}).(*cutAttemptObservation)
	return w
}

// MeasureCutWork records elapsed work on return, including errors and
// cancellation. Outside a cut attempt it is a no-op. Adapter spans may nest.
func MeasureCutWork(ctx context.Context, span CutWorkSpan) func() {
	w := cutObservation(ctx)
	if w == nil || span >= cutWorkSpanCount {
		return func() {}
	}
	start := time.Now()
	return func() { w.spans[span].Add(time.Since(start).Nanoseconds()) }
}

// CutWorkCount identifies a counted unit of a cut attempt's manifest work:
// HEAD's roots and segments read (by the commit check and by any HEAD
// re-read), and the roots and segments actually sent (an acknowledged
// create; an object already present sends nothing) with their bytes. Each is
// counted when it completes, so an attempt that fails keeps what it did.
type CutWorkCount uint8

const (
	CountRootReads CutWorkCount = iota
	CountSegmentReads
	CountRootWrites
	CountSegmentWrites
	CountManifestBytesWritten
	cutWorkCountCount
)

// CountCutWork adds n to a count of this cut attempt. Outside a cut attempt
// it is a no-op.
func CountCutWork(ctx context.Context, c CutWorkCount, n int64) {
	if w := cutObservation(ctx); w != nil && c < cutWorkCountCount {
		w.counts[c].Add(n)
	}
}

// ObserveCutWork returns ctx carrying a fresh cut-attempt observation and a
// reader of its counts, for a caller that drives a remote outside a cut (a
// test of the remote's counting).
func ObserveCutWork(ctx context.Context) (context.Context, func(CutWorkCount) int64) {
	w := &cutAttemptObservation{}
	return context.WithValue(ctx, cutObservationKey{}, w), func(c CutWorkCount) int64 {
		if c >= cutWorkCountCount {
			return 0
		}
		return w.counts[c].Load()
	}
}
