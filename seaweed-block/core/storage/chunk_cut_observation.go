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
	spans                      [cutWorkSpanCount]atomic.Int64
	counts                     [cutWorkCountCount]atomic.Int64
}
type cutObservationKey struct{}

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

// CutWorkCount identifies a counted unit of a cut's manifest work: the
// objects the commit read or wrote, and the bytes it wrote. Like the spans,
// counts include work repeated by a retry within one attempt.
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
