package storage

import (
	"context"
	"errors"
	"time"
)

// Cut reasons: what started a cut. The durable scheduler names its own
// (level, periodic); a detach's cut is a pause, a cut a publication rides on
// is a snapshot, and any other is a command.
const (
	CutReasonLevel    = "level"
	CutReasonPeriodic = "periodic"
	CutReasonPause    = "pause"
	CutReasonSnapshot = "snapshot"
	CutReasonCommand  = "command"
)

type cutReasonKey struct{}

// WithCutReason names what started the cuts run under ctx.
func WithCutReason(ctx context.Context, reason string) context.Context {
	return context.WithValue(ctx, cutReasonKey{}, reason)
}

func cutReasonOf(ctx context.Context, detach bool) string {
	if r, _ := ctx.Value(cutReasonKey{}).(string); r != "" {
		return r
	}
	switch {
	case detach:
		return CutReasonPause
	case publishingCut(ctx):
		return CutReasonSnapshot
	}
	return CutReasonCommand
}

// CutAbortCause names an aborted cut's cause from its error: saver_capacity,
// free_space_unreadable, no_room_to_cut, local_room, cow_capacity, budget_revoked,
// upload, other (a copy-window abort with no named cause, a spill write
// error among them), or "" when err is not an abort. The one classifier of
// the status counters.
func CutAbortCause(err error) string {
	switch {
	case errors.Is(err, errCutSaverCapacity):
		return "saver_capacity"
	case errors.Is(err, errCutFreeUnreadable):
		return "free_space_unreadable"
	case errors.Is(err, errCutNoRoom):
		return "no_room_to_cut"
	case errors.Is(err, errCutLocalRoom):
		return "local_room"
	case errors.Is(err, errCutCOWCapacity):
		return "cow_capacity"
	case errors.Is(err, errCutBudgetRevoked):
		return "budget_revoked"
	case errors.Is(err, errCutUpload):
		return "upload"
	case errors.Is(err, errCutCOWAborted):
		return "other"
	}
	return ""
}

// CutAbortClass groups a cause for status: save_budget (cow_capacity,
// no_room_to_cut, free_space_unreadable, local_room), saver_slot, budget_revoked (the
// host COW budget), other (upload, unnamed, spill write errors).
func CutAbortClass(cause string) string {
	switch cause {
	case "":
		return ""
	case "cow_capacity", "no_room_to_cut", "free_space_unreadable", "local_room":
		return "save_budget"
	case "saver_capacity":
		return "saver_slot"
	case "budget_revoked":
		return "budget_revoked"
	}
	return "other"
}

// CutHasSaveCause reports a save cause ANYWHERE in a (joined) error: the
// save budget, the saver slot or the host COW budget (errors.Is over each
// of its six causes).
func CutHasSaveCause(err error) bool {
	for _, c := range []error{errCutCOWCapacity, errCutNoRoom, errCutFreeUnreadable, errCutLocalRoom, errCutSaverCapacity, errCutBudgetRevoked} {
		if errors.Is(err, c) {
			return true
		}
	}
	return false
}

// HeadLSN is the last LSN the local store gave (NextLSN - 1): with
// RemoteLSN, the log distance a level trigger reads. No Stats() call.
func (l *chunkLayerImpl) HeadLSN() uint64 {
	return l.s.NextLSN() - 1
}

// ChunkQuiet is a layer that reports the quiet opening.
type ChunkQuiet interface {
	// Quiet reports that the layer is idle by the periodic cut's own test
	// (no pending proposal, not all dirty, no dirty chunk, a known head
	// generation, H == P) AND the head is at its attach position: no guest
	// write has moved it since the opening. Only a reading of all of it is
	// quiet; the head only grows, so the first write ends it.
	Quiet() bool
}

// Quiet is ChunkQuiet's reading: the shared idle test and H == attach.
func (l *chunkLayerImpl) Quiet() bool {
	s := l.idleSample()
	return s.idle && s.h == s.at
}

// ChunkUnsaved is a layer that tells how long writes have been unsaved.
type ChunkUnsaved interface {
	// Unsaved looks whether anything is unsaved now (the periodic cut's idle
	// test) and returns the last moment at which nothing was, zero when none is
	// known, and when the layer was opened. The times are this process's
	// monotonic readings.
	Unsaved() (since, opened time.Time, saved bool)
}

// Unsaved is ChunkUnsaved's look. Its moment is read before the test, so every
// write answered before it is covered by what the test finds. A fenced layer's
// position says nothing of the volume.
func (l *chunkLayerImpl) Unsaved() (since, opened time.Time, saved bool) {
	now := time.Now()
	saved = !l.Fenced() && l.idleSample().idle
	l.stMu.Lock()
	defer l.stMu.Unlock()
	if saved && now.After(l.unprotectedSince) {
		l.unprotectedSince = now
	}
	return l.unprotectedSince, l.openedAt, saved
}

// BlockSize is the layer's block size (the unit of the log distance).
func (l *chunkLayerImpl) BlockSize() int { return l.blockSize }

// CutRunning reports whether a cut attempt of this layer is running now,
// without building Stats().
func (l *chunkLayerImpl) CutRunning() bool {
	l.stMu.Lock()
	defer l.stMu.Unlock()
	return l.currentCut != nil
}

// noteCutStartLocked counts a cut that started, by reason. l.stMu held.
func (l *chunkLayerImpl) noteCutStartLocked(reason string) {
	if l.stats.CutsStarted == nil {
		l.stats.CutsStarted = map[string]uint64{}
	}
	l.stats.CutsStarted[reason]++
}

// noteCutWorkLocked adds one attempt's logical payload uploaded and, for an
// aborted attempt, its totals. l.stMu held.
func (l *chunkLayerImpl) noteCutWorkLocked(uploadedChunks, savedChunks int64, barrier time.Time, err error, committed bool) {
	chunkBytes := uint64(l.blockSize) * l.chunkBlocks
	up := uint64(max(uploadedChunks, 0)) * chunkBytes
	l.stats.UploadedBytesTotal += up
	if err != nil {
		if class := CutAbortClass(CutAbortCause(err)); class != "" {
			if l.stats.CutsAbortedByClass == nil {
				l.stats.CutsAbortedByClass = map[string]uint64{}
			}
			l.stats.CutsAbortedByClass[class]++
			l.stats.AbortedUploadedBytes += up
			l.stats.AbortedSavedBytes += uint64(max(savedChunks, 0)) * chunkBytes
		}
	}
	if committed { // an aborted or no-op cut protects nothing new: unmoved
		l.unprotectedSince = barrier
	}
}

// idleTimerCut: a timer cut with nothing written since the last committed
// barrier (H == P, P read first: only a cut moves it, and this one holds
// the cut) and nothing dirty or pending takes no barrier and writes
// nothing. Any other cut runs: an explicit no-op cut is also the holder's
// authority read (it fences a foreign claim), and it ends its session on
// the record before it answers.
func (l *chunkLayerImpl) idleTimerCut(ctx context.Context, detach bool) (chunkCutResult, bool) {
	if cutReasonOf(ctx, detach) != CutReasonPeriodic {
		return chunkCutResult{}, false
	}
	s := l.idleSample()
	if !s.idle {
		return chunkCutResult{}, false
	}
	return chunkCutResult{H: s.h, Head: l.resultHead(s.head), Noop: true}, true
}

// idleState is one reading of the layer's idle test.
type idleState struct {
	idle bool      // nothing for a periodic cut to do
	h    uint64    // the head position read
	at   uint64    // the position at the attach
	head chunkHead // the HEAD the layer holds
}

// idleSample is the layer's ONE test of "a periodic cut has nothing to do":
// no pending proposal, not all dirty, no dirty chunk, a known head
// generation, and H == P (P read first: only a cut moves it). The periodic
// cut and the quiet opening both read it; neither keeps a copy.
func (l *chunkLayerImpl) idleSample() idleState {
	l.stMu.Lock()
	p, at := l.remoteLSN, l.headAtAttach
	clean := l.pending == nil && !l.allDirty && len(l.dirty) == 0 && l.head.Gen != 0
	head := copyHead(l.head)
	l.stMu.Unlock()
	// The store is sampled with stMu released (never stMu -> store).
	h := l.HeadLSN()
	return idleState{idle: clean && h == p, h: h, at: at, head: head}
}
