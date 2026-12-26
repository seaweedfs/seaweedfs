package layout

// HeadWriteCause names why a HEAD is written: one value per row of the HEAD
// writer census, and nothing else. Every write of a HEAD (the conditional
// update, the exclusive create and the tombstone) takes one, so a writer
// without a census row does not compile.
type HeadWriteCause string

// The census rows. A new HEAD writer needs a new row here, in the census
// test and in the design's table.
const (
	CauseListPublish          HeadWriteCause = "list-publish"
	CauseListAdvance          HeadWriteCause = "list-advance"
	CauseSnapshotDeleteIntent HeadWriteCause = "snapshot-delete-intent"
	// CauseCreate: a new volume's or restore target's first HEAD.
	CauseCreate HeadWriteCause = "create"
	// CauseClaim: a holder's claim at attach (layout.Start).
	CauseClaim HeadWriteCause = "claim"
	// CauseStartRestart: a same-disk restart of the holder: one write of its
	// own on the validated generation that ends any activity the previous
	// process left open and advances it, so every later write of the previous
	// process fails.
	CauseStartRestart HeadWriteCause = "start-restart"
	// CauseRecover: an operator's restore of a Live record whose holder is
	// gone: the third form of the opening; the one write that raises the
	// history number.
	CauseRecover HeadWriteCause = "recover"
	// CauseSessionBegin: a cut opens its snap session.
	CauseSessionBegin HeadWriteCause = "session-begin"
	// CauseSessionRollback: before opening a session, the holder rolls
	// back one of its own that this process does not hold.
	CauseSessionRollback HeadWriteCause = "session-rollback"
	// CauseCommit: a cut's commit (also naming a snapshot, or the detach
	// seal).
	CauseCommit HeadWriteCause = "commit"
	// CauseSnapshotUnchanged: a snapshot of an image with nothing to cut.
	CauseSnapshotUnchanged HeadWriteCause = "snapshot-unchanged"
	// CauseStopAbort: the settlement of a failed or unknown stop ends its
	// open session.
	CauseStopAbort HeadWriteCause = "stop-abort"
	// CauseCleanBegin and CauseCleanEnd: the holder's cleaning session.
	CauseCleanBegin HeadWriteCause = "clean-begin"
	CauseCleanEnd   HeadWriteCause = "clean-end"
	// CauseSnapshotRetire: retention retires an expired snapshot.
	CauseSnapshotRetire HeadWriteCause = "snapshot-retire"
	// CauseSnapshotDelete: an operator deletes a snapshot.
	CauseSnapshotDelete HeadWriteCause = "snapshot-delete"
	// CauseDependentAdd: a restore records its target on the source.
	CauseDependentAdd HeadWriteCause = "dependent-add"
	// CauseDeleteMarking and CauseDeleteDone: a volume delete's two HEAD
	// states.
	CauseDeleteMarking HeadWriteCause = "delete-marking"
	CauseDeleteDone    HeadWriteCause = "delete-done"
	// CauseDependentRelease: a target's delete, or the operator's release,
	// removes the target from the source's dependents.
	CauseDependentRelease HeadWriteCause = "dependent-release"
	// CauseTombstone: the operator's release of a target with no HEAD.
	CauseTombstone HeadWriteCause = "tombstone"
	// CausePublish: a Detached named volume becomes a published image.
	CausePublish HeadWriteCause = "publish"
)

// HeadWriteCauses is the census: every cause, in table order.
var HeadWriteCauses = []HeadWriteCause{
	CauseListPublish, CauseListAdvance,
	CauseSnapshotDeleteIntent,
	CauseCreate, CauseClaim, CauseStartRestart, CauseRecover,
	CauseSessionBegin, CauseSessionRollback, CauseCommit, CauseSnapshotUnchanged,
	CauseStopAbort, CauseCleanBegin, CauseCleanEnd, CauseSnapshotRetire,
	CauseSnapshotDelete, CauseDependentAdd, CauseDeleteMarking, CauseDeleteDone,
	CauseDependentRelease, CauseTombstone, CausePublish,
}

// Known reports whether c is a census row. The store refuses any other: a
// cause cast from an arbitrary string is not a writer the census knows.
func (c HeadWriteCause) Known() bool {
	for _, k := range HeadWriteCauses {
		if c == k {
			return true
		}
	}
	return false
}
