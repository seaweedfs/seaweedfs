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
	CauseRepairDeleteIntent   HeadWriteCause = "repair-delete-intent"
	CauseSnapshotDeleteIntent HeadWriteCause = "snapshot-delete-intent"
	// CauseCreate: a new volume's or restore target's first HEAD.
	CauseCreate HeadWriteCause = "create"
	// CauseClaim: a holder's claim at attach (layout.Start).
	CauseClaim HeadWriteCause = "claim"
	// CauseStartRollbackSnap: attach finds its own snap session open.
	CauseStartRollbackSnap HeadWriteCause = "start-rollback-snap"
	// CauseStartRollbackClean: attach finds its own clean session open.
	CauseStartRollbackClean HeadWriteCause = "start-rollback-clean"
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
)

// HeadWriteCauses is the census: every cause, in table order.
var HeadWriteCauses = []HeadWriteCause{
	CauseListPublish, CauseListAdvance, CauseRepairDeleteIntent,
	CauseSnapshotDeleteIntent,
	CauseCreate, CauseClaim, CauseStartRollbackSnap, CauseStartRollbackClean,
	CauseSessionBegin, CauseSessionRollback, CauseCommit, CauseSnapshotUnchanged,
	CauseStopAbort, CauseCleanBegin, CauseCleanEnd, CauseSnapshotRetire,
	CauseSnapshotDelete, CauseDependentAdd, CauseDeleteMarking, CauseDeleteDone,
	CauseDependentRelease, CauseTombstone,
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
