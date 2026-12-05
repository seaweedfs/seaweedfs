package main

import (
	"context"
	"errors"
	"time"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// replicaStoreQueryTimeout bounds the holder's GetReplicaStore read before
// its durable open.
const replicaStoreQueryTimeout = 10 * time.Second

// replicaStoreRetryEvery paces the store record read while blockmaster gives
// no reply, and replicaStoreWaitLogEvery its log line. Vars only so a test
// can shorten them.
var (
	replicaStoreRetryEvery   = 2 * time.Second
	replicaStoreWaitLogEvery = 30 * time.Second
)

// readReplicaStore reads the master's record of this replica's store. While
// blockmaster gives no reply (Unavailable, DeadlineExceeded, Canceled: no
// contact, as the master wait classes them) the process waits and reads
// again, with no bound, so a start during a master outage does not exit and
// burn the unit's start limit. It runs before the store is opened or
// created, so nothing is written meanwhile; waiting reports the wait (for
// /status) and the log repeats it every replicaStoreWaitLogEvery with the
// master's address and the time waited. Any answer, a credentials refusal, or
// ctx's end returns the last result.
func readReplicaStore(ctx context.Context, master string, read func(context.Context) (*control.GetReplicaStoreResponse, error), logf func(string, ...any), waiting func(bool)) (*control.GetReplicaStoreResponse, error) {
	var since, logged time.Time
	defer func() {
		if !since.IsZero() {
			waiting(false)
		}
	}()
	for {
		qctx, cancel := context.WithTimeout(ctx, replicaStoreQueryTimeout)
		rec, err := read(qctx)
		cancel()
		if err == nil || !storeRecordNoReply(err) || ctx.Err() != nil {
			if !since.IsZero() && ctx.Err() == nil {
				logf("blockvolume: the master at %s answered this replica's store record after %s", master, time.Since(since).Round(time.Second))
			}
			return rec, err
		}
		if since.IsZero() {
			since = time.Now()
			waiting(true)
		}
		if logged.IsZero() || time.Since(logged) >= replicaStoreWaitLogEvery {
			logged = time.Now()
			logf("blockvolume: waiting for the master at %s to answer this replica's store record: no reply for %s (%v); nothing is created or written meanwhile", master, time.Since(since).Round(time.Second), err)
		}
		select {
		case <-ctx.Done():
			return rec, err
		case <-time.After(replicaStoreRetryEvery):
		}
	}
}

// storeRecordNoReply says whether err is no reply from blockmaster.
func storeRecordNoReply(err error) bool {
	if errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled) {
		return true
	}
	switch status.Code(err) {
	case codes.Unavailable, codes.DeadlineExceeded, codes.Canceled:
		return true
	}
	return false
}

// storeAdmission is how the durable open may treat the local store: with
// mustExist it never creates one (a missing store is refused at the open
// itself), and a nonzero id is the store it must find.
type storeAdmission struct {
	mustExist bool
	id        storage.StoreID
}

// decideStoreAdmission decides how a plain walstore holder (a single-replica
// volume's, or a replicated volume's line primary) may open its local store
// from the master's record (GetReplicaStore) and whether a local store
// exists:
//
//	answer                          store present        store absent
//	no reply (waited out in-process by readReplicaStore; only a shutdown ends the wait)
//	other error                     refuse 75            refuse 75
//	older master (Unimplemented)    open as before       refuse 75 master_too_old
//	not listed                      open as before       refuse 75 volume_not_listed
//	listed, replicated, non-primary open or create (peer rebuild path, as before)
//	listed, creating                open or create       create
//	listed, ended, recorded id      open, must be id     refuse 78 store_lost
//	listed, ended, no recorded id   open, must exist     refuse 78 store_lost
//
// Only an explicit listed-and-creating (or replicated) answer may create.
func decideStoreAdmission(rec *control.GetReplicaStoreResponse, err error, localExists bool) (storeAdmission, *workspaceExit) {
	if err != nil {
		if status.Code(err) == codes.Unimplemented {
			if localExists {
				return storeAdmission{mustExist: true}, nil // an older master: the present store opens as before, never re-created
			}
			return storeAdmission{}, &workspaceExit{code: exitWorkspaceRetry, reason: "master_too_old",
				detail: "blockmaster does not answer this replica's store record (an older version) and the state directory has no store: upgrade blockmaster first; an empty state directory is never assumed new"}
		}
		return storeAdmission{}, &workspaceExit{code: exitWorkspaceRetry, reason: "store_record_unreadable",
			detail: "the master's record of this replica's store could not be read (" + err.Error() + "); nothing was written, and the start is retried"}
	}
	switch {
	case rec.GetListed() && rec.GetReplicated():
		return storeAdmission{}, nil
	case rec.GetListed() && rec.GetCreationEnded():
		id := storage.StoreIDFromBytes(rec.GetStoreId())
		if !localExists {
			return storeAdmission{mustExist: true, id: id}, &workspaceExit{code: exitWorkspaceSuperseded, reason: "store_lost", detail: lostStoreDetail}
		}
		return storeAdmission{mustExist: true, id: id}, nil
	case rec.GetListed():
		return storeAdmission{}, nil
	case localExists:
		return storeAdmission{mustExist: true}, nil // not listed: the present store opens, never re-created
	}
	return storeAdmission{}, &workspaceExit{code: exitWorkspaceRetry, reason: "volume_not_listed",
		detail: "the master does not list this volume and the state directory has no store: nothing is created"}
}
