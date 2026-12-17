package main

import (
	"errors"
	"time"

	"github.com/seaweedfs/seaweed-block/core/host/volume"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/storage"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// replicaStoreQueryTimeout bounds the holder's GetReplicaStore read before
// its durable open.
const replicaStoreQueryTimeout = 10 * time.Second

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
//	error, no gRPC peer reported    refuse 75            refuse 75 (both master_unreachable)
//	error / timeout                 refuse 75            refuse 75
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
		if errors.Is(err, volume.ErrMasterUnreachable) {
			return storeAdmission{}, &workspaceExit{code: exitWorkspaceRetry, reason: "master_unreachable",
				detail: "gRPC reported no peer for the failed store-record request (" + err.Error() + "); check the blockmaster address, process and network, and the certificates if using TLS; nothing was written, and exit 75 requests a retry"}
		}
		return storeAdmission{}, &workspaceExit{code: exitWorkspaceRetry, reason: "store_record_unreadable",
			detail: "gRPC reported a peer, but the store-record request failed (" + err.Error() + "); check this error and the blockmaster or proxy logs; nothing was written, and exit 75 requests a retry"}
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
