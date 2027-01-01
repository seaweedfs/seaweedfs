package weed_server

import (
	"bytes"
	"context"
	"errors"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// keptEntry tells which entries under a WORM rule a change may not touch.
type keptEntry func(rules filer.StorageRules, entry *filer.Entry) bool

func keptWriteOnce(rules filer.StorageRules, entry *filer.Entry) bool {
	return rules.WormEnforced(string(entry.FullPath), entry.WORMEnforcedAtTsNs)
}

// keptReadOnly is keptWriteOnce for files that were made read-only, which is what
// commits them. An S3 retention leaves the same stamp on an object that stays
// writable, and its end and its bypass are for the gateway to know. A directory
// counts only for the object it may hold.
func keptReadOnly(rules filer.StorageRules, entry *filer.Entry) bool {
	if entry.IsDirectory() && len(entry.GetChunks()) == 0 && len(entry.Content) == 0 && entry.Remote == nil {
		return false
	}
	return entry.Mode.Perm()&0222 == 0 && keptWriteOnce(rules, entry)
}

// errStoredWriteOnce is read only to clients, like a path whose rule says so.
var errStoredWriteOnce = fmt.Errorf("%w: %w", filer_pb.ErrReadOnly, ErrWormEnforced)

// checkStoreWriteOnce refuses to put entry in the place of a write-once file, or
// below one. With the stamp of the file there, it is that file stored again: a
// mount still sends what was written before the chmod.
func (fs *FilerServer) checkStoreWriteOnce(ctx context.Context, entry *filer.Entry, fromOtherCluster bool) error {
	if fromOtherCluster {
		return nil // a replica follows its source
	}
	path := util.JoinPath(string(entry.FullPath))
	err := fs.checkNotKept(ctx, path, false, func(rules filer.StorageRules, existing *filer.Entry) bool {
		return keptReadOnly(rules, existing) && (existing.FullPath != path || existing.WORMEnforcedAtTsNs != entry.WORMEnforcedAtTsNs)
	})
	if errors.Is(err, ErrWormEnforced) {
		return errStoredWriteOnce
	}
	return err
}

// checkUpdateWriteOnce refuses an update that takes the stamp off existing.
func (fs *FilerServer) checkUpdateWriteOnce(existing *filer.Entry, req *filer_pb.UpdateEntryRequest) error {
	if !req.IsFromOtherCluster && req.Entry.WormEnforcedAtTsNs < existing.WORMEnforcedAtTsNs && keptReadOnly(fs.filer.FilerConf.Snapshot(), existing) {
		return writeOnceStatus(ErrWormEnforced)
	}
	return nil
}

// checkDeleteWriteOnce refuses a delete of a write-once file, or of a directory
// that holds one.
func (fs *FilerServer) checkDeleteWriteOnce(ctx context.Context, path util.FullPath, recursive, fromOtherCluster bool) error {
	if fromOtherCluster {
		return nil
	}
	return writeOnceStatus(fs.checkNotKept(ctx, path, recursive, keptReadOnly))
}

// checkMutationsWriteOnce checks the mutations of a transaction before the first
// one is applied. It returns the index of the one that is refused.
func (fs *FilerServer) checkMutationsWriteOnce(ctx context.Context, req *filer_pb.ObjectTransactionRequest) (int, error) {
	if req.IsFromOtherCluster {
		return 0, nil
	}
	for i, m := range req.Mutations {
		var err error
		switch {
		case m.Type == filer_pb.ObjectMutation_PUT && m.Entry != nil:
			err = fs.checkStoreWriteOnce(ctx, filer.FromPbEntry(m.Directory, m.Entry), false)
		case m.Type == filer_pb.ObjectMutation_DELETE:
			err = fs.checkNotKept(ctx, mutationPath(m), m.IsRecursive, keptReadOnly)
		case m.Type == filer_pb.ObjectMutation_PATCH_EXTENDED && m.SetContent:
			err = fs.checkNotKept(ctx, mutationPath(m), false, func(rules filer.StorageRules, existing *filer.Entry) bool {
				return keptReadOnly(rules, existing) && !bytes.Equal(existing.Content, m.Content)
			})
		}
		if errors.Is(err, ErrWormEnforced) {
			err = errStoredWriteOnce
		}
		if err != nil {
			return i, err
		}
	}
	return 0, nil
}
