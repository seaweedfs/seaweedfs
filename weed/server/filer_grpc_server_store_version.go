package weed_server

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// pendingChanges are what a store transaction has changed so far. They are announced once
// it is committed.
type pendingChanges struct {
	ctx     context.Context   // outside the transaction
	parents []*filer.Entry    // the directories made on the way
	updates [][2]*filer.Entry // entries before and after
	unlocks []func()          // of the entries that are locked until the commit
}

type pendingChangesKey struct{}

func pendingChangesOf(ctx context.Context) *pendingChanges {
	pending, _ := ctx.Value(pendingChangesKey{}).(*pendingChanges)
	return pending
}

// drop is for a transaction that is not committed.
func (p *pendingChanges) drop(fs *FilerServer) {
	for _, parent := range p.parents {
		fs.filer.ReleaseEntryCommitTsNs(parent.CommitTsNs)
	}
	for _, update := range p.updates {
		fs.filer.ReleaseEntryCommitTsNs(update[1].CommitTsNs)
	}
	p.parents, p.updates = nil, nil
	p.unlock()
}

func (p *pendingChanges) unlock() {
	for _, unlock := range p.unlocks {
		unlock()
	}
	p.unlocks = nil
}

// errNotAtOnce says that storeVersion has stored nothing, as the mutations do not fit into
// one store transaction.
var errNotAtOnce = errors.New("not in one transaction")

// versionMutations returns the mutations of a transaction that stores a version of an S3
// object, and then has the directory of the versions name the latest one. They are nil if
// it does anything else, or if the ids are of the old format: to find the latest version, all
// are listed then, which can take longer than a FoundationDB transaction may.
func versionMutations(req *filer_pb.ObjectTransactionRequest) (put, recompute *filer_pb.ObjectMutation) {
	if len(req.Mutations) != 2 {
		return nil, nil
	}
	put, recompute = req.Mutations[0], req.Mutations[1]
	rc := recompute.Recompute
	if put.Type != filer_pb.ObjectMutation_PUT || put.Entry == nil || put.Entry.IsDirectory || len(put.Entry.HardLinkId) > 0 ||
		recompute.Type != filer_pb.ObjectMutation_RECOMPUTE_LATEST || rc == nil || rc.Descending || rc.ExcludeName != "" || rc.OnlyIfCurrentName != "" || conditionIsSet(recompute.Condition) ||
		rc.ScanDir != put.Directory || util.JoinPath(recompute.Directory, recompute.Name) != util.FullPath(put.Directory) {
		return nil, nil
	}
	return put, recompute
}

// storesVersionAtOnce reports whether the store can have the changes of versionMutations in
// one transaction. Under a write-once rule the owner of the bucket is asked, which can take
// a while, and below a remote mount a lookup can go there.
func (fs *FilerServer) storesVersionAtOnce(ctx context.Context, put *filer_pb.ObjectMutation) bool {
	path := mutationPath(put)
	_, writeOnce := fs.filer.FilerConf.Snapshot().WormFrom(string(path))
	return !writeOnce && fs.filer.RefusesConflictingCommits(filer.WithConflictsRefused(ctx), path) &&
		fs.filer.DefaultStoreHolds(util.FullPath(put.Directory)) && !fs.filer.IsUnderRemoteMount(path)
}

// storeVersion applies the versionMutations of req in one store transaction. So the version
// and the directory that names it are stored together or not at all, and with one commit. What
// it decides by is read in the same transaction, which is refused, and runs again, if another
// filer has changed what it writes.
//
// later is for when the caller has unlocked the object. If err is errNotAtOnce, nothing is
// stored, and the mutations are still to be applied one after the other.
func (fs *FilerServer) storeVersion(ctx context.Context, req *filer_pb.ObjectTransactionRequest, put, recompute *filer_pb.ObjectMutation) (resp *filer_pb.ObjectTransactionResponse, later []func(), err error) {
	requested := filer.FromPbEntry(put.Directory, put.Entry)
	so, ruleErr := fs.applyStorageDefaultsToEntry(ctx, requested) // a failed condition goes before it
	lookups := fs.versionLookups(req, put, recompute)
	pending := &pendingChanges{ctx: ctx}
	defer pending.unlock()
	var version *filer.Entry
	var refused *filer_pb.ObjectTransactionResponse
	undo := func() {
		if version != nil {
			fs.filer.ReleaseEntryCommitTsNs(version.CommitTsNs)
		}
		pending.drop(fs)
		version, refused, later = nil, nil, nil
	}
	uncertain, err := fs.runEntryTransaction(filer.WithConflictsRefused(ctx), requested.FullPath, func(ctx context.Context) (err error) {
		undo()
		fs.filer.PrefetchEntries(ctx, slices.Clone(lookups)...)
		if refused, err = fs.versionRefused(ctx, req, put); err != nil || refused != nil {
			return err
		}
		if ruleErr != nil {
			refused = failedMutation(0, ruleErr)
			return nil
		}
		stored := *requested
		stored.Extended = maps.Clone(requested.Extended)
		createCtx := filer.WithCreatedParents(filer.WithExpiredParentsRefused(ctx), &pending.parents)
		err = fs.filer.CreateEntry(createCtx, &stored, nil, true, req.IsFromOtherCluster, req.Signatures, false, so.MaxFileNameLength)
		var expired *filer.ExpiredEntryError
		if errors.Is(err, filer_pb.ErrEntryAlreadyExists) || errors.As(err, &expired) {
			return errNotAtOnce
		}
		if err != nil {
			return err
		}
		version = &stored
		demote, err := fs.applyRecomputeLatest(context.WithValue(ctx, pendingChangesKey{}, pending), recompute, req.IsFromOtherCluster, req.Signatures)
		if demote != nil {
			later = append(later, demote)
		}
		return err
	})
	if err != nil {
		undo()
		if !errors.Is(err, errNotAtOnce) {
			resp, err = fs.transactionAnswer(ctx, req, uncertain, err)
		}
		return resp, nil, err
	}
	if refused != nil {
		return refused, nil, nil
	}

	for i, parent := range pending.parents {
		if i == 0 { // the others are in one that the transaction has written
			fs.ensureParentsAfterCommit(ctx, parent, req.IsFromOtherCluster)
		}
		fs.filer.NotifyUpdateEvent(ctx, nil, parent, false, req.IsFromOtherCluster, nil)
	}
	fs.filer.NotifyUpdateEvent(ctx, nil, version, true, req.IsFromOtherCluster, req.Signatures)
	for _, update := range pending.updates {
		fs.filer.NotifyUpdateEvent(ctx, update[0], update[1], false, req.IsFromOtherCluster, req.Signatures)
	}
	resp, err = fs.transactionAnswer(ctx, req, false, nil)
	return resp, later, err
}

// versionRefused checks the condition of req and that of put, and returns the answer if one
// does not hold.
func (fs *FilerServer) versionRefused(ctx context.Context, req *filer_pb.ObjectTransactionRequest, put *filer_pb.ObjectMutation) (*filer_pb.ObjectTransactionResponse, error) {
	holds := func(condition *filer_pb.WriteCondition, path util.FullPath, current *filer.Entry, err error) (bool, error) {
		if err != nil {
			return false, fmt.Errorf("condition %s: %w", path, err)
		}
		if current != nil && len(current.HardLinkId) > 0 {
			return false, errNotAtOnce // its lock may have to be waited for
		}
		return writeConditionSatisfied(condition, current), nil
	}
	if conditionIsSet(req.Condition) {
		current, path, err := fs.conditionEntry(ctx, req)
		if ok, err := holds(req.Condition, path, current, err); err != nil {
			return nil, err
		} else if !ok {
			glog.V(3).InfofCtx(ctx, "ObjectTransaction %s: precondition failed", path)
			return &filer_pb.ObjectTransactionResponse{Error: "precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED}, nil
		}
	}
	if conditionIsSet(put.Condition) {
		path := util.FullPath(put.ConditionKey)
		if path == "" {
			path = mutationPath(put)
		}
		current, err := fs.filer.FindEntry(ctx, path)
		if errors.Is(err, filer_pb.ErrNotFound) {
			current, err = nil, nil
		}
		if ok, err := holds(put.Condition, path, current, err); err != nil {
			return nil, err
		} else if !ok {
			glog.V(3).InfofCtx(ctx, "ObjectTransaction %s mutation 0 precondition failed", req.LockKey)
			return &filer_pb.ObjectTransactionResponse{Error: "mutation 0: precondition failed", ErrorCode: filer_pb.FilerError_PRECONDITION_FAILED, FailedMutation: new(int32)}, nil
		}
	}
	return nil, nil
}

// versionLookups returns what storeVersion looks up, as far as it is known before.
func (fs *FilerServer) versionLookups(req *filer_pb.ObjectTransactionRequest, put, recompute *filer_pb.ObjectMutation) []util.FullPath {
	versionsDir := util.FullPath(put.Directory)
	parent, _ := versionsDir.DirAndName()
	paths := []util.FullPath{versionsDir, mutationPath(put), util.FullPath(parent)}
	if bucket := fs.filer.DetectBucket(versionsDir); bucket != "" {
		paths = append(paths, util.NewFullPath(fs.filer.DirBucketsPath, bucket))
	}
	if conditionIsSet(req.Condition) {
		paths = append(paths, util.FullPath(req.LockKey), util.FullPath(req.ConditionKey))
	}
	// A gateway says what it has read of the directory, with the latest version.
	for _, clause := range put.Condition.GetClauses() {
		if latest := clause.GetExpectedEntry().GetExtended()[recompute.Recompute.NameToKey]; len(latest) > 0 {
			paths = append(paths, versionsDir.Child(string(latest)))
		}
	}
	slices.Sort(paths)
	paths = slices.Compact(paths)
	return slices.DeleteFunc(paths, func(path util.FullPath) bool { return path == "" })
}
