package weed_server

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/raft"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/topology"
)

// bucketLeaseDuration is how long a filer that stops renewing keeps others
// from taking over its buckets.
const bucketLeaseDuration = 10 * time.Second

// bucketLeases has the leases this leader gave out. They are not in raft: a new
// leader takes every filer to have one from the moment it leads.
type bucketLeases struct {
	mu     sync.Mutex
	term   uint64
	since  time.Time
	ends   map[string]time.Time
	knows  map[string]*master_pb.LeaseBucketShardsRequest // the last one of each filer
	change sync.Mutex                                     // one change of a shard at a time
	start  sync.Mutex                                     // one raft command to start a term
}

func (l *bucketLeases) leads(term uint64) bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.ends != nil && l.term == term
}

func (l *bucketLeases) lead(term uint64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.ends == nil || l.term != term {
		l.term, l.since, l.ends = term, time.Now(), make(map[string]time.Time)
		l.knows = make(map[string]*master_pb.LeaseBucketShardsRequest)
	}
}

// forget has the leader start over, as if it was elected now.
func (l *bucketLeases) forget() {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.ends = nil
}

func (l *bucketLeases) renew(filerGroup, filer string, from time.Time) (left time.Duration) {
	l.mu.Lock()
	defer l.mu.Unlock()
	maps.DeleteFunc(l.ends, func(_ string, end time.Time) bool { return time.Now().After(end) })
	key, end := filerGroup+"/"+topology.FilerKey(filer), from.Add(bucketLeaseDuration)
	if end.After(l.ends[key]) {
		l.ends[key] = end
	}
	return time.Until(l.ends[key])
}

func (l *bucketLeases) heard(req *master_pb.LeaseBucketShardsRequest) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.knows[req.FilerGroup+"/"+topology.FilerKey(req.Filer)] = req
}

// known returns nil for a filer this leader has not heard from.
func (l *bucketLeases) known(filerGroup, filer string) *master_pb.LeaseBucketShardsRequest {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.knows[filerGroup+"/"+topology.FilerKey(filer)]
}

func (l *bucketLeases) left(filerGroup, filer string) time.Duration {
	l.mu.Lock()
	defer l.mu.Unlock()
	end := l.since.Add(bucketLeaseDuration)
	if renewed := l.ends[filerGroup+"/"+topology.FilerKey(filer)]; renewed.After(end) {
		end = renewed
	}
	return time.Until(end)
}

// leadBucketShards returns an error unless this master leads, keeps the shards
// over a restart, and has applied what earlier leaders stored.
func (ms *MasterServer) leadBucketShards() (term uint64, err error) {
	if ms.forgetsBucketShards || ms.Topo.IsMetaReadOnly() {
		return 0, status.Error(codes.FailedPrecondition, "bucket shards need a master that keeps its state")
	}
	return ms.leadTerm()
}

// leadTerm returns an error unless this master leads and has applied what
// earlier leaders stored.
func (ms *MasterServer) leadTerm() (term uint64, err error) {
	if !ms.Topo.IsLeaderAndCanRead() {
		return 0, raft.NotLeaderError
	}
	term = ms.Topo.RaftTerm()
	if ms.bucketLeases.leads(term) {
		return term, nil
	}
	ms.bucketLeases.start.Lock()
	defer ms.bucketLeases.start.Unlock()
	if ms.bucketLeases.leads(term) {
		return term, nil
	}
	command := topology.NewMaxVolumeIdCommand(ms.Topo.GetMaxVolumeId(), "")
	command.BucketShardsTerm = term
	if err := ms.syncRaftCommand(command); err != nil {
		return 0, status.Errorf(codes.Unavailable, "raft: %v", err)
	}
	ms.bucketLeases.lead(term)
	return term, nil
}

func (ms *MasterServer) LookupBucketShard(ctx context.Context, req *master_pb.LookupBucketShardRequest) (*master_pb.LookupBucketShardResponse, error) {
	if _, err := ms.leadBucketShards(); err != nil {
		return nil, err
	}
	resp := &master_pb.LookupBucketShardResponse{Assignments: ms.Topo.BucketShards.Assignments(req.FilerGroup)}
	if len(req.Buckets) > 0 {
		maps.DeleteFunc(resp.Assignments, func(bucket, _ string) bool { return bucket != "" && !slices.Contains(req.Buckets, bucket) })
	}
	if len(req.Buckets) == 0 {
		for _, s := range ms.Topo.BucketShards.Group(req.FilerGroup) {
			resp.Shards = append(resp.Shards, toBucketShardPb(s))
		}
	}
	for _, bucket := range req.Buckets {
		if s, found := ms.Topo.BucketShards.Get(req.FilerGroup, bucket); found {
			resp.Shards = append(resp.Shards, toBucketShardPb(s))
		}
	}
	return resp, nil
}

func (ms *MasterServer) UpdateBucketShard(ctx context.Context, req *master_pb.UpdateBucketShardRequest) (*master_pb.UpdateBucketShardResponse, error) {
	if err := ms.checkGrpcAdminAuth(ctx); err != nil {
		return nil, err
	}
	return ms.updateBucketShard(ctx, req)
}

// changeBucketShards has bucketLeases.change held.
func (ms *MasterServer) changeBucketShards(ctx context.Context) (term uint64, err error) {
	term, err = ms.leadBucketShards()
	if err == nil && ms.Topo.BucketShards.Version() == 0 {
		err = ms.checkOtherMasters(ctx, "bucket shards", func(ctx context.Context, client master_pb.SeaweedClient) error {
			_, err := client.LookupBucketShard(ctx, &master_pb.LookupBucketShardRequest{})
			return err
		})
		if err != nil {
			err = status.Error(codes.FailedPrecondition, err.Error())
		}
	}
	return term, err
}

func (ms *MasterServer) updateBucketShard(ctx context.Context, req *master_pb.UpdateBucketShardRequest) (*master_pb.UpdateBucketShardResponse, error) {
	ms.bucketLeases.change.Lock()
	defer ms.bucketLeases.change.Unlock()
	term, err := ms.changeBucketShards(ctx)
	if err != nil {
		return nil, err
	}

	next := topology.BucketShard{
		FilerGroup: req.FilerGroup,
		Bucket:     req.Shard.GetBucket(),
		Version:    req.Shard.GetVersion(),
		Owner:      req.Shard.GetOwner(),
		Copies:     req.Shard.GetCopies(),
		UpToDate:   req.Shard.GetUpToDate(),
		Home:       req.Shard.GetHome(),
	}
	current, found := ms.Topo.BucketShards.Get(next.FilerGroup, next.Bucket)
	for _, filer := range append([]string{next.Owner}, next.Copies...) {
		if known := ms.bucketLeases.known(next.FilerGroup, filer); known != nil && !known.HasBucketLogs && len(next.Copies) > 0 {
			return nil, status.Errorf(codes.FailedPrecondition, "the store of %s can not copy buckets", filer)
		}
	}
	owner := topology.FilerKey(current.Owner)
	isOwner, keepsOwner := topology.FilerKey(req.Filer) == owner, topology.FilerKey(next.Owner) == owner
	if !found && next.Owner != "" && len(next.Copies) == 0 {
		next.Copies = ms.chooseBucketCopies(next.FilerGroup, next.Owner, nil, nil)
	}
	next.Starting = next.Owner != "" && (!found || current.Starting && (req.Shard.GetStarting() || !isOwner || !keepsOwner))
	if keepsOwner {
		next.TakenFrom = current.TakenFrom
	} else if next.Owner != "" && !isOwner {
		next.TakenFrom = current.Owner
	}
	tableVersion, err := ms.Topo.BucketShards.Check(next, req.Force)
	if errors.Is(err, topology.ErrBucketShardChanged) {
		return &master_pb.UpdateBucketShardResponse{Shard: toBucketShardPb(current), Conflict: true}, nil
	} else if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if unknown := ms.unknownFilers(current, next); len(unknown) > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "no filers of group %q: %v", next.FilerGroup, unknown)
	}
	left := ms.bucketLeases.left(next.FilerGroup, current.Owner)
	if found && next.Owner == "" && !isOwner && !req.Force && (!current.Starting || left > 0) {
		return nil, status.Errorf(codes.FailedPrecondition, "bucket %s is owned by %s", next.Bucket, current.Owner)
	}
	if found && !keepsOwner && !isOwner && left > 0 {
		return nil, status.Errorf(codes.FailedPrecondition, "%s may serve bucket %s for %v more", current.Owner, next.Bucket, left.Round(time.Millisecond))
	}

	if found && next.Owner != "" && !isOwner {
		// a takeover may name fewer copies, never one the old owner did not, and
		// none if it is forced: they may be ahead of the new owner
		upToDate := make(map[string]bool, len(current.UpToDate))
		for _, copy := range current.UpToDate {
			upToDate[topology.FilerKey(copy)] = true
		}
		dropped := func(copy string) bool { return !slices.Contains(next.Copies, copy) }
		claimed := keepsOwner && !slices.Equal(next.UpToDate, slices.DeleteFunc(slices.Clone(current.UpToDate), dropped)) ||
			!keepsOwner && len(next.UpToDate) > 0 && !upToDate[topology.FilerKey(next.Owner)]
		for _, copy := range next.UpToDate {
			claimed = claimed || !upToDate[topology.FilerKey(copy)]
		}
		if claimed {
			return nil, status.Errorf(codes.FailedPrecondition, "only %s knows which copies of bucket %s are up to date", current.Owner, next.Bucket)
		}
	}

	command := topology.NewMaxVolumeIdCommand(ms.Topo.GetMaxVolumeId(), "")
	command.BucketShard, command.BucketShardsVersion, command.BucketShardsTerm = &next, tableVersion, term
	if err := ms.syncRaftCommand(command); err != nil {
		ms.bucketLeases.forget() // the change may still be stored later
		return nil, status.Errorf(codes.Unavailable, "raft: %v", err)
	}
	// the change of an earlier leader may have come first
	stored, _ := ms.Topo.BucketShards.Get(next.FilerGroup, next.Bucket)
	return &master_pb.UpdateBucketShardResponse{Shard: toBucketShardPb(stored), Conflict: !stored.Same(next)}, nil
}

// unknownFilers returns the filers next adds to a bucket that are not connected:
// filers send the requests of their callers to the owner.
func (ms *MasterServer) unknownFilers(current, next topology.BucketShard) (unknown []string) {
	if next.Owner == "" {
		return nil
	}
	known := append([]string{current.Owner}, current.Copies...)
	for _, node := range ms.Cluster.ListClusterNode(cluster.FilerGroupName(next.FilerGroup), cluster.FilerType) {
		known = append(known, string(node.Address))
	}
	for _, filer := range append([]string{next.Owner}, next.Copies...) {
		if !slices.ContainsFunc(known, func(k string) bool { return sameFiler(pb.ServerAddress(k), pb.ServerAddress(filer)) }) {
			unknown = append(unknown, filer)
		}
	}
	return unknown
}

// bucketCopyCount is how many filers have a bucket besides its owner.
const bucketCopyCount = 2

// chooseBucketCopies adds to the kept copies until there are enough, from all
// filers of the group if from is nil.
func (ms *MasterServer) chooseBucketCopies(filerGroup, owner string, kept, from []string) (copies []string) {
	has := func(filers []string, filer string) bool {
		return slices.ContainsFunc(filers, func(f string) bool { return topology.FilerKey(f) == topology.FilerKey(filer) })
	}
	copies = slices.Clone(kept)
	buckets := make(map[string]int)
	for _, s := range ms.Topo.BucketShards.Group(filerGroup) {
		for _, filer := range append([]string{s.Owner}, s.Copies...) {
			buckets[topology.FilerKey(filer)]++
		}
	}
	var chosen, others []*cluster.ClusterNode
	hasOwner := false
	for _, node := range ms.Cluster.ListClusterNode(cluster.FilerGroupName(filerGroup), cluster.FilerType) {
		known := ms.bucketLeases.known(filerGroup, string(node.Address))
		switch {
		case known != nil && !known.HasBucketLogs:
		case topology.FilerKey(string(node.Address)) == topology.FilerKey(owner):
			chosen, hasOwner = slices.Insert(chosen, 0, node), true
		case has(kept, string(node.Address)):
			chosen = append(chosen, node)
		case known != nil && (from == nil || has(from, string(node.Address))):
			others = append(others, node)
		}
	}
	for hasOwner && len(others) > 0 && len(copies) < bucketCopyCount {
		next := slices.MinFunc(others, func(a, b *cluster.ClusterNode) int { return compareForCopy(chosen, buckets, a, b) })
		others = slices.DeleteFunc(others, func(node *cluster.ClusterNode) bool { return node == next })
		chosen, copies = append(chosen, next), append(copies, string(next.Address))
	}
	return copies
}

// compareForCopy prefers other machines, then the owner's data center for the
// first copy and another one for the second, then other racks, then the filer
// with the fewest buckets. chosen begins with the owner.
func compareForCopy(chosen []*cluster.ClusterNode, buckets map[string]int, a, b *cluster.ClusterNode) int {
	shares := func(node *cluster.ClusterNode, same func(a, b *cluster.ClusterNode) bool) int {
		if slices.ContainsFunc(chosen, func(c *cluster.ClusterNode) bool { return same(node, c) }) {
			return 1
		}
		return 0
	}
	compare := func(same func(a, b *cluster.ClusterNode) bool) int { return shares(a, same) - shares(b, same) }
	sameMachine := func(a, b *cluster.ClusterNode) bool { return a.Address.ToHost() == b.Address.ToHost() }
	sameDataCenter := func(a, b *cluster.ClusterNode) bool { return a.DataCenter == b.DataCenter }
	sameRack := func(a, b *cluster.ClusterNode) bool { return sameDataCenter(a, b) && a.Rack == b.Rack }
	byDataCenter := compare(sameDataCenter)
	if len(chosen) == 1 {
		byDataCenter = -byDataCenter
	}
	key := func(node *cluster.ClusterNode) string { return topology.FilerKey(string(node.Address)) }
	return cmp.Or(compare(sameMachine), byDataCenter, compare(sameRack), buckets[key(a)]-buckets[key(b)], strings.Compare(key(a), key(b)))
}

// isReady reports whether every filer of the group knows of the owner of s, and
// has ended the requests it ran without one.
func (ms *MasterServer) isReady(s topology.BucketShard) bool {
	for _, node := range ms.Cluster.ListClusterNode(cluster.FilerGroupName(s.FilerGroup), cluster.FilerType) {
		known := ms.bucketLeases.known(s.FilerGroup, string(node.Address))
		if known == nil || known.TableVersion < s.Version || slices.Contains(known.BusyBuckets, s.Bucket) {
			return false
		}
	}
	return true
}

// sameFiler also compares the gRPC ports, which are where the requests go.
func sameFiler(a, b pb.ServerAddress) bool {
	return a.Equals(b) && a.ToGrpcAddress() == b.ToGrpcAddress()
}

func (ms *MasterServer) LeaseBucketShards(ctx context.Context, req *master_pb.LeaseBucketShardsRequest) (*master_pb.LeaseBucketShardsResponse, error) {
	if err := ms.checkGrpcAdminAuth(ctx); err != nil {
		if ms.Topo.IsLeaderAndCanRead() && ms.Topo.BucketShards.IsEmpty(req.FilerGroup) {
			// a refusal says that there are shards the filer does not know
			return &master_pb.LeaseBucketShardsResponse{}, nil
		}
		return nil, err
	}
	if req.Filer == "" {
		return nil, status.Error(codes.InvalidArgument, "no filer")
	}
	if _, err := ms.leadBucketShards(); err != nil {
		return nil, err
	}
	confirmed, err := ms.Topo.LeaderConfirmedAt()
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "raft: %v", err)
	}
	// a change that found this lease run out may be on its way through raft
	ms.bucketLeases.change.Lock()
	defer ms.bucketLeases.change.Unlock()
	if _, err := ms.leadBucketShards(); err != nil {
		return nil, err
	}
	left := ms.bucketLeases.renew(req.FilerGroup, req.Filer, confirmed)
	resp := &master_pb.LeaseBucketShardsResponse{LeaseMs: max(0, left.Milliseconds()), TableVersion: req.TableVersion}
	ms.bucketLeases.heard(req)
	resp.WantsLoads = slices.Contains(ms.Topo.BucketShards.AutoGroups(), req.FilerGroup)
	ms.bucketLoads.report(req, time.Now())
	// the version is read first: shards of a later one are sent again
	version := ms.Topo.BucketShards.Version()
	shards, owners := ms.Topo.BucketShards.Group(req.FilerGroup), make(map[string]bool)
	for _, s := range shards {
		if !owners[s.Owner] && ms.bucketLeases.left(req.FilerGroup, s.Owner) <= 0 {
			resp.LapsedOwners = append(resp.LapsedOwners, s.Owner)
		}
		owners[s.Owner] = true
		if s.Starting && topology.FilerKey(s.Owner) == topology.FilerKey(req.Filer) && ms.isReady(s) {
			resp.ReadyBuckets = append(resp.ReadyBuckets, s.Bucket)
		}
	}
	if version == req.TableVersion {
		return resp, nil
	}
	// masters that lost their state have none to tell: a filer keeps what it knows
	if version > 0 {
		resp.TableVersion = version
		for _, s := range shards {
			resp.Shards = append(resp.Shards, toBucketShardPb(s))
		}
	}
	return resp, nil
}

// checkOtherMasters runs before the first change of a table is stored: a master
// of an earlier version drops it from the raft log. ask gets an answer only from
// one that knows the table.
func (ms *MasterServer) checkOtherMasters(ctx context.Context, table string, ask func(context.Context, master_pb.SeaweedClient) error) error {
	masters, err := ms.RaftListClusterServers(ctx, &master_pb.RaftListClusterServersRequest{})
	if err != nil {
		return err
	}
	for _, master := range masters.ClusterServers {
		if master.IsLeader {
			continue
		}
		err := pb.WithGrpcClient(ctx, false, 0, func(conn *grpc.ClientConn) error {
			ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			return ask(ctx, master_pb.NewSeaweedClient(conn))
		}, master.Address, false, ms.grpcDialOption)
		if err != nil && !strings.Contains(err.Error(), raft.NotLeaderError.Error()) {
			return fmt.Errorf("master %s does not keep %s: %w", master.Id, table, err)
		}
	}
	return nil
}

func toBucketShardPb(s topology.BucketShard) *master_pb.BucketShard {
	return &master_pb.BucketShard{
		Bucket:   s.Bucket,
		Version:  s.Version,
		Term:     s.Term,
		Owner:    s.Owner,
		Copies:   s.Copies,
		UpToDate: s.UpToDate,
		Home:     s.Home,
		Starting: s.Starting,

		TakenFrom: s.TakenFrom,
	}
}
