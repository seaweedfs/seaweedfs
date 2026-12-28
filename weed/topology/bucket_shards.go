package topology

import (
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/pb"
)

var ErrBucketShardChanged = errors.New("bucket shard has changed")

// BucketShard says which filer owns the metadata of a bucket.
type BucketShard struct {
	FilerGroup string `json:"filerGroup,omitempty"`
	Bucket     string `json:"bucket"`
	// Version is of the last change. In a command it is the version the change
	// was made from, 0 for a bucket without a shard.
	Version uint64 `json:"version,omitempty"`
	// Term is the version that made Owner the owner.
	Term uint64 `json:"term,omitempty"`
	// Owner is empty in a command that removes the shard.
	Owner    string   `json:"owner,omitempty"`
	Copies   []string `json:"copies,omitempty"`
	UpToDate []string `json:"upToDate,omitempty"` // the copies that may take over
	Home     string   `json:"home,omitempty"`     // the copy that gets the bucket back once it is up to date
	Starting bool     `json:"starting,omitempty"` // the first owner does not have all changes yet
	// TakenFrom is the owner before, if the bucket was taken over from it.
	TakenFrom string `json:"takenFrom,omitempty"`
}

const (
	AssignAuto  = "auto"
	AssignNever = "never"
)

// BucketAssignment says whether the master chooses the owner of a bucket.
type BucketAssignment struct {
	FilerGroup string `json:"filerGroup,omitempty"`
	Bucket     string `json:"bucket,omitempty"` // empty for the default of the group
	Assignment string `json:"assignment,omitempty"`
}

// FilerKey is the same for all ways to name a filer: with its gRPC port or not.
func FilerKey(filer string) string {
	return pb.ServerAddress(filer).ToHttpAddress()
}

func filerKeys(filers []string) map[string]bool {
	keys := make(map[string]bool, len(filers))
	for _, filer := range filers {
		keys[FilerKey(filer)] = true
	}
	return keys
}

func (s BucketShard) key() string {
	return s.FilerGroup + "/" + s.Bucket
}

func (s BucketShard) clone() BucketShard {
	s.Copies, s.UpToDate = slices.Clone(s.Copies), slices.Clone(s.UpToDate)
	return s
}

// BucketShardTable is what a raft snapshot has of the shards.
type BucketShardTable struct {
	// Version counts the changes of all shards, so that a bucket made again
	// does not repeat a term.
	Version    uint64        `json:"version"`
	LeaderTerm uint64        `json:"leaderTerm,omitempty"`
	Shards     []BucketShard `json:"shards,omitempty"`

	Assignments []BucketAssignment `json:"assignments,omitempty"`
}

// BucketShards is the table every master holds; it changes by raft commands.
type BucketShards struct {
	mu         sync.RWMutex
	version    uint64
	leaderTerm uint64 // of the last leader that gave out leases
	shards     map[string]BucketShard

	assignments map[string]BucketAssignment // by group and bucket, as the shards
}

// Assignment returns what is set for a bucket, or else for its group.
func (t *BucketShards) Assignment(filerGroup, bucket string) string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, name := range []string{bucket, ""} {
		if set, found := t.assignments[BucketShard{FilerGroup: filerGroup, Bucket: name}.key()]; found {
			return set.Assignment
		}
	}
	return AssignNever
}

// Assignments returns what is set in a group, by bucket.
func (t *BucketShards) Assignments(filerGroup string) map[string]string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	set := make(map[string]string)
	for _, a := range t.assignments {
		if a.FilerGroup == filerGroup {
			set[a.Bucket] = a.Assignment
		}
	}
	return set
}

// AutoGroups returns the filer groups where the master chooses owners.
func (t *BucketShards) AutoGroups() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	groups := make(map[string]bool)
	for _, a := range t.assignments {
		if a.Assignment == AssignAuto {
			groups[a.FilerGroup] = true
		}
	}
	return slices.Sorted(maps.Keys(groups))
}

// Groups returns the filer groups that have shards.
func (t *BucketShards) Groups() []string {
	t.mu.RLock()
	defer t.mu.RUnlock()
	groups := make(map[string]bool)
	for _, s := range t.shards {
		groups[s.FilerGroup] = true
	}
	return slices.Sorted(maps.Keys(groups))
}

func (t *BucketShards) Get(filerGroup, bucket string) (BucketShard, bool) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	s, found := t.shards[BucketShard{FilerGroup: filerGroup, Bucket: bucket}.key()]
	return s.clone(), found
}

func (t *BucketShards) Version() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.version
}

func (t *BucketShards) IsEmpty(filerGroup string) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, s := range t.shards {
		if s.FilerGroup == filerGroup {
			return false
		}
	}
	return true
}

// Group returns the shards of a filer group, by bucket.
func (t *BucketShards) Group(filerGroup string) (shards []BucketShard) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	for _, s := range t.shards {
		if s.FilerGroup == filerGroup {
			shards = append(shards, s.clone())
		}
	}
	slices.SortFunc(shards, func(a, b BucketShard) int { return strings.Compare(a.Bucket, b.Bucket) })
	return shards
}

func (t *BucketShards) Table() *BucketShardTable {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.version == 0 && t.leaderTerm == 0 {
		return nil
	}
	table := &BucketShardTable{Version: t.version, LeaderTerm: t.leaderTerm}
	for _, key := range slices.Sorted(maps.Keys(t.shards)) {
		table.Shards = append(table.Shards, t.shards[key].clone())
	}
	for _, key := range slices.Sorted(maps.Keys(t.assignments)) {
		table.Assignments = append(table.Assignments, t.assignments[key])
	}
	return table
}

// Check reports why next can not be stored. force lets a filer own the bucket
// that is no up-to-date copy. tableVersion goes into the command.
func (t *BucketShards) Check(next BucketShard, force bool) (tableVersion uint64, err error) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	current, found := t.shards[next.key()]
	return t.version, checkBucketShard(current, found, next, force)
}

func checkBucketShard(current BucketShard, found bool, next BucketShard, force bool) error {
	switch {
	case next.Bucket == "" || strings.Contains(next.Bucket, "/") || strings.HasPrefix(next.Bucket, "."): // as .system, whose db has no log
		return fmt.Errorf("bad bucket name %q", next.Bucket)
	case next.Version != current.Version:
		return fmt.Errorf("%w: bucket %s is at version %d, not %d", ErrBucketShardChanged, next.Bucket, current.Version, next.Version)
	case next.Owner == "":
		if !found {
			return fmt.Errorf("bucket %s has no owner", next.Bucket)
		}
		return nil
	}
	owner, copies, upToDate := FilerKey(next.Owner), filerKeys(next.Copies), filerKeys(next.UpToDate)
	switch {
	case copies[owner]:
		return fmt.Errorf("%s is the owner and a copy of bucket %s", next.Owner, next.Bucket)
	case found && !force && owner != FilerKey(current.Owner) && !filerKeys(current.UpToDate)[owner]:
		return fmt.Errorf("%s is no up-to-date copy of bucket %s", next.Owner, next.Bucket)
	case next.Home != "" && !copies[FilerKey(next.Home)]:
		return fmt.Errorf("%s is no copy of bucket %s", next.Home, next.Bucket)
	case len(copies) < len(next.Copies) || len(upToDate) < len(next.UpToDate):
		return fmt.Errorf("a copy of bucket %s is named twice", next.Bucket)
	}
	for copy := range upToDate {
		if !copies[copy] {
			return fmt.Errorf("%s is no copy of bucket %s", copy, next.Bucket)
		}
	}
	return nil
}

// Same reports whether s has what the change next asks for.
func (s BucketShard) Same(next BucketShard) bool {
	return s.Owner == next.Owner && (next.Owner == "" || s.Home == next.Home && s.Starting == next.Starting && slices.Equal(s.Copies, next.Copies) && slices.Equal(s.UpToDate, next.UpToDate))
}

// Apply stores a change from the raft log, unless another one came first, or a
// later leader, which may have renewed the lease the change found run out. The
// log may repeat changes that a restored snapshot has already.
func (t *BucketShards) Apply(command *MaxVolumeIdCommand) {
	t.mu.Lock()
	defer t.mu.Unlock()
	late := command.BucketShardsTerm < t.leaderTerm
	t.leaderTerm = max(t.leaderTerm, command.BucketShardsTerm)
	if set := command.BucketAssignment; set != nil && !late && command.BucketShardsVersion == t.version {
		t.version++
		key := BucketShard{FilerGroup: set.FilerGroup, Bucket: set.Bucket}.key()
		if set.Assignment == "" {
			delete(t.assignments, key)
			return
		}
		if t.assignments == nil {
			t.assignments = make(map[string]BucketAssignment)
		}
		t.assignments[key] = *set
		return
	}
	if command.BucketShard == nil || late {
		return
	}
	next := *command.BucketShard
	current := t.shards[next.key()]
	if command.BucketShardsVersion != t.version || next.Version != current.Version {
		return
	}
	t.version++
	if next.Owner == "" {
		delete(t.shards, next.key())
		return
	}
	next = next.clone()
	next.Version, next.Term = t.version, current.Term
	if FilerKey(next.Owner) != FilerKey(current.Owner) {
		next.Term = t.version
	}
	if t.shards == nil {
		t.shards = make(map[string]BucketShard)
	}
	t.shards[next.key()] = next
}

// Restore takes the table of a snapshot, nil for none.
func (t *BucketShards) Restore(table *BucketShardTable) {
	if table == nil {
		table = &BucketShardTable{}
	}
	shards := make(map[string]BucketShard, len(table.Shards))
	for _, s := range table.Shards {
		shards[s.key()] = s
	}
	assignments := make(map[string]BucketAssignment, len(table.Assignments))
	for _, a := range table.Assignments {
		assignments[BucketShard{FilerGroup: a.FilerGroup, Bucket: a.Bucket}.key()] = a
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.version, t.leaderTerm, t.shards, t.assignments = table.Version, table.LeaderTerm, shards, assignments
}
