package topology

import (
	"maps"
	"slices"
	"strings"
	"sync"
)

// BucketName says which filer group has the bucket of a name.
type BucketName struct {
	Bucket     string `json:"bucket"`
	FilerGroup string `json:"filerGroup,omitempty"`
	// Version is of the last claim, so that giving the name back after a delete
	// does not take it from a bucket made again.
	Version uint64 `json:"version,omitempty"`
}

// BucketNamesChange is made from the table of TableVersion: the raft log may
// repeat changes that a restored snapshot has already.
type BucketNamesChange struct {
	Id           uint64       `json:"id"` // to tell it from another change of the same table version
	TableVersion uint64       `json:"tableVersion,omitempty"`
	Releases     []BucketName `json:"releases,omitempty"` // before the claims
	Claims       []BucketName `json:"claims,omitempty"`
}

// BucketNameTable is what a raft snapshot has of the names.
type BucketNameTable struct {
	Version uint64       `json:"version"`
	Names   []BucketName `json:"names,omitempty"`
}

// BucketNames is the table every master holds; it changes by raft commands. A
// filer claims the name of a bucket before it makes one.
type BucketNames struct {
	mu      sync.RWMutex
	version uint64
	names   map[string]BucketName
	last    uint64 // the id of the last change stored
}

func (t *BucketNames) Version() uint64 {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.version
}

// IsLast tells whether a change was stored, and none after it.
func (t *BucketNames) IsLast(change *BucketNamesChange) bool {
	t.mu.RLock()
	defer t.mu.RUnlock()
	return t.last == change.Id && t.version == change.TableVersion+1
}

// Get returns the names that are taken, of these buckets or of all if none is
// given.
func (t *BucketNames) Get(buckets ...string) (names []BucketName) {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if len(buckets) == 0 {
		return t.sorted()
	}
	for _, bucket := range buckets {
		if name, found := t.names[bucket]; found {
			names = append(names, name)
		}
	}
	return names
}

func (t *BucketNames) sorted() []BucketName {
	return slices.SortedFunc(maps.Values(t.names), func(a, b BucketName) int { return strings.Compare(a.Bucket, b.Bucket) })
}

// Table returns nil if nothing was ever stored.
func (t *BucketNames) Table() *BucketNameTable {
	t.mu.RLock()
	defer t.mu.RUnlock()
	if t.version == 0 {
		return nil
	}
	return &BucketNameTable{Version: t.version, Names: t.sorted()}
}

// Restore takes the table of a snapshot, nil for none.
func (t *BucketNames) Restore(table *BucketNameTable) {
	if table == nil {
		table = &BucketNameTable{}
	}
	names := make(map[string]BucketName, len(table.Names))
	for _, name := range table.Names {
		names[name.Bucket] = name
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.version, t.names, t.last = table.Version, names, 0
}

// Apply stores a change from the raft log, unless another one came first. A name
// that another group has stays with it.
func (t *BucketNames) Apply(change *BucketNamesChange) {
	if change == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if change.TableVersion != t.version {
		return
	}
	t.version++
	t.last = change.Id
	for _, release := range change.Releases {
		if t.names[release.Bucket] == release {
			delete(t.names, release.Bucket)
		}
	}
	if t.names == nil {
		t.names = make(map[string]BucketName)
	}
	for _, claim := range change.Claims {
		if current, found := t.names[claim.Bucket]; !found || current.FilerGroup == claim.FilerGroup {
			claim.Version = t.version
			t.names[claim.Bucket] = claim
		}
	}
}
