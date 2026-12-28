package topology

import (
	"encoding/json"
	"errors"
	"reflect"
	"testing"
)

func TestBucketShardChanges(t *testing.T) {
	shards := &BucketShards{}
	change := func(s BucketShard, force bool) (BucketShard, error) {
		t.Helper()
		tableVersion, err := shards.Check(s, force)
		if err != nil {
			return s, err
		}
		shards.Apply(&MaxVolumeIdCommand{BucketShard: &s, BucketShardsVersion: tableVersion})
		stored, _ := shards.Get(s.FilerGroup, s.Bucket)
		return stored, nil
	}
	mustChange := func(s BucketShard, force bool) BucketShard {
		t.Helper()
		stored, err := change(s, force)
		if err != nil {
			t.Fatal(err)
		}
		return stored
	}

	first := mustChange(BucketShard{Bucket: "b", Owner: "f1", Copies: []string{"f2", "f3"}, UpToDate: []string{"f2"}}, false)
	if first.Version == 0 || first.Term != first.Version {
		t.Fatalf("new shard: %+v", first)
	}
	for name, bad := range map[string]BucketShard{
		"no name":              {Owner: "f1"},
		"a path":               {Bucket: "b/c", Owner: "f1"},
		"owner is a copy":      {Bucket: "c", Owner: "f1", Copies: []string{"f1"}},
		"home, no copy":        {Bucket: "c", Owner: "f1", Copies: []string{"f2"}, Home: "f3"},
		"up to date, no copy":  {Bucket: "c", Owner: "f1", UpToDate: []string{"f2"}},
		"removing what is not": {Bucket: "c"},
		"outdated owner":       {Bucket: "b", Version: first.Version, Owner: "f3"},
	} {
		if _, err := change(bad, false); err == nil || errors.Is(err, ErrBucketShardChanged) {
			t.Errorf("%s: %v", name, err)
		}
	}
	if _, err := change(BucketShard{Bucket: "b", Owner: "f2"}, false); !errors.Is(err, ErrBucketShardChanged) {
		t.Errorf("change made from no shard: %v", err)
	}

	synced := mustChange(BucketShard{Bucket: "b", Version: first.Version, Owner: "f1", Copies: []string{"f2", "f3"}, UpToDate: []string{"f2", "f3"}}, false)
	if synced.Version <= first.Version || synced.Term != first.Term {
		t.Fatalf("same owner: %+v after %+v", synced, first)
	}
	shards.Apply(&MaxVolumeIdCommand{BucketShard: &BucketShard{Bucket: "b", Version: first.Version, Owner: "f2"}, BucketShardsVersion: synced.Version})
	if got, _ := shards.Get("", "b"); !reflect.DeepEqual(got, synced) {
		t.Fatalf("a late change was stored: %+v", got)
	}
	moved := mustChange(BucketShard{Bucket: "b", Version: synced.Version, Owner: "f3", Copies: []string{"f1"}}, false)
	if moved.Term <= synced.Term {
		t.Fatalf("new owner in term %d after %d", moved.Term, synced.Term)
	}
	forced := mustChange(BucketShard{Bucket: "b", Version: moved.Version, Owner: "f1"}, true)

	if _, found := shards.Get("group", "b"); found {
		t.Fatal("found in another filer group")
	}
	removal := BucketShard{Bucket: "b", Version: forced.Version, Copies: []string{"f2"}}
	if left := mustChange(removal, false); !left.Same(removal) || forced.Same(removal) {
		t.Fatalf("after a removal: %+v", left)
	}
	if _, found := shards.Get("", "b"); found {
		t.Fatal("removed shard found")
	}

	data, err := json.Marshal(shards.Table())
	if err != nil {
		t.Fatal(err)
	}
	var table *BucketShardTable
	if err := json.Unmarshal(data, &table); err != nil {
		t.Fatal(err)
	}
	shards = &BucketShards{}
	shards.Restore(table)
	again := mustChange(BucketShard{Bucket: "b", Owner: "f1"}, false)
	if again.Term <= forced.Term {
		t.Fatalf("a bucket made again repeats term %d after %d", again.Term, forced.Term)
	}
}

func TestShardChangeOfAnEarlierLeader(t *testing.T) {
	shards := &BucketShards{}
	shards.Apply(&MaxVolumeIdCommand{BucketShardsTerm: 3, BucketShard: &BucketShard{Bucket: "b", Owner: "f1"}})
	table := shards.Table()
	shards = &BucketShards{}
	shards.Restore(table)
	takeOver := &MaxVolumeIdCommand{BucketShardsTerm: 3, BucketShardsVersion: 1, BucketShard: &BucketShard{Bucket: "b", Version: 1, Owner: "f2"}}
	for _, tc := range []struct {
		before uint64
		owner  string
	}{{4, "f1"}, {2, "f1"}} {
		shards.Apply(&MaxVolumeIdCommand{BucketShardsTerm: tc.before})
		shards.Apply(takeOver)
		if got, _ := shards.Get("", "b"); got.Owner != tc.owner {
			t.Fatalf("after a leader of term %d: %+v", tc.before, got)
		}
	}
	takeOver.BucketShardsTerm = 4
	shards.Apply(takeOver)
	if got, _ := shards.Get("", "b"); got.Owner != "f2" {
		t.Fatalf("change of the last leader: %+v", got)
	}
}

func TestSnapshotKeepsTheLeaderTermWithoutShards(t *testing.T) {
	shards, restored := &BucketShards{}, &BucketShards{}
	shards.Apply(&MaxVolumeIdCommand{BucketShardsTerm: 5})
	restored.Restore(shards.Table())
	restored.Apply(&MaxVolumeIdCommand{BucketShardsTerm: 3, BucketShard: &BucketShard{Bucket: "b", Owner: "f1"}})
	if got, found := restored.Get("", "b"); found {
		t.Fatalf("stored %+v", got)
	}
}

func TestCopyNamedTwice(t *testing.T) {
	for _, next := range []BucketShard{
		{Bucket: "b", Owner: "f1", Copies: []string{"f2", "f3", "f2"}},
		{Bucket: "b", Owner: "f1", Copies: []string{"f2"}, UpToDate: []string{"f2", "f2"}},
		{Bucket: "b", Owner: "f1", Copies: []string{"f2:1", "f2:1.2"}},
		{Bucket: "b", Owner: "f1:1", Copies: []string{"f1:1.2"}},
	} {
		if _, err := (&BucketShards{}).Check(next, true); err == nil {
			t.Errorf("accepted %+v", next)
		}
	}
}
