package layout

import (
	"errors"
	"fmt"
	"math/rand"
	"testing"
)

// deltaRef is a reference to chunk i of owner o holding version v.
func deltaRef(o string, i uint64, v int) Ref {
	return Ref{Owner: o, OwnerID: idFor(o), Chunk: NameChunk(i, []byte(fmt.Sprintf("%s/%d/%d", o, i, v)))}
}

// applyAll is the whole manifest after changes: the reference model.
func applyAll(prev map[uint64]Ref, changes map[uint64]*Ref) map[uint64]Ref {
	out := make(map[uint64]Ref, len(prev))
	for i, r := range prev {
		out[i] = r
	}
	for i, r := range changes {
		if r == nil {
			delete(out, i)
		} else {
			out[i] = *r
		}
	}
	return out
}

// prevSegsOf returns, for each changed shard that base names, its segment
// decoded from Build's bytes: what a remote reads for a commit by change.
func prevSegsOf(t *testing.T, base Root, segs map[SegName][]byte, changes map[uint64]*Ref) map[uint64]Segment {
	t.Helper()
	out := map[uint64]Segment{}
	shards, _ := ChangesByShard(changes)
	for _, sh := range shards {
		n, ok := base.Segments[sh]
		if !ok {
			continue
		}
		s, err := DecodeSegment(segs[n])
		if err != nil {
			t.Fatal(err)
		}
		out[sh] = s
	}
	return out
}

// The gate of a commit by change: for random images and random change sets
// (new chunks, rewritten chunks, chunks of another owner, chunks becoming
// zeros, a shard emptied, a shard created), the root built from the previous
// root, the changed shards' previous segments and the changes is the root
// Build of the whole new manifest names, and the new segments are exactly
// Build's segments that the previous root does not name.
func TestDeltaRootIsBuildsRoot(t *testing.T) {
	rng := rand.New(rand.NewSource(1))
	const shards = 6
	for round := 0; round < 300; round++ {
		prev := map[uint64]Ref{}
		for sh := uint64(0); sh < shards; sh++ {
			if rng.Intn(4) == 0 {
				continue // a shard with no chunk
			}
			for k := 0; k < 1+rng.Intn(5); k++ {
				i := sh*ShardSize + uint64(rng.Intn(50))
				owner := "v"
				if rng.Intn(5) == 0 {
					owner = "src"
				}
				prev[i] = deltaRef(owner, i, 0)
			}
		}
		changes := map[uint64]*Ref{}
		for k := 0; k < rng.Intn(8); k++ {
			i := uint64(rng.Intn(shards))*ShardSize + uint64(rng.Intn(50))
			switch rng.Intn(3) {
			case 0:
				changes[i] = nil // zeros
			default:
				r := deltaRef("v", i, 1+round)
				changes[i] = &r
			}
		}
		if rng.Intn(10) == 0 { // empty one whole shard
			for i := range prev {
				if Shard(i) == 2 {
					changes[i] = nil
				}
			}
		}
		base, baseSegs, err := Build(prev)
		if err != nil {
			t.Fatal(err)
		}
		next := applyAll(prev, changes)
		wantRoot, wantSegs, err := Build(next)
		if err != nil {
			t.Fatal(err)
		}
		got, gotSegs, err := BuildDelta(base, prevSegsOf(t, base, baseSegs, changes), changes)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		wn, _, _ := NameRoot(wantRoot)
		gn, _, _ := NameRoot(got)
		if wn != gn {
			t.Fatalf("round %d: delta root %s, Build's %s", round, gn, wn)
		}
		known := map[SegName]bool{}
		for _, n := range base.Segments {
			known[n] = true
		}
		for n, b := range wantSegs {
			if known[n] {
				if _, ok := gotSegs[n]; ok {
					t.Fatalf("round %d: delta rewrote unchanged segment %s", round, n)
				}
				continue
			}
			if string(gotSegs[n]) != string(b) {
				t.Fatalf("round %d: new segment %s missing or different", round, n)
			}
		}
		if len(gotSegs) > len(wantSegs) {
			t.Fatalf("round %d: delta wrote %d segments, Build has %d", round, len(gotSegs), len(wantSegs))
		}
	}
}

// The delta refuses a previous segment that is not the base's, one for a
// shard with no change, and a missing one for a shard the base names: each
// would rebuild a shard from another image.
func TestBuildDeltaRefusesAWrongPreviousSegment(t *testing.T) {
	a, b := deltaRef("v", 1, 0), deltaRef("v", ShardSize+1, 0)
	prev := map[uint64]Ref{1: a, ShardSize + 1: b}
	base, segs, err := Build(prev)
	if err != nil {
		t.Fatal(err)
	}
	r := deltaRef("v", 2, 1)
	changes := map[uint64]*Ref{2: &r}
	good := prevSegsOf(t, base, segs, changes)
	other := Segment{Shard: 0, Chunks: map[uint64]Ref{1: deltaRef("v", 1, 9)}}
	shard1, _ := DecodeSegment(segs[base.Segments[1]])
	for _, c := range []struct {
		name string
		prev map[uint64]Segment
	}{
		{"another image's segment", map[uint64]Segment{0: other}},
		{"a segment of an unchanged shard", map[uint64]Segment{0: good[0], 1: shard1}},
		{"no segment for a shard the base names", map[uint64]Segment{}},
	} {
		if _, _, err := BuildDelta(base, c.prev, changes); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%s: %v, want ErrMalformed", c.name, err)
		}
	}
	if _, _, err := BuildDelta(base, good, changes); err != nil {
		t.Fatalf("the base's own segment: %v", err)
	}
}

// A commit by change plans what the full commit plans, and looks up less:
// the same root, base and changed owners, and the full plan's lookups
// without the unchanged segments (the new chunks of this volume, the new
// segments, the root, in the same order).
func TestPlanDeltaMatchesTheFullPlan(t *testing.T) {
	rng := rand.New(rand.NewSource(2))
	for round := 0; round < 200; round++ {
		prev := map[uint64]Ref{}
		for k := 0; k < 1+rng.Intn(30); k++ {
			i := uint64(rng.Intn(5))*ShardSize + uint64(rng.Intn(40))
			prev[i] = deltaRef("v", i, 0)
		}
		changes := map[uint64]*Ref{}
		for k := 0; k < 1+rng.Intn(6); k++ {
			i := uint64(rng.Intn(5))*ShardSize + uint64(rng.Intn(40))
			switch rng.Intn(4) {
			case 0:
				changes[i] = nil
			case 1:
				r := deltaRef("src", i, round)
				changes[i] = &r
			case 2:
				if r, ok := prev[i]; ok {
					changes[i] = &r // rewritten with the same reference
					continue
				}
				fallthrough
			default:
				r := deltaRef("v", i, 1+round)
				changes[i] = &r
			}
		}
		next := applyAll(prev, changes)
		full, err := PlanCommit("v", CommitRequest{Prev: prev, Next: next}, true)
		if err != nil {
			t.Fatal(err)
		}
		base, baseSegs, err := Build(prev)
		if err != nil {
			t.Fatal(err)
		}
		bn, _, err := NameRoot(base)
		if err != nil {
			t.Fatal(err)
		}
		d := CommitDelta{Base: &bn, BaseRoot: base, Prev: prevSegsOf(t, base, baseSegs, changes), Changes: changes}
		got, err := PlanCommit("v", CommitRequest{Delta: &d}, true)
		if err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if got.root != full.root || got.base != full.base || got.prevEmpty != full.prevEmpty {
			t.Fatalf("round %d: delta plan root/base %s/%s, full %s/%s", round, got.root, got.base, full.root, full.base)
		}
		if fmt.Sprint(got.owners) != fmt.Sprint(full.owners) {
			t.Fatalf("round %d: owners %v, full %v", round, got.owners, full.owners)
		}
		unchanged := map[string]bool{}
		for _, n := range base.Segments {
			unchanged[n.Path()] = true
		}
		var want []string
		for _, rel := range full.rels {
			if !unchanged[rel] {
				want = append(want, rel)
			}
		}
		if fmt.Sprint(got.rels) != fmt.Sprint(want) {
			t.Fatalf("round %d: lookups %v, want %v", round, got.rels, want)
		}
	}
}

// A delta whose base root does not hash to its name, or a base root with no
// name, is refused before anything is built.
func TestPlanDeltaRefusesAnUnnamedOrMisnamedBase(t *testing.T) {
	a := deltaRef("v", 1, 0)
	base, _, err := Build(map[uint64]Ref{1: a})
	if err != nil {
		t.Fatal(err)
	}
	wrong := RootName{Hash: Sum([]byte("another root"))}
	r := deltaRef("v", 2, 1)
	for name, d := range map[string]CommitDelta{
		"misnamed": {Base: &wrong, BaseRoot: base, Changes: map[uint64]*Ref{ShardSize: &r}},
		"unnamed":  {BaseRoot: base, Changes: map[uint64]*Ref{ShardSize: &r}},
	} {
		if _, err := PlanCommit("v", CommitRequest{Delta: &d}, true); !errors.Is(err, ErrMalformed) {
			t.Fatalf("%s: %v, want ErrMalformed", name, err)
		}
	}
}
