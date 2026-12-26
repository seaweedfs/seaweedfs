package layout

import (
	"go/ast"
	"go/parser"
	"go/token"
	"testing"
)

// Format items of object-named volumes (Block 1.2).

// Item 2: nothing in a chunk name, a segment or a root is sized from the
// volume or fixed in count: the naming, codec and build code names no
// geometry, and names, segments and roots round-trip at a far index and
// with one or many sparse shards.
func TestNamesAndManifestsAreNotSizedFromTheVolume(t *testing.T) {
	for _, file := range []string{"layout.go", "delta.go"} {
		f, err := parser.ParseFile(token.NewFileSet(), file, nil, 0)
		if err != nil {
			t.Fatal(err)
		}
		ast.Inspect(f, func(n ast.Node) bool {
			if id, ok := n.(*ast.Ident); ok {
				switch id.Name {
				case "Geometry", "SizeBytes", "ChunkBytes", "BlockSize":
					t.Errorf("%s names %s: a name or manifest sized from the volume", file, id.Name)
				}
			}
			return true
		})
	}
	ref := func(i uint64) Ref {
		return Ref{Owner: "v", OwnerID: idFor("v"), Chunk: ChunkName{Index: i, Hash: Sum([]byte{byte(i)}), SessionGen: 7}}
	}
	far := uint64(1) << 40
	if n, err := ParseChunkName(ref(far).Chunk.String()); err != nil || n != ref(far).Chunk {
		t.Fatalf("chunk name at %d: %v %v", far, n, err)
	}
	for _, shards := range []uint64{1, 1000} {
		m := map[uint64]Ref{}
		for s := uint64(0); s < shards; s++ {
			i := far + s*ShardSize*3 // sparse: two empty shards between each
			m[i] = ref(i)
		}
		root, segs, err := BuildAt(m, 7)
		if err != nil {
			t.Fatal(err)
		}
		b, err := root.Encode()
		if err != nil {
			t.Fatal(err)
		}
		got, err := DecodeRoot(b)
		if err != nil || uint64(len(got.Segments)) != shards {
			t.Fatalf("%d shards: decoded root has %d: %v", shards, len(got.Segments), err)
		}
		read := 0
		for _, sb := range segs {
			s, err := DecodeSegment(sb)
			if err != nil {
				t.Fatal(err)
			}
			for i, r := range s.Chunks {
				if m[i] != r {
					t.Fatalf("%d shards: index %d reads %v; want %v", shards, i, r, m[i])
				}
				read++
			}
		}
		if read != len(m) {
			t.Fatalf("%d shards: %d entries read back; want %d", shards, read, len(m))
		}
	}
}

// Item 3: a new root may drop a position its base root had. A named commit
// by change setting a base position to zeros passes the check by position,
// and a shard left empty leaves the root.
func TestNamedCommitMayDropAPosition(t *testing.T) {
	ref := func(i uint64, g uint64) Ref {
		return Ref{Owner: "v", OwnerID: idFor("v"), Chunk: ChunkName{Index: i, Hash: Sum([]byte{byte(i)}), SessionGen: g}}
	}
	lone, kept := uint64(5), uint64(ShardSize+1) // shard 0 has only lone
	base, segs, err := BuildAt(map[uint64]Ref{lone: ref(lone, 3), kept: ref(kept, 3)}, 3)
	if err != nil {
		t.Fatal(err)
	}
	bn, _, err := NameRootAt(base, 3)
	if err != nil {
		t.Fatal(err)
	}
	prev, err := DecodeSegment(segs[base.Segments[0]])
	if err != nil {
		t.Fatal(err)
	}
	d := CommitDelta{SessionGen: 5, Base: &bn, BaseRoot: base, Prev: map[uint64]Segment{0: prev}, Changes: map[uint64]*Ref{lone: nil}}
	if err := CheckByPosition(d, d.SessionGen); err != nil {
		t.Fatalf("dropping a base position refused: %v", err)
	}
	plan, err := PlanCommit("v", CommitRequest{Delta: &d}, true)
	if err != nil {
		t.Fatal(err)
	}
	got := plan.RootObject().Segments
	if _, ok := got[0]; ok || got[1] != base.Segments[1] || len(got) != 1 {
		t.Fatalf("new root segments %v; want shard 0 gone, shard 1 kept as %v", got, base.Segments[1])
	}
}
