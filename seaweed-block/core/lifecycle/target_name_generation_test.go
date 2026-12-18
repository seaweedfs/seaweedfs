package lifecycle

import "testing"

// Durable-fault obligation 3: an operator clear bumps
// the volume's generation into the target name, so the old host's reconnect
// finds no target. Generation 0 keeps today's names.
func TestObligation3TargetNameCarriesTheGeneration(t *testing.T) {
	const prefix, vol = "nqn.2026-05.io.seaweedfs", "v1"
	if got, want := TargetNameAt(prefix, vol, 0), TargetName(prefix, vol); got != want {
		t.Fatalf("generation 0 renamed the target: %q, want %q", got, want)
	}
	g1, g2 := TargetNameAt(prefix, vol, 1), TargetNameAt(prefix, vol, 2)
	if g1 == TargetName(prefix, vol) || g1 == g2 {
		t.Fatalf("generations do not change the target name: g0=%q g1=%q g2=%q", TargetName(prefix, vol), g1, g2)
	}
}

// TargetGeneration reads back what TargetNameAt wrote, and names never
// collide across volumes: volume "x-g5" at generation 0 is not volume "x" at
// generation 5, because a volume id never contains ':'.
func TestTargetGenerationRoundTripAndNoCollision(t *testing.T) {
	const prefix = "iqn.2026-05.io.seaweedfs"
	for _, vol := range []string{"v1", "x-g5", "a.b_c"} {
		for _, g := range []uint64{0, 1, 2, 17} {
			name := TargetNameAt(prefix, vol, g)
			got, ok := TargetGeneration(name, vol)
			if !ok || got != g {
				t.Fatalf("TargetGeneration(%q, %q) = %d, %v; want %d", name, vol, got, ok, g)
			}
		}
	}
	if TargetNameAt(prefix, "x-g5", 0) == TargetNameAt(prefix, "x", 5) {
		t.Fatal("volume x-g5 at generation 0 has the same name as volume x at generation 5")
	}
	if _, ok := TargetGeneration(TargetNameAt(prefix, "other", 3), "v1"); ok {
		t.Fatal("another volume's name read as this volume's")
	}
}
