package layout

import (
	"fmt"
	"math"
	"strings"
	"testing"
)

// fullestHead is the largest HEAD the bounds allow: MaxSnapshots snapshots
// whose names and labels are at their byte limits in the character JSON
// escapes widest (a control byte, written as six), MaxDependentsPerHead
// dependents, and the v1.1 sizes at their widest. Volume names, the holder,
// the claim and the session are not bounded by HEAD; 64 bytes each is
// assumed here (the names the catalog writes are far shorter).
func fullestHead(sized bool) Head {
	wide := func(n int, tag int) string {
		return fmt.Sprintf("%02d", tag) + strings.Repeat("\x01", n-2)
	}
	root := RootName{Hash: Sum([]byte("image"))}
	h := idleHead()
	h.Holder, h.ClaimID = wide(64, 0), wide(64, 1)
	h.Activity = Activity{Kind: ActSnap, Session: wide(64, 2)}
	h.Current, h.Position = &root, math.MaxUint64-1
	h.Snapshots = map[string]Snapshot{}
	left := MaxDependentsPerHead
	for i := 0; i < MaxSnapshots; i++ {
		labels := map[string]string{}
		for l := 0; l < MaxSnapshotLabels; l++ {
			labels[wide(MaxLabelKeyBytes, l)] = wide(MaxLabelValueBytes, l)
		}
		s := Snapshot{Root: root, Position: math.MaxUint64 - 1, Meta: SnapshotMeta{
			CreatedNs: math.MaxInt64, Class: ClassScheduled, ExpiresNs: math.MaxInt64, Labels: labels}}
		var targets []string
		for d := 0; d < MaxDependents && left > 0; d, left = d+1, left-1 {
			targets = append(targets, wide(64, 10*i+d))
		}
		s.Dependents = deps(root, targets...)
		if sized {
			s.ManifestBytes = u64(math.MaxUint64)
			s.Gen = math.MaxUint64
		}
		h.Snapshots[wide(MaxSnapshotNameBytes, i)] = s
	}
	if sized {
		h.Version, h.CurrentBytes = HeadVersion1, u64(math.MaxUint64)
	}
	return h
}

// The v1.1 fields fit HEAD's inline limit with room to spare: the fullest
// HEAD the bounds allow, with every size at its widest, encodes under
// MaxHeadBytes; v1.1 adds at most 1024 bytes to it; and at least 16 KiB stays
// free for ext (the ext contract's budget: a writer's own ext must keep the
// fullest HEAD under the limit, which Encode enforces).
func TestTheFullestHeadFitsWithTheV11Sizes(t *testing.T) {
	v0, err := fullestHead(false).Encode()
	if err != nil {
		t.Fatalf("the fullest v1.0 HEAD: %v", err)
	}
	v1, err := fullestHead(true).Encode()
	if err != nil {
		t.Fatalf("the fullest v1.1 HEAD: %v", err)
	}
	added, free := len(v1)-len(v0), MaxHeadBytes-len(v1)
	t.Logf("fullest HEAD: v1.0 %d bytes, v1.1 %d (+%d), %d free of %d", len(v0), len(v1), added, free, MaxHeadBytes)
	if added > 1024 {
		t.Fatalf("v1.1 adds %d bytes to the fullest HEAD, want at most 1024", added)
	}
	if free < 16<<10 {
		t.Fatalf("the fullest v1.1 HEAD leaves %d bytes, want at least 16 KiB for ext", free)
	}
}
