package authority

import (
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"regexp"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/adapter"
)

// Every per-volume read of the line index, in every test of this package,
// checks the whole index against the whole state, both ways: the read
// equals the scan restricted to its volume, and the index holds exactly the
// keys of the state (no stale extra entry, none missing).
func init() {
	testLineIndexCheck = func(p *Publisher, volumeID string, got map[subKey]assignmentState) {
		if err := lineIndexMismatch(p, volumeID, got); err != "" {
			panic("authority: " + err)
		}
	}
}

// lineIndexMismatch is "" when the index is exact: got equals the state of
// volumeID's keys, every state key is indexed, and every indexed key is in
// the state.
func lineIndexMismatch(p *Publisher, volumeID string, got map[subKey]assignmentState) string {
	want := map[subKey]assignmentState{}
	for k, st := range p.state {
		if k.volumeID == volumeID {
			want[k] = st
		}
		if _, ok := p.replicas[k.volumeID][k.replicaID]; !ok {
			return fmt.Sprintf("line index lacks state key %v", k)
		}
	}
	for v, rs := range p.replicas {
		if len(rs) == 0 {
			return fmt.Sprintf("line index holds an empty set for volume %q", v)
		}
		for r := range rs {
			if _, ok := p.state[subKey{volumeID: v, replicaID: r}]; !ok {
				return fmt.Sprintf("line index holds %s/%s, which the state does not", v, r)
			}
		}
	}
	if !reflect.DeepEqual(got, want) {
		return fmt.Sprintf("line index read for volume %q is %v, the scan %v", volumeID, got, want)
	}
	return ""
}

// The exact-membership check catches each way the index can drift: a stale
// extra entry, a missing entry, and an empty volume set.
func TestLineIndexCheckIsExact(t *testing.T) {
	saved := testLineIndexCheck
	testLineIndexCheck = nil
	t.Cleanup(func() { testLineIndexCheck = saved })
	p := NewPublisher(nil)
	p.mu.Lock()
	defer p.mu.Unlock()
	st := assignmentState{info: adapter.AssignmentInfo{VolumeID: "v1", ReplicaID: "r1", Epoch: 1}, present: true}
	p.setStateLocked(subKey{volumeID: "v1", replicaID: "r1"}, st)
	if err := lineIndexMismatch(p, "v1", p.volumeStateLocked("v1")); err != "" {
		t.Fatalf("green: %s", err)
	}
	p.replicas["v1"]["r9"] = struct{}{} // stale extra entry
	if err := lineIndexMismatch(p, "v1", p.volumeStateLocked("v1")); err == "" {
		t.Error("a stale extra index entry was not caught")
	}
	delete(p.replicas["v1"], "r9")
	p.state[subKey{volumeID: "v2", replicaID: "r1"}] = st // a state key the index lacks
	if err := lineIndexMismatch(p, "v1", p.volumeStateLocked("v1")); err == "" {
		t.Error("a missing index entry was not caught")
	}
	delete(p.state, subKey{volumeID: "v2", replicaID: "r1"})
	p.replicas["v3"] = map[string]struct{}{}
	if err := lineIndexMismatch(p, "v1", p.volumeStateLocked("v1")); err == "" {
		t.Error("an empty volume set was not caught")
	}
}

// A per-volume authority read costs that volume's replicas, not every
// line: reading one volume among 64,000 takes about as long as among
// 1,000 (the scan it replaces grows 64 times).
func TestVolumeAuthorityLineCostIsPerVolume(t *testing.T) {
	saved := testLineIndexCheck
	testLineIndexCheck = nil // the check itself scans; time the read alone
	t.Cleanup(func() { testLineIndexCheck = saved })
	perRead := func(volumes int) time.Duration {
		p := NewPublisher(nil)
		p.mu.Lock()
		for i := 0; i < volumes; i++ {
			for _, r := range []string{"r1", "r2"} {
				p.setStateLocked(subKey{volumeID: fmt.Sprintf("v%06d", i), replicaID: r}, assignmentState{info: adapter.AssignmentInfo{VolumeID: fmt.Sprintf("v%06d", i), ReplicaID: r, Epoch: 1}, present: true})
			}
		}
		p.mu.Unlock()
		const reads = 2000
		best := time.Duration(1 << 62)
		for round := 0; round < 3; round++ {
			start := time.Now()
			for i := 0; i < reads; i++ {
				if _, ok := p.VolumeAuthorityLine(fmt.Sprintf("v%06d", i%volumes)); !ok {
					t.Fatal("no line")
				}
			}
			if d := time.Since(start) / reads; d < best {
				best = d
			}
		}
		return best
	}
	small, large := perRead(1000), perRead(64000)
	t.Logf("per read: %v at 1,000 volumes, %v at 64,000", small, large)
	if large > 8*small+5*time.Microsecond {
		t.Fatalf("a read among 64,000 volumes took %v, among 1,000 %v: the read scans every line", large, small)
	}
}

// The index is right only while setStateLocked is the one writer of
// p.state: a source scan of the package's non-test files finds every
// assignment to, delete from or replacement of the state map, and fails on
// any outside it (a new writer must keep the index too).
func TestLineIndexHasOneWriter(t *testing.T) {
	files, err := filepath.Glob("*.go")
	if err != nil {
		t.Fatal(err)
	}
	write := regexp.MustCompile(`\bp\.state\[[^\]]*\]\s*=[^=]|\bdelete\(p\.state,|\bp\.state\s*=[^=]`)
	var sites []string
	for _, f := range files {
		if strings.HasSuffix(f, "_test.go") {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		inSetter := false
		for i, line := range strings.Split(string(b), "\n") {
			if strings.HasPrefix(line, "func ") {
				inSetter = strings.HasPrefix(line, "func (p *Publisher) setStateLocked(")
			}
			if write.MatchString(line) && !inSetter {
				sites = append(sites, fmt.Sprintf("%s:%d: %s", f, i+1, strings.TrimSpace(line)))
			}
		}
	}
	if len(sites) != 0 {
		t.Fatalf("p.state is written outside setStateLocked, which keeps the line index:\n%s", strings.Join(sites, "\n"))
	}
}
