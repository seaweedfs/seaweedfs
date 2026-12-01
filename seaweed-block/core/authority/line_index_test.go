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
// equals a scan of the whole state restricted to that volume.
func init() {
	testLineIndexCheck = func(p *Publisher, volumeID string, got map[subKey]assignmentState) {
		want := map[subKey]assignmentState{}
		for k, st := range p.state {
			if k.volumeID == volumeID {
				want[k] = st
			}
		}
		if !reflect.DeepEqual(got, want) {
			panic(fmt.Sprintf("authority: line index for volume %q holds %v, the scan %v", volumeID, got, want))
		}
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
