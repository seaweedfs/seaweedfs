package storage

import (
	"os"
	"os/exec"
	"strings"
	"testing"
)

// setHeadChunkForTest replaces one chunk's reference in the layer's HEAD, as
// a HEAD install would (the ref table follows when it is kept).
func setHeadChunkForTest(l *chunkLayerImpl, idx uint64, ref chunkRef) {
	l.head.Chunks[idx] = ref
	if l.refs != nil {
		_ = l.refs.Set(idx, ref)
	}
}

// The ref table, kept beside the flat map, names exactly what the map names
// through every HEAD install the layer makes: attach, cuts (the changed
// chunks only), settlement, adoption, a fence. The package's cut, settle,
// hydration and fill suites run on the v1.1 format with the table kept and
// every table read checked against the map (refTableCheck: a difference is
// a finding, which fails the run). A child run, so the table's switch and
// the format are this test's alone.
func TestRefTableMirrorsHeadThroughTheLayer(t *testing.T) {
	if os.Getenv("REF_TABLE_MIRROR_CHILD") == "1" {
		t.Skip("the child run itself")
	}
	if testing.Short() {
		t.Skip("runs the cut suites in a child process")
	}
	cmd := exec.Command(os.Args[0], "-test.run", "Cut|Settle|Pending|Hydrat|Fill|Evict|Adopt|Detach|Fresh|Clean|V11|Shadow|RefTable", "-test.count=1")
	cmd.Env = append(os.Environ(), "REF_TABLE_MIRROR_CHILD=1", "CHUNK_RECORD_V11=1")
	out, _ := cmd.CombinedOutput()
	if strings.Contains(string(out), "ref table: ") {
		i := strings.Index(string(out), "ref table: ")
		t.Fatalf("the ref table and the flat map differ: %s", string(out)[i:min(len(out), i+400)])
	}
	if !strings.Contains(string(out), "ok") && !strings.Contains(string(out), "FAIL") {
		t.Fatalf("the child run reported nothing: %s", out)
	}
}
