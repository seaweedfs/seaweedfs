package storage

import (
	"bytes"
	"log"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/logging"
)

func TestCutPhaseTimingIsDebugOnlyAndKeepsTheMeasuredHeadTime(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	var out bytes.Buffer
	log.SetOutput(&out)
	s, remote, layer, writes := precopyLayer(t, 1024, 0)
	layer.cfg.VolumeID = "cut-log-volume"
	layer.remote = &fixedSpanRemote{fakeChunkRemote: remote, delay: 20 * time.Millisecond}
	writes.write(t, s, 1, 0x32)
	if err := logging.Configure("info"); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(out.String(), "cut phases") {
		t.Fatalf("timing at INFO: %s", out.String())
	}
	out.Reset()
	writes.write(t, s, 2, 0x41)
	if err := logging.Configure("debug"); err != nil {
		t.Fatal(err)
	}
	r, err := layer.Cut(ctTimeout(t))
	if err != nil {
		t.Fatal(err)
	}
	line := out.String()
	for _, field := range []string{"level=DEBUG", "cut phases", `volume="cut-log-volume"`, `err=""`, "candidates_ms=", "compare_prepare_ms=", "upload_ms=", "commit_ms=", "head_write_ms=", "settle_ms=", "total_ms="} {
		if !strings.Contains(line, field) {
			t.Fatalf("missing %s: %q", field, line)
		}
	}
	if strings.Count(line, "cut phases") != 1 || r.Stats.CASWriteNs < int64(20*time.Millisecond) {
		t.Fatalf("one cut with measured HEAD time: stats=%+v log=%s", r.Stats, line)
	}
	assertEveryHeadIsPrefixImage(t, remote, writes)
}
