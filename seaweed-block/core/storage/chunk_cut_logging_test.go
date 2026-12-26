package storage

import (
	"bytes"
	"context"
	"errors"
	"log"
	"regexp"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/internal/logging"
)

func TestCutPhaseTimingAtDefaultInfoKeepsTheMeasuredHeadTime(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	var out bytes.Buffer
	log.SetOutput(&out)
	s, remote, layer, writes := precopyLayer(t, 1024, 0)
	layer.cfg.VolumeID = "cut-log-volume"
	layer.remote = &fixedSpanRemote{fakeChunkRemote: remote, delay: 20 * time.Millisecond}
	writes.write(t, s, 1, 0x32)
	out.Reset() // The fixture itself publishes an initial empty image.
	if err := logging.Configure("info"); err != nil {
		t.Fatal(err)
	}
	if _, err := layer.Cut(ctTimeout(t)); err != nil {
		t.Fatal(err)
	}
	first := out.String()
	if strings.Count(first, "cut phases") != 1 || !strings.Contains(first, "level=INFO") || cutLogMilliseconds(t, first, "head_write_ms") < 20 {
		t.Fatalf("default INFO omitted the measured cut: %s", first)
	}
	out.Reset()
	if r, err := layer.Cut(ctTimeout(t)); err != nil || !r.Noop {
		t.Fatalf("no-op control: %+v %v", r, err)
	}
	if strings.Contains(out.String(), "cut phases") {
		t.Fatalf("default INFO exposed a successful no-op: %s", out.String())
	}
	// A cut a publication rides on (a snapshot of an unchanged image) is
	// never a no-op: it commits with no change, and its record is at INFO.
	if r, err := layer.Cut(WithPublishingCut(ctTimeout(t))); err != nil || r.Noop {
		t.Fatalf("publishing cut of an unchanged image: %+v %v; want a zero-change commit", r, err)
	}
	if line := out.String(); strings.Count(line, "cut phases") != 1 || !strings.Contains(line, "level=INFO") || !strings.Contains(line, "noop=false") || !strings.Contains(line, "candidates=0") {
		t.Fatalf("a cut a publication rides on left no INFO record: %q", line)
	}
	out.Reset()
	_ = logging.Configure("debug")
	if r, err := layer.Cut(ctTimeout(t)); err != nil || !r.Noop {
		t.Fatalf("debug no-op control: %+v %v", r, err)
	}
	if strings.Count(out.String(), "cut phases") != 1 || !strings.Contains(out.String(), "level=DEBUG") || !strings.Contains(out.String(), "noop=true") || !strings.Contains(out.String(), `err=""`) {
		t.Fatalf("debug omitted the successful no-op: %s", out.String())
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
	for _, field := range []string{"level=INFO", "cut phases", `volume="cut-log-volume"`, `err=""`, "candidates_ms=", "compare_prepare_ms=", "upload_ms=", "commit_ms=", "head_write_ms=", "settle_ms=", "total_ms="} {
		if !strings.Contains(line, field) {
			t.Fatalf("missing %s: %q", field, line)
		}
	}
	if strings.Count(line, "cut phases") != 1 || r.Stats.CASWriteNs < int64(20*time.Millisecond) {
		t.Fatalf("one cut with measured HEAD time: stats=%+v log=%s", r.Stats, line)
	}
	if cutLogMilliseconds(t, line, "head_write_ms") < 20 {
		t.Fatalf("log omitted the delayed HEAD exchange: %s", line)
	}
	assertEveryHeadIsPrefixImage(t, remote, writes)
}

func cutLogMilliseconds(t *testing.T, line, field string) float64 {
	t.Helper()
	m := regexp.MustCompile(regexp.QuoteMeta(field) + `=([0-9.]+)`).FindStringSubmatch(line)
	if len(m) != 2 {
		t.Fatalf("missing numeric %s: %s", field, line)
	}
	v, err := strconv.ParseFloat(m[1], 64)
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type cutLogFailedBegin struct {
	*fakeChunkRemote
	fault error
}

func (r cutLogFailedBegin) Begin(context.Context) (string, error) {
	time.Sleep(20 * time.Millisecond)
	return "", r.fault
}

func TestCutTimingFailedPhaseCanHaveIncompleteSpans(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	s, remote, layer, writes := precopyLayer(t, 1024, 0)
	fault := errors.New("begin unavailable")
	layer.remote = cutLogFailedBegin{remote, fault}
	writes.write(t, s, 1, 0x31)
	var out bytes.Buffer
	log.SetOutput(&out)
	_ = logging.Configure("info")
	if _, err := layer.Cut(ctTimeout(t)); !errors.Is(err, fault) {
		t.Fatalf("error=%v", err)
	}
	line := out.String()
	if !strings.Contains(line, "level=INFO") || !strings.Contains(line, "begin unavailable") || !strings.Contains(line, "phase_scope=publication") || cutLogMilliseconds(t, line, "total_ms") < 20 || cutLogMilliseconds(t, line, "compare_prepare_ms") != 0 {
		t.Fatalf("failed Begin duration was misrepresented: %s", line)
	}
}

func TestCutTimingPendingRecoveryIsOnlyInTheAttemptTotal(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	s, remote, layer, writes := precopyLayer(t, 1024, 0)
	layer.remote = &fixedSpanRemote{remote, 20 * time.Millisecond}
	writes.write(t, s, 1, 0x31)
	remote.mu.Lock()
	remote.casModes = []fakeCASMode{casUnknownNotApplied}
	remote.mu.Unlock()
	if _, err := layer.Cut(ctTimeout(t)); !errors.Is(err, errChunkCASOutcomeUnknown) {
		t.Fatalf("first cut=%v", err)
	}
	before := remote.stats().cas
	var out bytes.Buffer
	log.SetOutput(&out)
	_ = logging.Configure("info")
	r, err := layer.Cut(ctTimeout(t))
	if err != nil || !r.Noop || remote.stats().cas != before+1 {
		t.Fatalf("pending replay/no-op: %+v %v", r, err)
	}
	line := out.String()
	if !strings.Contains(line, "level=INFO") || !strings.Contains(line, "phase_scope=publication") || cutLogMilliseconds(t, line, "head_write_ms") != 0 || cutLogMilliseconds(t, line, "total_ms") < 20 {
		t.Fatalf("recovery HEAD exchange was not distinguished: %s", line)
	}
	assertEveryHeadIsPrefixImage(t, remote, writes)
}

func TestAbortedCutLogsEachCompletedCompareAndUpload(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	_, _, layer, _ := precopyLayer(t, 1024, 5)
	layer.cfg.UploadConcurrency = 1
	ctx, cancel := context.WithCancel(ctTimeout(t))
	defer cancel()
	const n = 3
	compared := 0
	layer.testAfterCompareHook = func(uint64) {
		compared++
		if compared == n {
			cancel()
		}
	}
	var out bytes.Buffer
	log.SetOutput(&out)
	_ = logging.Configure("info")
	if _, err := layer.Cut(ctx); err == nil {
		t.Fatal("cutoff attempt published")
	}
	if compared != n {
		t.Fatalf("compared=%d want%d", compared, n)
	}
	line := out.String()
	for _, field := range []string{"level=INFO", "noop=false", "candidates=5", "compared=3", "uploaded=3", "staged=0"} {
		if !strings.Contains(line, field) {
			t.Fatalf("lost completed work %s: %s", field, line)
		}
	}
}

type cancelCutAfterPut struct {
	*fakeChunkRemote
	cancel context.CancelFunc
	done   int
}

func (r *cancelCutAfterPut) Put(ctx context.Context, key string, data []byte) error {
	err := r.fakeChunkRemote.Put(ctx, key, data)
	if err == nil {
		r.done++
		if r.done == 3 {
			r.cancel()
		}
	}
	return err
}
func TestAbortedStagingLogsCompletedWork(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	t.Cleanup(func() { _ = logging.Configure("info"); log.SetOutput(old); log.SetFlags(flags) })
	_, remote, layer, _ := precopyLayer(t, 1, 5)
	layer.cfg.UploadConcurrency = 1
	ctx, cancel := context.WithCancel(ctTimeout(t))
	defer cancel()
	layer.remote = &cancelCutAfterPut{fakeChunkRemote: remote, cancel: cancel}
	var out bytes.Buffer
	log.SetOutput(&out)
	_ = logging.Configure("info")
	if _, err := layer.Cut(ctx); err == nil {
		t.Fatal("aborted staging published")
	}
	line := out.String()
	for _, field := range []string{"level=INFO", "noop=false", "candidates=5", "compared=3", "uploaded=3", "staged=3"} {
		if !strings.Contains(line, field) {
			t.Fatalf("lost staged work %s: %s", field, line)
		}
	}
}
