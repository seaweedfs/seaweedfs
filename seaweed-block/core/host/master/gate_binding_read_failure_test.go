package master

import (
	"log"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/authority"
)

// bindingFailingProbe is switchProbe whose fencing round first makes the
// master's workspace binding store fail a write (its file replaced by a
// directory, so the write's rename fails), which latches the store
// uncertain: every later read answers restart-required. It does this once.
type bindingFailingProbe struct {
	*switchProbe
	once  sync.Once
	fault func()
}

func (p *bindingFailingProbe) FencePromotionCandidates(volume string, current authority.AuthorityBasis, survivors []PromotionCandidateEvidence) (PromotionProbeResult, error) {
	p.once.Do(p.fault)
	return p.switchProbe.FencePromotionCandidates(volume, current, survivors)
}

// A binding store that turns uncertain while the gate probes (the probe runs
// without the workspace lock) makes the tick's post-probe binding read fail.
// The tick returns the error and its replace decision is reported as not
// submitted, with the error, instead of vanishing with the tick.
func TestABindingReadFailureAfterTheProbeReportsTheDecisionNotSubmitted(t *testing.T) {
	buf := &lockedBuffer{}
	dir := t.TempDir()
	h := newBootGraceMaster(t, Config{Logger: log.New(buf, "", 0), LifecycleStoreDir: dir})
	defer closeTestMaster(t, h)
	base, ok := h.promotionProber.(*switchProbe)
	if !ok {
		t.Fatalf("fixture: the master's prober is %T, want *switchProbe", h.promotionProber)
	}
	var faultErr error
	h.SetPromotionEvidenceProvider(&bindingFailingProbe{switchProbe: base, fault: func() {
		file := filepath.Join(dir, "workspace-bindings", "bindings.json")
		if err := os.RemoveAll(file); err != nil {
			faultErr = err
			return
		}
		if err := os.MkdirAll(file, 0o755); err != nil {
			faultErr = err
			return
		}
		if err := h.lifecycle.WorkspaceBindings.Retire("vol-other", "node-x", 1); err == nil {
			faultErr = os.ErrInvalid // the write was expected to fail
		}
	}})
	ineligible := restarting
	ineligible.eligible = false
	ingestRF3Incarnations(t, h, ineligible, readySlot("r2-a"), readySlot("r3-a"))
	_, err := h.RunLifecycleProductTick()
	if faultErr != nil {
		t.Fatalf("fixture: the binding store did not fail its write: %v", faultErr)
	}
	if err == nil || !strings.Contains(err.Error(), "restart required") {
		t.Fatalf("tick error %v, want the binding store's restart-required error", err)
	}
	pattern := `promotion gate volume=vol-rf3 decision=replace\(fenced_at=2\) not submitted: the workspace bindings could not be read after the probe: .*restart required`
	if !regexp.MustCompile(pattern).MatchString(buf.String()) {
		t.Fatalf("no log line matching %q:\n%s", pattern, buf.String())
	}
}
