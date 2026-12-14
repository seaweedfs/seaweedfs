package answer

import (
	"strings"
	"testing"
)

func TestReviewFailoverDomainAnswerRequiresRecovery(t *testing.T) {
	for _, code := range []string{"remote_unavailable", "not_admitted", "outcome_unknown"} {
		for _, retryable := range []bool{false, true} {
			p, err := Lookup(PossiblyAdmitted, ForContract(Failover, Domain(code, retryable, "server diagnosis")))
			if err != nil || p.Code != code || p.Retryable != retryable {
				t.Fatalf("domain fields changed: %+v %v", p, err)
			}
			if retryable && (p.Retry != Recover || !strings.Contains(p.Cure, "read the current authority line before another move")) {
				t.Errorf("%s: unsafe retry %+v", code, p)
			}
			if !retryable && (p.Retry == Resend || p.Cure != "server diagnosis") {
				t.Errorf("non-retryable answer changed: %+v", p)
			}
		}
	}
}
