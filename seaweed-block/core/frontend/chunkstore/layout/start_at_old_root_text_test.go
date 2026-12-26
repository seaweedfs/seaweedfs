package layout

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// THE REFUSAL AT AN OLD LOCAL ROOT SAYS WHAT TO DO:
// a copy that carried a landed claim (its store is marked) asks to claim a
// record Detached at exactly the version it names: refused, zero record
// writes, and the text tells the operator the next step: a claim starts on a
// fresh local root, and this root is kept and never reused: 1.2 has no
// command that removes it safely. The refusal says one thing: it no longer
// says "until an operator removes it".
func TestStartAtRefusalAtAnOldRootSaysToStartOnAFreshRoot(t *testing.T) {
	ctx := context.Background()
	st := writtenDetached(t, "v-old-root")
	at, local := claimArgs(t, st)
	local.Claimed = true
	before := st.updates
	_, err := StartAt(ctx, st, "srv-t", Endpoint{}, local, at)
	if !errors.Is(err, ErrStaleLocalRoot) || st.updates != before {
		t.Fatalf("a claim by a copy that carried a landed claim: %v (%d record writes); want ErrStaleLocalRoot and none", err, st.updates-before)
	}
	const line = "start the claim with a fresh --durable-root; keep this root, 1.2 has no command that removes it safely"
	if !strings.Contains(err.Error(), line) || !strings.Contains(err.Error(), "never claims again") || !strings.Contains(err.Error(), "do not reuse it)") || strings.Contains(err.Error(), "until an operator removes it") {
		t.Fatalf("the refusal at an old root does not print the next step:\n  got:  %v\n  want it to contain: %s", err, line)
	}
}
