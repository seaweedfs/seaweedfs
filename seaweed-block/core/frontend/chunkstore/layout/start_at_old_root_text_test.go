package layout

import (
	"context"
	"errors"
	"strings"
	"testing"
)

// THE REFUSAL AT AN OLD LOCAL ROOT SAYS WHAT TO DO:
// a copy that carried a landed claim (its store is marked) asks to claim or to
// restore a record: refused, zero record writes, and the text tells the
// operator the next step: a fresh local root, and this root is kept and never
// deleted by hand: only sw-block host removes an old copy.
const keepTheRootText = "keep this root and do not delete it by hand; only sw-block host removes an old copy safely, on a disk that was given to it"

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
	wantInRefusal(t, err, "never claims again", "is retained; do not reuse it)", "start the claim with a fresh --durable-root; "+keepTheRootText)
}

func TestRecoverAtRefusalAtAnOldRootSaysToRestoreOnAFreshRoot(t *testing.T) {
	st, r, target := liveHeldByA(t, "v-old-root-restore")
	target.Claimed = true
	before := st.updates
	_, err := RecoverAt(context.Background(), st, "srv-t", Endpoint{}, target, r)
	if !errors.Is(err, ErrStaleLocalRoot) || st.updates != before {
		t.Fatalf("a restore by a copy that carried a landed claim: %v (%d record writes); want ErrStaleLocalRoot and none", err, st.updates-before)
	}
	wantInRefusal(t, err, "never claims again", "start the restore with a fresh --durable-root; "+keepTheRootText)
}

func wantInRefusal(t *testing.T, err error, lines ...string) {
	t.Helper()
	for _, line := range lines {
		if !strings.Contains(err.Error(), line) {
			t.Errorf("the refusal at an old root does not print the next step:\n  got:  %v\n  want it to contain: %s", err, line)
		}
	}
}
