package layout

import (
	"errors"
	"testing"
)

// THE PIN of 'forbid a different write, not duplicate sends' (Binding.Before):
// while a record write's reply is lost, only that write, byte for byte, may
// be sent again on its generation; any other write (an abort of its session,
// another commit, a begin) is refused before it is sent, and the pending
// write stays pending. The store's bound ReadHead also resends it before any
// new decision (chunkstore TestBlock12StopInAPendingCommitsWindowWritesNoAbort
// pins the pair end to end); this pins Before on its own.
func TestBindingWhileAReplyIsLostOnlyTheSameWriteGoes(t *testing.T) {
	h := idleHead()
	b := NewBinding(h)
	commit := h.clone()
	commit.Activity = Activity{Kind: ActSnap, Session: "s-7"}
	if readNow, _ := b.Failed(h.Gen, commit, CauseCommit, errors.New("connection reset by peer"), false, false); readNow || !b.Pending() {
		t.Fatalf("a write with no answer: readNow %t pending %t; want it pending, no read yet", readNow, b.Pending())
	}
	if resend, err := b.Before(h.Gen, commit); err != nil || !resend {
		t.Fatalf("the same write sent again: resend %t err %v; want it admitted as the resend", resend, err)
	}
	for name, other := range map[string]Head{
		"an abort of its session": func() Head { x := h.clone(); x.Activity = Activity{Kind: ActIdle}; x.Position = h.Position; return x }(),
		"another session's begin": func() Head { x := h.clone(); x.Activity = Activity{Kind: ActSnap, Session: "s-9"}; return x }(),
	} {
		if sameWrite(other, commit) {
			t.Fatalf("fixture: %s encodes as the pending write", name)
		}
		if _, err := b.Before(h.Gen, other); !errors.Is(err, ErrBusy) {
			t.Fatalf("%s while a reply is lost: %v; want ErrBusy before any send", name, err)
		}
		if !b.Pending() {
			t.Fatalf("after refusing %s the pending write is no longer pending", name)
		}
	}
}
