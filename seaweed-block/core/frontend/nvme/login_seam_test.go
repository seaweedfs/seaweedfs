package nvme_test

import (
	"testing"
	"testing/synctest"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// What the login tests ask of the target.

// needLogin makes target ask each host for the proof that it has the secret of
// the right; before Start.
func needLogin(t *nvme.Target) { t.NeedLogin() }

// Without a login the numbers go on as they always did, also past the last number
// of the login's round: a data queue without a login has only the number.
func TestControllerNumbersWithoutALogin(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newOneHostRig(t, nil)
		pair := hostPair{name: "nqn.2014-08.org.nvmexpress:uuid:a", id: [16]byte{1}}
		nvme.SetTestNextControllerID(r.target, 0xffee)
		for i, want := range []uint16{0xffee, 0xffef, 0xfff0, 0xfff1} {
			h := r.newHost(pair)
			if g := h.connect(0, 0xffff); !g.ok() || g.dw0 != uint32(want) {
				t.Errorf("connect %d: %v, number 0x%x; want 0x%x", i, g, g.dw0, want)
			}
		}
	})
}

// secretOf is the secret in the answer of an attach, in the form that Linux
// takes: DHHC-1:00:...: . "": the answer has none.
func secretOf(h nvme.AttachedHost) string { return h.Secret }

// lateTimer keeps the timer of every later login from running, as on a machine
// that is too busy; before Start.
func lateTimer(t *nvme.Target) bool { nvme.HoldLoginTimer(t); return true }
