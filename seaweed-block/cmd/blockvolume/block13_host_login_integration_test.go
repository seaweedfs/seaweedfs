//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"errors"
	"net"
	"slices"
	"testing"
	"time"
)

// A volume with --nvme-login through the program: the secret comes once, in the
// answer of a done attach or wake, and a host gets in with it and not without.
// The secret of before gets nobody in after the next attach or wake. On a network
// address too, where the process takes no other permission beside the login.
func TestBlock13Host_TheLogin(t *testing.T) {
	for _, where := range []string{"loopback", "a network address"} {
		t.Run(where, func(t *testing.T) {
			h := newHosted(t, newWished(t), true)
			if where != "loopback" {
				h.m.kill(t)
				h.setup.Listen = networkAddress(t)
				h.write(t, hostSetupFile, h.setup)
				h.start(t)
			}
			c := h.first(0)
			c["args"] = append(slices.Clone(theirs), "--attach-rights", "--nvme-login")
			up := h.call(t, "start", c)
			host, _, err := net.SplitHostPort(up.Address)
			if up.Outcome != "serving" || err != nil || host != h.setup.Listen {
				t.Fatalf("the start: %+v; want serving at %s", up, h.setup.Listen)
			}

			var before hostAnswer
			next := func(name string, args map[string]any) hostAnswer {
				t.Helper()
				a := h.attached(t, name, args)
				if a.DHCHAPSecret == "" || a.DHCHAPSecret == before.DHCHAPSecret {
					t.Fatalf("%s: a secret: %t; want one, and another one than before", name, a.DHCHAPSecret != "")
				}
				if before.Right != "" {
					before.mustNotDial(t, "after the next "+name)
					old := a
					old.DHCHAPSecret = before.DHCHAPSecret
					if c, err := old.dial(t); !errors.Is(err, errLoginFailed) {
						if err == nil {
							c.close()
						}
						t.Errorf("after the next %s, with the new name and the secret of before: %v; want a login that failed", name, err)
					}
				}
				before = a
				return a
			}
			a := next("attach", h.attachCall(1, "none"))
			none := a
			none.DHCHAPSecret = ""
			if c, err := none.dial(t); err == nil {
				c.close()
				t.Error("a host got in without a login")
			}
			first, m := a.mustDial(t), marks("login")
			for lba, b := range m {
				first.write(t, lba, b)
			}
			first.flush(t)
			requireNo(t, "an attach that expects another right", h.call(t, "attach", h.attachCall(1, "none")), "not_done", "right_mismatch")

			h.saved(t, 1, a.Right)
			w := next("wake", h.wakeCall(1, a.Right))
			second := w.mustDial(t)
			for lba, b := range m {
				if got := second.read(t, lba, len(b)); !slices.Equal(got, b) {
					t.Errorf("block %d is not what was written before the save", lba)
				}
			}
			l := next("attach", h.attachCall(1, w.Right))
			l.mustDial(t).close()
			h.shows(t, 30*time.Second, l.Right, "open")
			h.keptNowhere(t, a, w, l)
		})
	}
}

// networkAddress is an address of this host that is not loopback.
func networkAddress(t *testing.T) string {
	t.Helper()
	all, err := net.InterfaceAddrs()
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range all {
		if n, ok := a.(*net.IPNet); ok && n.IP.To4() != nil && n.IP.IsGlobalUnicast() {
			return n.IP.String()
		}
	}
	t.Fatalf("this host has no network address: %v", all)
	return ""
}
