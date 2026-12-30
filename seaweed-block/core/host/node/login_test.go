package node

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
)

// A volume with a login: the secret goes on once, in the answer of a done attach
// or wake. An attach without it helps nobody, and one that nobody asked for, or
// at another place, says that the answer is not understood.
func TestPassOnTheSecret(t *testing.T) {
	const secret = "DHHC-1:00:AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh+KfiaR:"
	const host = `"hostNQN":"nqn.2014-08.org.nvmexpress:uuid:h","hostID":"h","address":"127.0.0.1:1"`
	login := []string{"--attach-rights", "--nvme-login"}
	with := func(s string) string { return `,"dhchapSecret":"` + s + `"}` }
	for _, c := range []struct {
		name, call string
		args       []string
		status     int
		answer     string
		outcome    string
	}{
		{"attach", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(secret), outAttached},
		{"wake", callWake, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(secret), outWoken},
		{"save", callSave, login, 200, `{"volumeID":"n1","right":"c.x.7"}`, outSaved},
		{"attach, no secret", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + `}`, outNotKnown},
		{"wake, no secret", callWake, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + `}`, outNotKnown},
		{"attach, half a secret", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(secret[:40]), outNotKnown},
		{"attach, a secret and more", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(secret+`\n`), outNotKnown},
		{"attach, a wrong check sum", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(strings.Replace(secret, "AAEC", "AAED", 1)), outNotKnown},
		{"wake, a wrong check sum", callWake, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(strings.Replace(secret, "iaR:", "iaQ:", 1)), outNotKnown},
		{"attach, a hash of the key", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(strings.Replace(secret, ":00:", ":01:", 1)), outNotKnown},
		{"attach, a secret and no name", callAttach, login, 200, `{"volumeID":"n1","right":"c.x.8","address":"127.0.0.1:1"` + with(secret), outNotKnown},
		{"save with a secret", callSave, login, 200, `{"volumeID":"n1","right":"c.x.7"` + with(secret), outNotKnown},
		{"a refusal with a secret", callAttach, login, 409, `{"code":"right_mismatch","message":"m"` + with(secret), outNotKnown},
		{"attach without a login", callAttach, []string{"--attach-rights"}, 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(secret), outNotKnown},
		{"the login is off again", callAttach, append(slices.Clone(login), "--nvme-login=false"), 200, `{"volumeID":"n1","right":"c.x.8",` + host + with(secret), outNotKnown},
	} {
		t.Run(c.name, func(t *testing.T) {
			var sent atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				sent.Add(1)
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.answer)
			}))
			defer s.Close()
			call := map[string]rightCall{callAttach: {Expect: "c.x.7", Host: "vm"}, callSave: {Right: "c.x.7"}, callWake: {Right: "c.x.7", Host: "vm"}}[c.call]
			a := passOn(context.Background(), wishAt(s, c.args...), c.call, call, "id,7")
			if a.Outcome != c.outcome || sent.Load() != 1 {
				t.Errorf("the caller hears %s %s after %d calls; want %s after one", a.Outcome, a.Reason, sent.Load(), c.outcome)
			}
			want := ""
			if c.outcome == outAttached || c.outcome == outWoken {
				want = secret
			}
			if a.DHCHAPSecret != want || want == "" && a.HostNQN+a.HostID != "" || strings.Contains(a.Detail, "DHHC") {
				t.Errorf("a done attach or wake, and no other answer, has the secret; this one: %+v", a)
			}
		})
	}
}

// A process with a login refuses the old permission for a network address.
func TestTheLoginNeedsNoOtherPermission(t *testing.T) {
	for _, c := range []struct {
		listen string
		theirs []string
		want   bool
	}{
		{"127.0.0.1", nil, false},
		{"10.0.0.1", nil, true},
		{"10.0.0.1", []string{"--attach-rights", "--nvme-login"}, false},
		{"10.0.0.1", []string{"--nvme-login", "--nvme-login=false"}, true},
	} {
		n := &Node{setup: Setup{Listen: c.listen}}
		if got := slices.Contains(n.allArgs(diskFile{}, "", "n1", 1<<30, nil, c.theirs), "--allow-external-nvme-bind"); got != c.want {
			t.Errorf("%s with %q: --allow-external-nvme-bind %t; want %t", c.listen, c.theirs, got, c.want)
		}
	}
	// The set-up has another address now; the volume has the one from before.
	for listen, own := range map[string]string{"127.0.0.1": "10.0.0.1:21000", "10.0.0.1": "127.0.0.1:21000"} {
		n := &Node{setup: Setup{Listen: listen}}
		if got, want := slices.Contains(n.allArgs(diskFile{}, "", "n1", 1<<30, []string{own}, nil), "--allow-external-nvme-bind"), own == "10.0.0.1:21000"; got != want {
			t.Errorf("at %s, set-up %s: --allow-external-nvme-bind %t; want %t", own, listen, got, want)
		}
	}
}
