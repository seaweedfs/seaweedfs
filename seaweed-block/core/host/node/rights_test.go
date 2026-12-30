package node

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync/atomic"
	"testing"
)

func wishAt(server *httptest.Server, args ...string) wish {
	return wish{Args: append([]string{"--named-volume", "n1", "--nvme-listen", "127.0.0.1:1", "--status-addr", strings.TrimPrefix(server.URL, "http://")}, args...)}
}

// What the process answers and what the caller hears. Only a whole answer that
// fits the call is a done one, and each call is sent once.
func TestPassOn(t *testing.T) {
	const host = `"hostNQN":"nqn.2014-08.org.nvmexpress:uuid:secret","hostID":"secret","address":"127.0.0.1:1"`
	for _, c := range []struct {
		name, call string
		status     int
		answer     string
		outcome    string
		reason     string
		again      bool
	}{
		{"attached", callAttach, 200, `{"volumeID":"n1","right":"c.x.8",` + host + `}`, outAttached, "", false},
		{"woken", callWake, 200, `{"volumeID":"n1","right":"c.x.8",` + host + `}`, outWoken, "", false},
		{"saved", callSave, 200, `{"volumeID":"n1","right":"c.x.7"}`, outSaved, "", false},
		{"saved, another right", callSave, 200, `{"volumeID":"n1","right":"c.x.8"}`, outNotKnown, "save_not_answered", false},
		{"saved, another volume", callSave, 200, `{"volumeID":"n2","right":"c.x.7"}`, outNotKnown, "save_not_answered", false},
		{"an attach without a name", callAttach, 200, `{"volumeID":"n1","right":"c.x.8","hostNQN":"nqn.2014-08.org.nvmexpress:uuid:secret"}`, outNotKnown, "attach_not_answered", false},
		{"woken with the right before", callWake, 200, `{"volumeID":"n1","right":"c.x.7",` + host + `}`, outNotKnown, "wake_not_answered", false},
		{"attached with the right before", callAttach, 200, `{"volumeID":"n1","right":"c.x.7",` + host + `}`, outNotKnown, "attach_not_answered", false},
		{"woken on another copy", callWake, 200, `{"volumeID":"n1","right":"d.x.8",` + host + `}`, outNotKnown, "wake_not_answered", false},
		{"two further", callWake, 200, `{"volumeID":"n1","right":"c.x.9",` + host + `}`, outNotKnown, "wake_not_answered", false},
		{"a number in another form", callWake, 200, `{"volumeID":"n1","right":"c.x.08",` + host + `}`, outNotKnown, "wake_not_answered", false},
		{"no number", callAttach, 200, `{"volumeID":"n1","right":"c.x",` + host + `}`, outNotKnown, "attach_not_answered", false},
		{"woken, to be sent again", callWake, 200, `{"volumeID":"n1","right":"c.x.8","retryable":true,` + host + `}`, outNotKnown, "wake_not_answered", false},
		{"a name and another identifier", callWake, 200, `{"volumeID":"n1","right":"c.x.8","hostNQN":"nqn.2014-08.org.nvmexpress:uuid:other","hostID":"secret","address":"127.0.0.1:1"}`, outNotKnown, "wake_not_answered", false},
		{"another address", callWake, 200, `{"volumeID":"n1","right":"c.x.8","hostNQN":"nqn.2014-08.org.nvmexpress:uuid:secret","hostID":"secret","address":"127.0.0.1:2"}`, outNotKnown, "wake_not_answered", false},
		{"half an answer", callWake, 200, `{"volumeID":"n1","right":"c.x.8",` + host, outNotKnown, "wake_not_answered", false},
		{"an empty object", callSave, 200, `{}`, outNotKnown, "save_not_answered", false},
		{"no code", callSave, 500, `{}`, outNotKnown, "save_not_answered", false},
		{"sent elsewhere", callSave, 307, ``, outNotKnown, "save_not_answered", false},
		{"busy", callSave, 409, `{"code":"attach_busy","message":"m","retryable":true}`, outNotDone, "attach_busy", true},
		{"not alive", callSave, 409, `{"code":"right_not_alive","message":"m","retryable":false}`, outNotDone, "right_not_alive", false},
		{"faulted", callWake, 409, `{"code":"volume_faulted","message":"m"}`, outNotDone, "volume_faulted", false},
		{"a save with a name", callSave, 200, `{"volumeID":"n1","right":"c.x.7",` + host + `}`, outNotKnown, "save_not_answered", false},
		{"a refusal with a name", callAttach, 409, `{"code":"right_mismatch","message":"m",` + host + `}`, outNotKnown, "attach_not_answered", false},
		{"done, with a code", callSave, 200, `{"volumeID":"n1","right":"c.x.7","code":"attach_busy"}`, outNotKnown, "save_not_answered", false},
		{"a code that nobody knows", callSave, 409, `{"code":"later","message":"m","retryable":true}`, outNotKnown, "save_not_answered", false},
		{"internal", callAttach, 500, `{"code":"internal","message":"m"}`, outNotKnown, "attach_not_answered", false},
		{"a known code, another status", callWake, 503, `{"code":"volume_faulted","message":"m"}`, outNotKnown, "wake_not_answered", false},
		{"not alive, to be sent again", callSave, 409, `{"code":"right_not_alive","message":"m","retryable":true}`, outNotKnown, "save_not_answered", false},
		{"busy, not to be sent again", callSave, 409, `{"code":"attach_busy","message":"m"}`, outNotKnown, "save_not_answered", false},
		{"not saved, to a save", callSave, 409, `{"code":"not_saved","message":"m"}`, outNotKnown, "save_not_answered", false},
		{"not alive, to a wake", callWake, 409, `{"code":"right_not_alive","message":"m"}`, outNotKnown, "wake_not_answered", false},
		{"too long, a good beginning", callSave, 200, `{"volumeID":"n1","right":"c.x.7"}` + strings.Repeat(" ", maxFile), outNotKnown, "save_not_answered", false},
		{"a second answer behind it", callSave, 200, `{"volumeID":"n1","right":"c.x.7"}{}`, outNotKnown, "save_not_answered", false},
		{"in the store", callSync, 200, `{"volumeID":"n1","right":"c.x.7","cutLSN":42,"headGen":3}`, outInStore, "", false},
		{"in the store, without its record", callSync, 200, `{"volumeID":"n1","right":"c.x.7","cutLSN":42}`, outNotKnown, "agentsync_not_answered", true},
		{"in the store, without a position", callSync, 200, `{"volumeID":"n1","right":"c.x.7","headGen":3}`, outNotKnown, "agentsync_not_answered", true},
		{"in the store, position null", callSync, 200, `{"volumeID":"n1","right":"c.x.7","cutLSN":null,"headGen":3}`, outNotKnown, "agentsync_not_answered", true},
		{"in the store, position 0", callSync, 200, `{"volumeID":"n1","right":"c.x.7","cutLSN":0,"headGen":3}`, outInStore, "", false},
		{"saved, with a position", callSave, 200, `{"volumeID":"n1","right":"c.x.7","cutLSN":42}`, outSaved, "", false},
		{"in the store, another right", callSync, 200, `{"volumeID":"n1","right":"c.x.8","cutLSN":42,"headGen":3}`, outNotKnown, "agentsync_not_answered", true},
		{"in the store, another volume", callSync, 200, `{"volumeID":"n2","right":"c.x.7","cutLSN":42,"headGen":3}`, outNotKnown, "agentsync_not_answered", true},
		{"not in the store", callSync, 409, `{"code":"not_in_store","message":"m","retryable":true}`, outNotDone, "not_in_store", true},
		{"stopping", callSync, 409, `{"code":"stopping","message":"m","retryable":true}`, outNotDone, "stopping", true},
		{"the process cannot tell", callSync, 503, `{"code":"outcome_unknown","message":"m","retryable":true}`, outNotKnown, "agentsync_not_answered", true},
		{"not in the store, to a save", callSave, 409, `{"code":"not_in_store","message":"m","retryable":true}`, outNotKnown, "save_not_answered", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			type sent struct {
				path string
				body map[string]any
			}
			calls := make(chan sent, 8)
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				one := sent{path: r.URL.Path}
				b, _ := io.ReadAll(r.Body)
				if err := json.Unmarshal(b, &one.body); err != nil {
					t.Errorf("%s: %v", b, err)
				}
				calls <- one
				w.Header().Set("Location", "/elsewhere")
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.answer)
			}))
			defer s.Close()
			call := rightCall{Expect: "c.x.7", Host: "vm"}
			want := map[string]any{"volumeID": "n1", "at": "id,7", "expect": "c.x.7", "host": "vm"}
			wantPath := "/chunk/attach"
			switch c.call {
			case callSave:
				call = rightCall{Right: "c.x.7"}
				want, wantPath = map[string]any{"volumeID": "n1", "at": "id,7", "right": "c.x.7"}, "/chunk/save"
			case callSync:
				call = rightCall{Right: "c.x.7"}
				want, wantPath = map[string]any{"volumeID": "n1", "at": "id,7", "right": "c.x.7"}, "/chunk/sync"
			case callWake:
				call = rightCall{Right: "c.x.7", Host: "vm"}
				want["wake"] = true
			}
			a := passOn(context.Background(), wishAt(s), c.call, call, "id,7")
			if a.Outcome != c.outcome || a.Reason != c.reason || a.Again != c.again {
				t.Errorf("the caller hears %+v; want %s %q, again: %t", a, c.outcome, c.reason, c.again)
			}
			told := httptest.NewRecorder()
			passed := func(context.Context, rightCall) Answer { return a }
			handle(told, httptest.NewRequest(http.MethodPost, "/"+c.call, strings.NewReader(`{}`)), func(rightCall) error { return nil }, passed)
			wantStatus := map[string]int{outNotDone: http.StatusConflict, outNotKnown: http.StatusServiceUnavailable}[c.outcome]
			if wantStatus == 0 {
				wantStatus = http.StatusOK
			}
			if told.Code != wantStatus {
				t.Errorf("the caller reads status %d with %s; want %d", told.Code, c.outcome, wantStatus)
			}
			position := regexp.MustCompile(`"position":[^,}]*`).FindString(told.Body.String())
			wantPosition := ""
			if c.outcome == outInStore {
				wantPosition = `"position":` + regexp.MustCompile(`"cutLSN":([0-9]+)`).FindStringSubmatch(c.answer)[1]
			}
			if position != wantPosition {
				t.Errorf("the caller reads %s; want %q in it", told.Body, wantPosition)
			}
			if n := len(calls); n != 1 {
				t.Fatalf("%d calls were sent; want one", n)
			}
			if one := <-calls; one.path != wantPath || fmt.Sprint(one.body) != fmt.Sprint(want) {
				t.Errorf("the call went to %s with %v; want %s with %v", one.path, one.body, wantPath, want)
			}
			done := c.outcome == outAttached || c.outcome == outWoken
			if done && (a.HostNQN != "nqn.2014-08.org.nvmexpress:uuid:secret" || a.HostID != "secret") || !done && (a.HostNQN != "" || a.HostID != "") || strings.Contains(a.Detail, "secret") {
				t.Errorf("the name stands in %+v; want it in a done attach or wake only", a)
			}
		})
	}
	s := httptest.NewServer(http.NotFoundHandler())
	w := wishAt(s)
	s.Close()
	if a := passOn(context.Background(), w, callSave, rightCall{Right: "c.x.7"}, "id,7"); a.Outcome != outNotKnown || a.Reason != "save_not_answered" {
		t.Errorf("without a process: %+v", a)
	}
}

// A save can take longer than any other call, and no time limit makes an answer.
// The caller's going away ends the wait.
func TestPassOnASyncWaits(t *testing.T) {
	asked := make(chan struct{})
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		close(asked)
		<-r.Context().Done()
	}))
	defer s.Close()
	ctx, leave := context.WithCancel(context.Background())
	got := make(chan Answer, 1)
	go func() { got <- passOn(ctx, wishAt(s), callSync, rightCall{Right: "c.x.7"}, "id,7") }()
	<-asked
	leave()
	if a := <-got; a.Outcome != outNotKnown || !a.Again {
		t.Errorf("the caller hears %+v; want not_known, and that it may be sent again", a)
	}
	for call, want := range map[string]bool{callSync: false, callSave: true, callAttach: true, callWake: true} {
		c, end := limitOf(context.Background(), call)
		if _, has := c.Deadline(); has != want {
			t.Errorf("%s has a time limit: %t; want %t", call, has, want)
		}
		end()
	}
}

// Without a whole answer to the question for the door nothing is sent.
func TestAskAndPass(t *testing.T) {
	for _, c := range []struct {
		name   string
		status int
		door   string
		sent   int
	}{
		{"good", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `,7"}`, 1},
		{"empty", 200, `{}`, 0},
		{"no at", 200, `{"volumeID":"n1","right":"c.x.7","door":"open"}`, 0},
		{"no door", 200, `{"volumeID":"n1","right":"c.x.7","at":"` + volumeA + `,7"}`, 0},
		{"another name", 200, `{"volumeID":"n2","right":"c.x.7","door":"open","at":"` + volumeA + `,7"}`, 0},
		{"another volume", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + strings.Repeat("f", 32) + `,7"}`, 0},
		{"no epoch", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `"}`, 0},
		{"epoch 0", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `,0"}`, 0},
		{"epoch 07", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `,07"}`, 0},
		{"half", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `,7"`, 0},
		{"too long", 200, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `,7"}` + strings.Repeat(" ", maxFile), 0},
		{"not found", 404, `{"volumeID":"n1","right":"c.x.7","door":"open","at":"` + volumeA + `,7"}`, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			var posts atomic.Int32
			s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method == http.MethodPost {
					posts.Add(1)
					_, _ = io.WriteString(w, `{"volumeID":"n1","right":"c.x.7"}`)
					return
				}
				w.WriteHeader(c.status)
				_, _ = io.WriteString(w, c.door)
			}))
			defer s.Close()
			a := askAndPass(context.Background(), wishAt(s), volumeA, callSave, rightCall{Right: "c.x.7"})
			outcome, reason := outRefused, "right_not_known"
			if c.sent == 1 {
				outcome, reason = outSaved, ""
			}
			if sent := int(posts.Load()); sent != c.sent || a.Outcome != outcome || a.Reason != reason {
				t.Errorf("%d calls were sent, and the caller hears %+v; want %d, %s %s", sent, a, c.sent, outcome, reason)
			}
		})
	}
}

func TestSameAddress(t *testing.T) {
	for _, c := range []struct {
		told, wish string
		want       bool
	}{
		{"127.0.0.1:1", "127.0.0.1:1", true},
		{"[::1]:1", "[0:0:0:0:0:0:0:1]:1", true},
		{"[2001:db8::a]:1", "[2001:DB8:0::A]:1", true},
		{"127.0.0.1:1", "[::ffff:127.0.0.1]:1", true},
		{"127.0.0.1:2", "127.0.0.1:1", false},
		{"[::2]:1", "[0:0:0:0:0:0:0:1]:1", false},
		{"", "", false},
		{"n1", "n1", false},
	} {
		if got := sameAddress(c.told, c.wish); got != c.want {
			t.Errorf("%q and %q: %t", c.told, c.wish, got)
		}
	}
}

// The whole way: the set-up's spelling is in the wish, the listener's in the answer.
func TestAnAddressInAnotherSpelling(t *testing.T) {
	s := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.WriteString(w, `{"volumeID":"n1","right":"c.1","hostNQN":"nqn.2014-08.org.nvmexpress:uuid:secret","hostID":"secret","address":"[::1]:1"}`)
	}))
	defer s.Close()
	w := wish{Args: []string{"--named-volume", "n1", "--nvme-listen", "[0:0:0:0:0:0:0:1]:1", "--status-addr", strings.TrimPrefix(s.URL, "http://")}}
	if a := passOn(context.Background(), w, callAttach, rightCall{Expect: "none", Host: "vm"}, "id,7"); a.Outcome != outAttached || a.HostID != "secret" {
		t.Errorf("the caller hears %+v; want attached", a)
	}
}

func TestIsNext(t *testing.T) {
	for _, c := range []struct {
		before, right string
		want          bool
	}{
		{"none", "c.1", true}, {"none", "c.2", false}, {"none", "c.01", false}, {"none", ".1", false}, {"none", "1", false}, {"none", "none", false},
		{"c.1", "c.2", true}, {"c.9", "c.10", true}, {"a.b.1", "a.b.2", true},
		{"c.1", "c.1", false}, {"c.1", "c.3", false}, {"c.2", "c.1", false}, {"c.1", "d.2", false}, {"c.1", "none", false}, {"c.1", "", false},
		{"c.0", "c.1", false}, {"c", "c.1", false}, {".1", ".2", false}, {"c.18446744073709551615", "c.0", false},
	} {
		if got := isNext(c.right, c.before); got != c.want {
			t.Errorf("%q after %q: %t", c.right, c.before, got)
		}
	}
}

func TestRightCallFields(t *testing.T) {
	seen := uint64(1)
	for _, c := range []struct {
		call, expect, right, host string
		good                      bool
	}{
		{callAttach, "none", "", "vm", true},
		{callAttach, "", "", "vm", false},
		{callAttach, "1", "1", "vm", false},
		{callAttach, "1", "", "", false},
		{callSave, "", "1", "", true},
		{callSave, "", "", "", false},
		{callSave, "", "1", "vm", false},
		{callWake, "", "1", "vm", true},
		{callWake, "1", "", "vm", false},
		{callWake, "", "1", "", false},
	} {
		if err := (rightCall{volumeA, &seen, c.expect, c.right, c.host}).badFor(c.call); (err == nil) != c.good {
			t.Errorf("%+v: %v", c, err)
		}
		if err := (rightCall{volumeA, nil, c.expect, c.right, c.host}).badFor(c.call); err == nil {
			t.Errorf("%+v without seen is taken", c)
		}
	}
}

func TestHasRights(t *testing.T) {
	for _, c := range []struct {
		args string
		want bool
	}{
		{"--attach-rights --chunk-control-endpoint", true},
		{"--attach-rights=true --chunk-control-endpoint=true", true},
		{"--attach-rights", false},
		{"--chunk-control-endpoint", false},
		{"--attach-rights --chunk-control-endpoint --attach-rights=false", false},
		{"--attach-rights=false --attach-rights --chunk-control-endpoint", true},
	} {
		if got := (wish{Args: strings.Fields(c.args)}).hasRights(); got != c.want {
			t.Errorf("%s: %t", c.args, got)
		}
	}
}
