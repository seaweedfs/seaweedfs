package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// expiresHolder is a holder that keeps a request id's first expiry, refuses
// the same id with another expiry as a changed request (operation_conflict,
// as the real holder's fingerprint check does), and lists the published
// snapshot with its expiry and, unless old, the request id that published it.
type expiresHolder struct {
	mu        sync.Mutex
	recorded  map[string]int64
	sent      []int64
	old       bool // a holder that does not report operationID
	published bool
}

func (h *expiresHolder) serve(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/chunk/snapshot":
		var req struct {
			RequestID   string `json:"requestID"`
			ExpiresAtNs int64  `json:"expiresAtNs"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		h.sent = append(h.sent, req.ExpiresAtNs)
		if first, ok := h.recorded[req.RequestID]; ok && first != req.ExpiresAtNs {
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"code":"operation_conflict","message":"chunkstore: snapshot operation intent conflict","retryable":false}`)
			return
		}
		if _, ok := h.recorded[req.RequestID]; !ok {
			h.recorded[req.RequestID] = req.ExpiresAtNs
		}
		w.Header().Set("Location", "/operations/"+req.RequestID)
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"operation_id":%q,"state":"succeeded","result":{"name":"daily","expiresAtNs":%d}}`, req.RequestID, req.ExpiresAtNs)
	case r.Method == http.MethodGet && r.URL.Path == "/chunk/snapshots":
		var entries []string
		if h.published {
			for id, exp := range h.recorded {
				if h.old {
					entries = append(entries, fmt.Sprintf(`{"name":"daily","expiresAtNs":%d,"headGen":2,"headEpoch":1,"cutLSN":1,"createdNs":1,"state":"","labels":null,"consistency":"crash","parent":null}`, exp))
				} else {
					entries = append(entries, fmt.Sprintf(`{"name":"daily","expiresAtNs":%d,"operationID":%q,"headGen":2,"headEpoch":1,"cutLSN":1,"createdNs":1,"state":"","labels":null,"consistency":"crash","parent":null}`, exp, id))
				}
			}
		}
		fmt.Fprintf(w, `{"volumeID":"v1","snapshots":[%s],"next":""}`, strings.Join(entries, ","))
	default:
		http.NotFound(w, r)
	}
}

// A relative --expires is fixed at the first send. Run again with the same
// request id after 2 s, it computes another expiry: the holder refuses that
// as a changed request, and the CLI resends once with the expiry the
// original recorded (read from the holder's list), never a new one. A holder
// that cannot say which request published the snapshot, or a snapshot not
// published yet, answers outcome_unknown with the recovery line, no resend.
func TestSnapshotReplayWithRelativeExpiresKeepsTheOriginalExpiry(t *testing.T) {
	for _, c := range []struct {
		name            string
		old, published  bool
		wantExit        int
		wantResent      bool
		wantOutContains string
	}{
		{name: "replay reads the recorded expiry", published: true, wantExit: 0, wantResent: true, wantOutContains: `"name":"daily"`},
		{name: "older holder without operationID", old: true, published: true, wantExit: 3, wantOutContains: "outcome_unknown"},
		{name: "not published yet", published: false, wantExit: 3, wantOutContains: "outcome_unknown"},
	} {
		h := &expiresHolder{recorded: map[string]int64{}, old: c.old, published: c.published}
		server := httptest.NewServer(http.HandlerFunc(h.serve))
		args := []string{"--volume", "v1", "--status-addr", server.URL, "--name", "daily", "--request-id", "req-1", "--expires", "1h"}
		exit0, out0, diag0 := runChunk(append([]string{"snapshot"}, args...)...)
		if exit0 != 0 {
			t.Fatalf("%s: first send: exit %d out %s stderr %s", c.name, exit0, out0, diag0)
		}
		first := h.recorded["req-1"]
		if !strings.Contains(diag0, fmt.Sprintf("--expires-at-ns %d", first)) {
			t.Fatalf("%s: the first run did not print its absolute expiry %d: %s", c.name, first, diag0)
		}
		time.Sleep(2 * time.Second)
		exit, out, diag := runChunk(append([]string{"snapshot"}, args...)...)
		server.Close()
		if exit != c.wantExit || !strings.Contains(out, c.wantOutContains) {
			t.Fatalf("%s: replay: exit %d out %s stderr %s; want exit %d with %q", c.name, exit, out, diag, c.wantExit, c.wantOutContains)
		}
		last := h.sent[len(h.sent)-1]
		if c.wantResent && (len(h.sent) != 3 || last != first) {
			t.Fatalf("%s: sends %v; want the refused new expiry, then the original %d", c.name, h.sent, first)
		}
		if !c.wantResent {
			if len(h.sent) != 2 {
				t.Fatalf("%s: sends %v; want no resend after the refusal", c.name, h.sent)
			}
			if !strings.Contains(out+diag, "--expires-at-ns") {
				t.Fatalf("%s: no recovery line: %s %s", c.name, out, diag)
			}
		}
	}
}
