package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"regexp"
	"strings"
	"sync"
	"testing"
	"time"
)

// expiresHolder keeps a request id's first expiry and refuses the same id
// with another expiry as a changed request (operation_conflict, as the real
// holder's fingerprint check does). It records every request it receives.
type expiresHolder struct {
	mu       sync.Mutex
	recorded map[string]int64
	sent     []int64
	others   int // requests other than the snapshot POST
}

func (h *expiresHolder) serve(w http.ResponseWriter, r *http.Request) {
	h.mu.Lock()
	defer h.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	if r.Method != http.MethodPost || r.URL.Path != "/chunk/snapshot" {
		h.others++
		http.NotFound(w, r)
		return
	}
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
	h.recorded[req.RequestID] = req.ExpiresAtNs
	w.Header().Set("Location", "/operations/"+req.RequestID)
	w.WriteHeader(http.StatusAccepted)
	fmt.Fprintf(w, `{"operation_id":%q,"state":"succeeded","result":{"name":"daily","expiresAtNs":%d}}`, req.RequestID, req.ExpiresAtNs)
}

var printedExpiry = regexp.MustCompile(`request id req-1: this attempt's absolute expiry is ([0-9]+) \(if this attempt's outcome is unknown, retry it with --request-id req-1 --expires-at-ns ([0-9]+)\)`)

// firstRelativeRun sends req-1 with --expires 1h and returns the absolute
// expiry it printed.
func firstRelativeRun(t *testing.T, url string) string {
	t.Helper()
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", url, "--name", "daily", "--request-id", "req-1", "--expires", "1h")
	m := printedExpiry.FindStringSubmatch(diag)
	if exit != 0 || m == nil || m[1] != m[2] {
		t.Fatalf("first run: exit %d out %s stderr %s; want success and the printed absolute expiry", exit, out, diag)
	}
	return m[1]
}

// A replay that passes the printed absolute expiry as --expires-at-ns sends
// the same body, so the holder answers it as the same operation.
func TestSnapshotReplayWithThePrintedExpiryIsTheSameOperation(t *testing.T) {
	h := &expiresHolder{recorded: map[string]int64{}}
	server := httptest.NewServer(http.HandlerFunc(h.serve))
	defer server.Close()
	printed := firstRelativeRun(t, server.URL)
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", server.URL, "--name", "daily", "--request-id", "req-1", "--expires-at-ns", printed)
	if exit != 0 || !strings.Contains(out, `"name":"daily"`) {
		t.Fatalf("replay: exit %d out %s stderr %s; want the same operation's answer", exit, out, diag)
	}
	if len(h.sent) != 2 || fmt.Sprint(h.sent[0]) != printed || h.sent[1] != h.sent[0] {
		t.Fatalf("sends %v; want the printed expiry %s twice", h.sent, printed)
	}
}

// A replay with a relative --expires computes another expiry: the holder
// refuses it as operation_conflict, the command answers that as is (exit 1,
// no resend, no other request) and names the flag and the printed value to
// replay with.
func TestSnapshotRelativeReplayAnswersTheConflictNamingThePrintedValue(t *testing.T) {
	h := &expiresHolder{recorded: map[string]int64{}}
	server := httptest.NewServer(http.HandlerFunc(h.serve))
	defer server.Close()
	first := firstRelativeRun(t, server.URL)
	time.Sleep(20 * time.Millisecond) // the next run's now differs
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", server.URL, "--name", "daily", "--request-id", "req-1", "--expires", "1h")
	if exit != 1 || !strings.Contains(out, `"code":"operation_conflict"`) {
		t.Fatalf("relative replay: exit %d out %s stderr %s; want operation_conflict, exit 1", exit, out, diag)
	}
	// This run's own value is labelled as this attempt's and never offered
	// as the original: the conflict line says so.
	m := printedExpiry.FindStringSubmatch(diag)
	if m == nil || m[1] == first || !strings.Contains(diag, "the absolute expiry this run printed is this attempt's, not the original's") {
		t.Fatalf("stderr %s; want this run's value labelled as this attempt's (not %s) and disowned as the original", diag, first)
	}
	if len(h.sent) != 2 || h.others != 0 {
		t.Fatalf("sends %v, other requests %d; want one refused send and nothing else", h.sent, h.others)
	}
	if !strings.Contains(diag, "replay with --request-id req-1 --expires-at-ns N, where N is the absolute expiry the first run printed ('request id req-1: this attempt's absolute expiry is N')") {
		t.Fatalf("stderr %s; want the replay line naming --expires-at-ns and the printed value", diag)
	}
	if !strings.Contains(diag, "if that print is lost, N is the expiresAtNs of the entry named daily whose operationID is req-1 in the holder's snapshot list (GET "+server.URL+"/chunk/snapshots?prefix=daily&volume=v1)") {
		t.Fatalf("stderr %s; want where to read N if the print is lost", diag)
	}
}
