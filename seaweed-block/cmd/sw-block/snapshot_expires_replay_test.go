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

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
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

// replayHolder refuses a request id whose body differs from the first one it
// recorded (expiry or labels, as the real fingerprint check) and lists the
// published snapshot with the recorded expiry and request id.
type replayHolder struct {
	mu       sync.Mutex
	expiry   int64
	labels   string
	posts    []int64
	listWait time.Duration
}

func (h *replayHolder) serve(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	switch {
	case r.Method == http.MethodPost && r.URL.Path == "/chunk/snapshot":
		var req struct {
			RequestID   string            `json:"requestID"`
			ExpiresAtNs int64             `json:"expiresAtNs"`
			Labels      map[string]string `json:"labels"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		h.mu.Lock()
		h.posts = append(h.posts, req.ExpiresAtNs)
		same := req.ExpiresAtNs == h.expiry && fmt.Sprint(req.Labels) == h.labels
		h.mu.Unlock()
		if !same {
			w.WriteHeader(http.StatusConflict)
			fmt.Fprint(w, `{"code":"operation_conflict","message":"chunkstore: snapshot operation intent conflict","retryable":false}`)
			return
		}
		w.Header().Set("Location", "/operations/"+req.RequestID)
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprintf(w, `{"operation_id":%q,"state":"succeeded","result":{"name":"daily","expiresAtNs":%d}}`, req.RequestID, req.ExpiresAtNs)
	case r.Method == http.MethodGet && r.URL.Path == "/chunk/snapshots":
		time.Sleep(h.listWait)
		fmt.Fprintf(w, `{"volumeID":"v1","snapshots":[{"name":"daily","expiresAtNs":%d,"operationID":"req-1","headGen":2,"headEpoch":1,"cutLSN":1,"createdNs":1,"state":"","labels":null,"consistency":"crash","parent":null}],"next":""}`, h.expiry)
	default:
		http.NotFound(w, r)
	}
}

func (h *replayHolder) sent() []int64 {
	h.mu.Lock()
	defer h.mu.Unlock()
	return append([]int64(nil), h.posts...)
}

// A resend refused again because another body field changed (here a label)
// answers that operation_conflict as is: exit 1, no second resend, not
// outcome_unknown.
func TestSnapshotReplayRefusedAgainAnswersTheConflict(t *testing.T) {
	h := &replayHolder{expiry: time.Now().Add(time.Hour).UnixNano(), labels: fmt.Sprint(map[string]string{"tier": "gold"})}
	server := httptest.NewServer(http.HandlerFunc(h.serve))
	defer server.Close()
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", server.URL, "--name", "daily", "--request-id", "req-1", "--expires", "1h", "--label", "tier=silver")
	sent := h.sent()
	if exit != 1 || !strings.Contains(out, `"code":"operation_conflict"`) || strings.Contains(out, "outcome_unknown") {
		t.Fatalf("exit %d out %s stderr %s; want the second operation_conflict, exit 1", exit, out, diag)
	}
	if len(sent) != 2 || sent[1] != h.expiry {
		t.Fatalf("sends %v; want the new expiry, then one resend with the recorded %d", sent, h.expiry)
	}
}

// The resend stays inside the command's one admission deadline: when the
// list read leaves too little of --timeout, nothing more is sent and the
// answer is outcome_unknown with the recovery line.
func TestSnapshotReplayKeepsTheAdmissionDeadline(t *testing.T) {
	shortLoop(t, 4*time.Second, 20*time.Millisecond, 20*time.Millisecond)
	h := &replayHolder{expiry: time.Now().Add(time.Hour).UnixNano(), labels: fmt.Sprint(map[string]string(nil)), listWait: 300 * time.Millisecond}
	server := httptest.NewServer(http.HandlerFunc(h.serve))
	defer server.Close()
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", server.URL, "--name", "daily", "--request-id", "req-1", "--expires", "1h", "--timeout", "1200ms")
	if sent := h.sent(); len(sent) != 1 {
		t.Fatalf("sends %v (stderr %s); want no resend once the deadline leaves no time for it", sent, diag)
	}
	window := fmt.Sprintf("only while its original receipt is still retained: receipts live in a bounded %d-slot index", chunkstore.SnapshotOperationsRetained)
	if exit != 3 || !strings.Contains(out, "outcome_unknown") || !strings.Contains(out, "passed before the resend") || !strings.Contains(out, "--expires-at-ns") || !strings.Contains(out, window) {
		t.Fatalf("exit %d out %s stderr %s; want outcome_unknown naming the deadline and the recovery", exit, out, diag)
	}
}

// A failed write of the admission's answer keeps that answer's exit: an
// outcome_unknown admission stays 3, never 1.
func TestSnapshotAdmissionWriteFailureKeepsTheUnknownExit(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusServiceUnavailable)
		fmt.Fprint(w, `{"code":"outcome_unknown","message":"admission not confirmed","retryable":true}`)
	}))
	defer srv.Close()
	var diag strings.Builder
	exit := chunkObserveSnapshot(srv.URL, time.Second, map[string]any{"requestID": "original", "volumeID": "v1"}, false, failWriter{}, &diag)
	if exit != 3 || !strings.Contains(diag.String(), "write the result") {
		t.Fatalf("exit %d stderr %s; want 3 and the write failure named", exit, diag.String())
	}
}

// syncBuffer is a stderr the holder can read while the command runs.
type syncBuffer struct {
	mu sync.Mutex
	b  strings.Builder
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// Progress between requests reaches stderr while the command runs, not when
// admission ends: the second request already sees the first one's line.
func TestSnapshotAdmissionProgressIsLive(t *testing.T) {
	shortLoop(t, 2*time.Second, 20*time.Millisecond, 20*time.Millisecond)
	var diag syncBuffer
	var posts int
	var sawProgress bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method != http.MethodPost {
			http.NotFound(w, r)
			return
		}
		posts++
		if posts == 1 {
			w.WriteHeader(http.StatusServiceUnavailable)
			fmt.Fprint(w, timedOut)
			return
		}
		sawProgress = strings.Contains(diag.String(), "request 1 ended: remote_unavailable")
		w.Header().Set("Location", "/operations/original")
		w.WriteHeader(http.StatusAccepted)
		fmt.Fprint(w, `{"operation_id":"original","state":"succeeded","result":{"name":"daily"}}`)
	}))
	defer srv.Close()
	var out strings.Builder
	exit := chunkObserveSnapshot(srv.URL, 10*time.Second, map[string]any{"requestID": "original", "volumeID": "v1"}, false, &out, &diag)
	if exit != 0 || posts != 2 || !sawProgress {
		t.Fatalf("exit %d posts %d progress-before-the-second-request %t stderr %s", exit, posts, sawProgress, diag.String())
	}
}

// A replay after the original's receipt retired is a new request, which the
// kept snapshot refuses as snapshot_exists: the command then says how to
// tell whether the snapshot is this request's own, and keeps the answer.
func TestSnapshotExistsSaysHowToTellItIsYours(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusConflict)
		fmt.Fprint(w, `{"code":"snapshot_exists","message":"snapshot name already belongs to another operation","retryable":false}`)
	}))
	defer srv.Close()
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", srv.URL, "--name", "daily", "--request-id", "req-1", "--expires-at-ns", "1796625760076773300")
	want := []string{`operationID "req-1"`, srv.URL + "/chunk/snapshots?volume=v1&prefix=daily", fmt.Sprintf("evicted from the holder's bounded %d-slot index", chunkstore.SnapshotOperationsRetained)}
	for _, w := range want {
		if !strings.Contains(diag, w) {
			t.Fatalf("stderr %s; want %q", diag, w)
		}
	}
	if exit == 0 || !strings.Contains(out, `"code":"snapshot_exists"`) {
		t.Fatalf("exit %d out %s; want the snapshot_exists answer kept", exit, out)
	}
}
