package main

import (
	"bytes"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"sort"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type chunkRoute struct {
	path string
	body map[string]any
}

// chunkServer answers every request with status and reply, recording it.
func chunkServer(t *testing.T, status int, reply string) (*httptest.Server, *[]chunkRoute) {
	t.Helper()
	var got []chunkRoute
	results := map[string]string{} // snapshot request id -> its operation's result
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b, _ := io.ReadAll(r.Body)
		var m map[string]any
		_ = json.Unmarshal(b, &m)
		if id := r.URL.Query().Get("request_id"); r.Method == http.MethodGet && r.URL.Path == "/chunk/operations" && results[id] != "" {
			_, _ = io.WriteString(w, `{"operation_id":"`+id+`","state":"succeeded","result":`+results[id]+`}`)
			return
		}
		if r.Method != http.MethodPost {
			t.Errorf("%s %s: want POST", r.Method, r.URL.Path)
		}
		got = append(got, chunkRoute{path: r.URL.Path, body: m})
		w.Header().Set("Content-Type", "application/json")
		// A snapshot is an operation: its success answer is the operation's
		// result, read from the handle after the admission.
		if id, _ := m["requestID"].(string); status == http.StatusOK && r.Header.Get("Prefer") == "respond-async" {
			results[id] = reply
			w.Header().Set("Location", "/chunk/operations?request_id="+id)
			w.WriteHeader(http.StatusAccepted)
			_, _ = io.WriteString(w, `{"operation_id":"`+id+`","state":"accepted"}`)
			return
		}
		w.WriteHeader(status)
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv, &got
}

func runChunk(args ...string) (int, string, string) {
	var out, errb bytes.Buffer
	code := run(append([]string{"ops", "chunk"}, args...), &out, &errb)
	return code, out.String(), errb.String()
}

func TestOpsChunk_HTTPCommandsSendSpecRequests(t *testing.T) {
	srv, got := chunkServer(t, 200, `{"volumeID":"v1","cutLSN":9,"headGen":4}`)
	addr := strings.TrimPrefix(srv.URL, "http://")
	if code, out, errs := runChunk("cut", "--volume", "v1", "--status-addr", addr, "--min-lsn", "7", "--timeout", "2s"); code != 0 || out != `{"volumeID":"v1","cutLSN":9,"headGen":4}` {
		t.Fatalf("cut: %d %q %q", code, out, errs)
	}
	code, _, errs := runChunk("snapshot", "--volume", "v1", "--status-addr", srv.URL, "--name", "s1", "--label", "agent.step=npm-ci", "--consistency", "app")
	if code != 0 || !strings.Contains(errs, "request id ") {
		t.Fatalf("snapshot: %d %q (a generated request id must be printed)", code, errs)
	}
	if code, _, errs := runChunk("detach", "--volume", "v1", "--status-addr", addr); code != 0 {
		t.Fatalf("detach: %d %q", code, errs)
	}
	if len(*got) != 3 {
		t.Fatalf("requests: %+v", *got)
	}
	cut, snap, det := (*got)[0], (*got)[1], (*got)[2]
	if cut.path != "/chunk/cut" || cut.body["volumeID"] != "v1" || cut.body["minLSN"] != float64(7) || cut.body["timeoutMs"] != float64(2000) {
		t.Fatalf("cut request: %+v", cut)
	}
	labels, _ := snap.body["labels"].(map[string]any)
	if snap.path != "/chunk/snapshot" || snap.body["name"] != "s1" || snap.body["consistency"] != "app" || labels["agent.step"] != "npm-ci" ||
		len(snap.body["requestID"].(string)) != 32 {
		t.Fatalf("snapshot request: %+v", snap)
	}
	if det.path != "/chunk/detach" || det.body["volumeID"] != "v1" || det.body["timeoutMs"] != float64(120000) {
		t.Fatalf("detach request: %+v", det)
	}
	var keys []string
	for k := range snap.body {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	if strings.Join(keys, ",") != "consistency,expiresAtNs,labels,name,requestID,timeoutMs,volumeID" {
		t.Fatalf("snapshot request fields %v", keys)
	}
}

func TestOpsChunk_HTTPFailureIsTyped(t *testing.T) {
	srv, _ := chunkServer(t, 409, `{"apiVersion":1,"code":"not_primary","message":"volume v1 is not a healthy primary here","retryable":false}`)
	code, out, errs := runChunk("cut", "--volume", "v1", "--status-addr", srv.URL)
	if e := chunkErrorOut(t, out); code != chunkExitFailed || e.Code != "not_primary" || e.Message != "volume v1 is not a healthy primary here" || e.Retryable ||
		!strings.Contains(errs, "not_primary: volume v1 is not a healthy primary here") {
		t.Fatalf("refused cut: %d %q %q; want the route's error body on stdout", code, out, errs)
	}
	if code, out, _ := runChunk("cut", "--volume", "v1"); code != 2 || chunkErrorOut(t, out).Code != "bad_request" {
		t.Fatalf("cut without --status-addr: exit %d %q, want 2 and bad_request", code, out)
	}
	if code, out, _ := runChunk("snapshot", "--volume", "v1", "--status-addr", srv.URL, "--name", "s1", "--label", "nokey"); code != 2 || chunkErrorOut(t, out).Code != "bad_request" {
		t.Fatalf("a label without '=': exit %d %q, want 2 and bad_request", code, out)
	}
}

// chunkErrorOut decodes the CLI's error body from stdout.
func chunkErrorOut(t *testing.T, out string) chunkErrBody {
	t.Helper()
	var e chunkErrBody
	if err := json.Unmarshal([]byte(out), &e); err != nil || e.Code == "" {
		t.Fatalf("stdout is not an error body: %q (%v)", out, err)
	}
	if strings.Contains(e.Message, e.Code) {
		t.Fatalf("the error message repeats its code: %+v", e)
	}
	return e
}

// Every failure is the error body on stdout and a non-zero exit (B9 W2
// appendix): usage, an unreachable blockvolume, a catalog refusal.
func TestOpsChunk_ErrorsAreJSONOnStdout(t *testing.T) {
	if code, out, _ := runChunk("nope"); code != 2 || chunkErrorOut(t, out).Code != "bad_request" {
		t.Fatalf("unknown subcommand: exit %d %q", code, out)
	}
	if code, out, _ := runChunk("cut", "--bogus"); code != 2 || chunkErrorOut(t, out).Code != "bad_request" {
		t.Fatalf("unknown flag: exit %d %q", code, out)
	}
	t.Run("refused holder dial", func(t *testing.T) {
		installRefusedHolderDial(t)
		if code, out, _ := runChunk("cut", "--volume", "v1", "--status-addr", "http://holder"); code != 75 {
			t.Fatalf("unreachable blockvolume: exit %d %q", code, out)
		} else if e := chunkErrorOut(t, out); e.Code != codeUnavailableCLI || !e.Retryable {
			t.Fatalf("unreachable blockvolume: %+v, want remote_unavailable and retryable", e)
		}
	})

	store := newMemChunkStore()
	useMemChunkStore(t, store)
	src := cliVolume(t, store, "v1", "s1")
	tid, _ := layout.NewVolumeID()
	if code, out, _ := runChunk(cliArgs("restore", volArgs("source", src), volArgs("target", chunkstore.VolumeRef{Name: "v2", ID: tid}), []string{"--snapshot", "s9"})...); code != chunkExitFailed {
		t.Fatalf("restore of a missing snapshot: exit %d %q", code, out)
	} else if e := chunkErrorOut(t, out); e.Code != "snapshot_not_found" || e.Retryable {
		t.Fatalf("restore of a missing snapshot: %+v", e)
	}
}
