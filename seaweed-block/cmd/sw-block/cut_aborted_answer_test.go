package main

import (
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// Test 9c: a cut command whose cut aborts (its copy window aborted: a save
// cause, an upload failure) answers at once 'aborted, retryable' with its
// cause; it does not poll until its timeout and answer outcome_unknown.
func TestCutCLIAnAbortedCutAnswersAtOnce(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		start := time.Now()
		polls := 0
		installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
			if r.Method == http.MethodPost {
				return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"aborting","sequence":1}`), nil
			}
			polls++
			return cutPollReply(503, `{"apiVersion":1,"code":"cut_aborted","cutID":"aborting","message":"storage: cut copy window aborted; retry cut\nstorage: cut budget revoked","retryable":true}`), nil
		})
		code, out, errOut := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut", "--deadline", time.Now().Add(30*time.Minute).Format(time.RFC3339Nano))
		if code != chunkExitFailed || polls != 1 || time.Since(start) >= 5*time.Second {
			t.Fatalf("code=%d polls=%d elapsed=%s; want a failed exit after one poll, within seconds", code, polls, time.Since(start))
		}
		if !strings.Contains(errOut, "aborted, retryable") || !strings.Contains(errOut, "budget revoked") || !strings.Contains(out, `"code":"cut_aborted"`) || strings.Contains(out, "outcome_unknown") {
			t.Fatalf("stderr=%q out=%s; want 'aborted, retryable' with the cause and the holder's answer", errOut, out)
		}
	})
}
