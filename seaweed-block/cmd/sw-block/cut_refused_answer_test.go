package main

import (
	"net/http"
	"strings"
	"testing"
	"testing/synctest"
	"time"
)

// A holder's retryable refusal ends the command at once with its cause and the
// cut's id, whether it answers the start itself or a later poll. A refusal
// made before anything was copied is a failure; an answer that does not prove
// what the cut did stays unknown.
func TestCutCLIARefusedCutNamesItsCause(t *testing.T) {
	const noSpace = `storage: chunk capture refused: budget admission: hostlimit: no background slot\nwrite /srv/limit/.configuration-1: no space left on device`
	for _, c := range []struct {
		name, code, message, want string
		exit                      int
		inStart                   bool
	}{
		{"full limit directory, answered to the start", "capture_refused", noSpace, "capture_refused", chunkExitFailed, true},
		{"full limit directory, answered to a poll", "capture_refused", noSpace, "capture_refused", chunkExitFailed, false},
		{"every host slot held", "host_slot_busy", "hostlimit: no background slot: every slot is held", "host_slot_busy", chunkExitFailed, false},
		{"the store failed, answered to the start", "remote_unavailable", "upload of chunk 7: connection refused", "outcome_unknown", chunkExitUnknown, true},
		{"the store failed, answered to a poll", "remote_unavailable", "upload of chunk 7: connection refused", "outcome_unknown", chunkExitUnknown, false},
		{"an unsettled commit", "outcome_unknown", "earlier CAS outcome still unresolved: look up head: deadline", "outcome_unknown", chunkExitUnknown, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				start, posts := time.Now(), 0
				installCutPollTransport(t, func(r *http.Request) (*http.Response, error) {
					if r.Method == http.MethodPost {
						posts++
						if !c.inStart {
							return cutPollReply(202, `{"apiVersion":1,"code":"in_progress","cutID":"cut-9","sequence":1}`), nil
						}
					}
					return cutPollReply(503, `{"apiVersion":1,"code":"`+c.code+`","cutID":"cut-9","message":"`+c.message+`","retryable":true}`), nil
				})
				exit, out, diag := runChunk("cut", "--volume", "v1", "--status-addr", "http://cut")
				if took := time.Since(start); exit != c.exit || posts != 1 || took >= time.Second {
					t.Fatalf("exit %d after %s and %d starts; want exit %d at once after one", exit, took, posts, c.exit)
				}
				cause, _, _ := strings.Cut(c.message, `\n`)
				for where, text := range map[string]string{"stdout": out, "stderr": diag} {
					if !strings.Contains(text, c.want) || !strings.Contains(text, cause) || !strings.Contains(text, "cut-9") {
						t.Errorf("%s does not give %s, the cause and the cut's id:\n%s", where, c.want, text)
					}
				}
			})
		})
	}
}
