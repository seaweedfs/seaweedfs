package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// A 409 can follow admission. Without its typed body, keep the original
// operation unknown and preserve its request identity for recovery.
func TestChunkUnusableConflictAnswerIsUnknown(t *testing.T) {
	for _, mode := range []string{"truncated", "malformed"} {
		t.Run(mode, func(t *testing.T) {
			receivedIDs := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var request struct {
					ID string `json:"requestID"`
				}
				if err := json.NewDecoder(r.Body).Decode(&request); err != nil {
					t.Error(err)
					return
				}
				receivedIDs <- request.ID
				if mode == "truncated" {
					w.Header().Set("Content-Length", "1000")
				}
				w.WriteHeader(http.StatusConflict)
				fmt.Fprint(w, `{`)
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			var admission snapshotCLIAdmission
			exit := chunkPost("snapshot", srv.URL, "/chunk/snapshot", time.Second, map[string]any{"volumeID": "v1", "name": "s1", "requestID": "original"}, &out, &diag, &admission)
			got := chunkErrorOut(t, out.String())
			var receivedID string
			select {
			case receivedID = <-receivedIDs:
			default:
				t.Fatal("server did not receive the request")
			}
			if exit != 3 || got.Code != "outcome_unknown" || !got.Retryable || admission.Accepted || receivedID != "original" || !strings.Contains(got.Message, "original") || !strings.Contains(got.Message, "recover") || strings.Contains(got.Message, "nothing applied") {
				t.Fatalf("exit=%d answer=%+v accepted=%v stderr=%s", exit, got, admission.Accepted, &diag)
			}
		})
	}
}

func TestChunkConflictLoopKeepsOriginalRequest(t *testing.T) {
	for _, row := range []struct {
		name, body  string
		truncated   bool
		posts, exit int
	}{
		{"unreadable", `{`, true, 2, 0},
		{"malformed", `{`, false, 2, 0},
		{"typed-retryable", `{"code":"head_conflict","retryable":true,"message":"HEAD changed"}`, false, 2, 0},
		{"typed-terminal", `{"code":"snapshot_limit","retryable":false,"message":"limit reached"}`, false, 1, 1},
	} {
		t.Run(row.name, func(t *testing.T) {
			shortLoop(t, 200*time.Millisecond, time.Millisecond, 2*time.Millisecond)
			var mu sync.Mutex
			var received []map[string]any
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost {
					fmt.Fprint(w, `{}`)
					return
				}
				var body map[string]any
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				received = append(received, body)
				n := len(received)
				mu.Unlock()
				if n == 1 {
					if row.truncated {
						w.Header().Set("Content-Length", "1000")
					}
					w.WriteHeader(http.StatusConflict)
					fmt.Fprint(w, row.body)
					return
				}
				fmt.Fprint(w, `{"volumeID":"v1","name":"s1","headGen":7}`)
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			exit := chunkPostLoop("snapshot", srv.URL, "/chunk/snapshot", time.Second, map[string]any{"volumeID": "v1", "name": "s1", "requestID": "original"}, &out, &diag)
			mu.Lock()
			defer mu.Unlock()
			if exit != row.exit || len(received) != row.posts {
				t.Fatalf("exit=%d posts=%d wantExit=%d wantPosts=%d out=%s stderr=%s", exit, len(received), row.exit, row.posts, &out, &diag)
			}
			for _, q := range received {
				if q["volumeID"] != "v1" || q["name"] != "s1" || q["requestID"] != "original" {
					t.Fatalf("recovery changed request: %+v", q)
				}
			}
			if row.name == "typed-terminal" {
				got := chunkErrorOut(t, out.String())
				if got.Code != "snapshot_limit" || got.Retryable {
					t.Fatalf("terminal answer changed: %+v", got)
				}
			} else if row.name != "typed-retryable" && !strings.Contains(diag.String(), "request 1 ended: outcome_unknown") {
				t.Fatalf("lost conflict must remain unknown: %s", &diag)
			}
		})
	}
}
