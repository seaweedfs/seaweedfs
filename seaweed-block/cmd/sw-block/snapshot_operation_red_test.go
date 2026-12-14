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

// The server is an HTTP boundary fixture only. It does not execute snapshot
// transitions or remember an original snapshot on behalf of the product.
func TestSnapshotOperationCLIUsesPrintedIDForAsyncObservation(t *testing.T) {
	shortLoop(t, 200*time.Millisecond, 10*time.Millisecond, 10*time.Millisecond)
	for _, noWait := range []bool{false, true} {
		t.Run(fmt.Sprintf("no_wait=%v", noWait), func(t *testing.T) {
			var mu sync.Mutex
			var ids []string
			var polls int
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				mu.Lock()
				defer mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				switch {
				case r.Method == http.MethodPost && r.URL.Path == "/chunk/snapshot":
					var body struct {
						RequestID string `json:"requestID"`
					}
					if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
						t.Error(err)
						w.WriteHeader(400)
						return
					}
					ids = append(ids, body.RequestID)
					if len(ids) == 1 {
						// Lose the answer after the boundary has read the entire
						// request. The retry must retain the printed identity.
						conn, _, err := w.(http.Hijacker).Hijack()
						if err != nil {
							t.Error(err)
							return
						}
						_ = conn.Close()
						return
					}
					// An operation handle is a URI; the CLI follows the returned Location,
					// rather than manufacturing an endpoint or submitting another create.
					w.Header().Set("Location", "/operations/"+body.RequestID)
					w.Header().Set("Retry-After", "0")
					w.WriteHeader(http.StatusAccepted)
					_ = json.NewEncoder(w).Encode(map[string]any{"operation_id": body.RequestID, "state": "running"})
				case r.Method == http.MethodGet && strings.HasPrefix(r.URL.Path, "/operations/"):
					polls++
					id := strings.TrimPrefix(r.URL.Path, "/operations/")
					if len(ids) != 2 || id != ids[0] || ids[1] != ids[0] {
						t.Errorf("poll identity %q, admitted IDs %v", id, ids)
					}
					_ = json.NewEncoder(w).Encode(map[string]any{"operation_id": id, "state": "succeeded", "result": json.RawMessage(published)})
				case r.Method == http.MethodGet && r.URL.Path == "/status/durable":
					http.NotFound(w, r)
				default:
					t.Errorf("unexpected observation %s %s", r.Method, r.URL.String())
					http.NotFound(w, r)
				}
			}))
			defer srv.Close()
			args := []string{"snapshot", "--volume", "v1", "--status-addr", srv.URL, "--name", "s1", "--timeout", "2s"}
			if noWait {
				args = append(args, "--no-wait")
			}
			code, out, errs := runChunkWithin(t, 4*time.Second, args...)
			mu.Lock()
			defer mu.Unlock()
			printed := regexp.MustCompile(`request id ([0-9a-f]{32}) `).FindAllStringSubmatch(errs, -1)
			if code != 0 || len(printed) != 1 || len(ids) != 2 || ids[0] != printed[0][1] || ids[1] != ids[0] {
				t.Fatalf("one printed/admitted ID required: exit=%d IDs=%v printed=%v stdout=%q stderr=%q", code, ids, printed, out, errs)
			}
			if noWait {
				var handle struct {
					ID    string `json:"operation_id"`
					State string `json:"state"`
				}
				if err := json.Unmarshal([]byte(out), &handle); err != nil || handle.ID != ids[0] || handle.State != "running" || polls != 0 {
					t.Fatalf("no-wait must return the same handle without polling: handle=%+v polls=%d err=%v stdout=%q", handle, polls, err, out)
				}
			} else {
				// Accepting a 202 answer as completed is not observation of success.
				if polls != 1 || !strings.Contains(out, `"headGen":4`) {
					t.Fatalf("default must poll the same operation through success: IDs=%v polls=%d stdout=%q", ids, polls, out)
				}
			}
		})
	}
}
