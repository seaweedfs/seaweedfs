package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestSnapshotProxyUnlistedHTTPStatusIsUnknown(t *testing.T) {
	for _, code := range []int{408, 421, 423, 431, 499, 505, 520, 524} {
		t.Run(fmt.Sprint(code), func(t *testing.T) {
			received := make(chan string, 1)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				var body struct {
					RequestID string `json:"requestID"`
				}
				if r.Method != http.MethodPost || r.URL.Path != "/chunk/snapshot" {
					t.Errorf("unexpected request %s %s", r.Method, r.URL.Path)
				}
				if err := json.NewDecoder(r.Body).Decode(&body); err != nil {
					t.Error(err)
				}
				received <- body.RequestID
				w.WriteHeader(code)
				fmt.Fprint(w, "<html>proxy could not observe the origin outcome</html>")
			}))
			defer srv.Close()
			var out, diag bytes.Buffer
			var admission snapshotCLIAdmission
			exit := chunkPost("snapshot", srv.URL, "/chunk/snapshot", 3*time.Second, map[string]any{"requestID": "same-original-snapshot"}, &out, &diag, &admission)
			got := chunkErrorOut(t, out.String())
			if exit != 3 || got.Code != "outcome_unknown" || !got.Retryable || admission.Accepted || !strings.Contains(got.Message, "replay key") {
				t.Fatalf("exit=%d answer=%+v accepted=%v stderr=%s", exit, got, admission.Accepted, &diag)
			}
			select {
			case id := <-received:
				if id != "same-original-snapshot" {
					t.Fatalf("wire ID=%q", id)
				}
			default:
				t.Fatal("POST never reached proxy")
			}
		})
	}
}

func TestOperatorUnlistedHTTPStatusIsUnknown(t *testing.T) {
	p, err := operatorAnswer(answer.HTTPStatusFailure(418, fmt.Errorf("proxy lost origin answer")), answer.Failover)
	if p.Code != "outcome_unknown" || !p.Retryable || p.Retry != answer.Recover || p.Exit != 3 || !strings.Contains(err.Error(), "current authority line") {
		t.Fatalf("policy=%+v err=%v", p, err)
	}
}
