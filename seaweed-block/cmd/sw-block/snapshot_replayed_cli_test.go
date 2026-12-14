package main

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestSnapshotCLIUsesReplayedAdmissionAnswer(t *testing.T) {
	polls := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		if r.Method == http.MethodPost && r.URL.Path == "/chunk/snapshot" {
			w.Header().Set("Location", "/operations/replay")
			w.WriteHeader(http.StatusAccepted)
			fmt.Fprint(w, `{"operation_id":"same-id","state":"succeeded","result":{"name":"daily","replayed":true}}`)
			return
		}
		if r.URL.Path == "/operations/replay" {
			polls++
			fmt.Fprint(w, `{"operation_id":"same-id","state":"succeeded","result":{"name":"daily","replayed":false}}`)
			return
		}
		http.NotFound(w, r)
	}))
	defer server.Close()
	exit, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", server.URL, "--name", "daily", "--request-id", "same-id")
	if exit != 0 || !strings.Contains(out, `"replayed":true`) || polls != 0 {
		t.Fatalf("exit=%d out=%s stderr=%s polls=%d", exit, out, diag, polls)
	}
}
