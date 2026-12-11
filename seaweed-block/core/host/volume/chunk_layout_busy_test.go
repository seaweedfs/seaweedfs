package volume

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestSnapshotDeleteLayoutBusyIsTypedRetryable(t *testing.T) {
	for _, tc := range []struct {
		name   string
		err    error
		code   string
		status int
	}{
		{"open clean transaction", fmt.Errorf("delete: %w", layout.ErrBusy), "layout_busy", http.StatusConflict},
		{"queue full remains specific", layout.ErrQueueFull, "queue_full", http.StatusConflict},
		{"unknown publication wins", errors.Join(storage.ErrChunkCASOutcomeUnknown, layout.ErrBusy), "outcome_unknown", http.StatusServiceUnavailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s := chunkServer(t, &fakeChunkControl{err: tc.err}, true)
			w := serve(t, s, http.MethodPost, "/chunk/snapshot/delete", `{"volumeID":"v1","name":"s11"}`, "")
			var answer chunkErrorBody
			if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
				t.Fatal(err)
			}
			if w.Code != tc.status || answer.Code != tc.code || !answer.Retryable {
				t.Fatalf("delete answer: HTTP %d %+v; want HTTP %d %s retryable", w.Code, answer, tc.status, tc.code)
			}
		})
	}
}

// OBS T7: the holder answers a delete behind an intent that lost its page
// with that typed refusal (409, not retryable), not layout_busy.
func TestSnapshotDeleteStuckIntentIsTypedNotRetryable(t *testing.T) {
	stuck := &chunkstore.CatalogError{Code: chunkstore.CodeDeleteIntentStuck, Message: "intent s@5", Err: layout.ErrIntentPageGone}
	s := chunkServer(t, &fakeChunkControl{err: stuck}, true)
	w := serve(t, s, http.MethodPost, "/chunk/snapshot/delete", `{"volumeID":"v1","name":"t"}`, "")
	var answer chunkErrorBody
	if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil {
		t.Fatal(err)
	}
	if w.Code != http.StatusConflict || answer.Code != chunkstore.CodeDeleteIntentStuck || answer.Retryable {
		t.Fatalf("delete answer: HTTP %d %+v; want HTTP 409 %s not retryable", w.Code, answer, chunkstore.CodeDeleteIntentStuck)
	}
}
