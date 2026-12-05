package volume

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"testing"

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
