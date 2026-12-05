package volume

import (
	"errors"
	"fmt"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

func TestChunkFormatRefusalIsTypedWithoutHidingAnEarlierUnknownWrite(t *testing.T) {
	refusal := fmt.Errorf("cut commit: %w", layout.ErrFormatLevelBelowHeadVersion)
	for _, tc := range []struct {
		name   string
		err    error
		status int
		code   string
		retry  bool
	}{
		{"answered refusal", refusal, http.StatusConflict, "format_level_below_head_version", false},
		{"earlier write still unknown", errors.Join(storage.ErrChunkCASOutcomeUnknown, refusal), http.StatusServiceUnavailable, "outcome_unknown", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			status, code, retry := chunkErrorCode(tc.err)
			if status != tc.status || code != tc.code || retry != tc.retry {
				t.Fatalf("got %d/%s/retry=%t; want %d/%s/retry=%t", status, code, retry, tc.status, tc.code, tc.retry)
			}
		})
	}
}
