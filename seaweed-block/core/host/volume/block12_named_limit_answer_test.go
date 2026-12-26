package volume

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
)

// The stated limit "this operation is not made on a named volume"
// (a manual snapshot by request id) is a REFUSAL BY DESIGN: the entry answers
// it as one (409, its own code, not retryable), never as an internal fault.
// Found by the process test's first Linux run, which printed code "internal".
func TestTheNamedVolumeLimitIsAnsweredAsARefusal(t *testing.T) {
	err := fmt.Errorf("%w: a snapshot by request id is not made on a named volume", chunkstore.ErrNamedVolume)
	status, code, retryable := chunkErrorCode(err)
	if status != http.StatusConflict || code != "named_volume_unsupported" || retryable {
		t.Fatalf("the limit answers %d %q retryable=%t; want 409 named_volume_unsupported, not retryable", status, code, retryable)
	}
}
