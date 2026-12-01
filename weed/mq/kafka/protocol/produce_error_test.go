package protocol

import (
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/mq/kafka/integration"
)

func TestProduceErrorCodeAsksClientToRetryOnLostLeader(t *testing.T) {
	lostLeader := fmt.Errorf("failed to publish to SeaweedMQ: %w",
		fmt.Errorf("%w: failed to receive ack: connection reset", integration.ErrNotLeaderOrFollower))
	if got := produceErrorCode(lostLeader); got != uint16(ErrorCodeNotLeaderOrFollower) {
		t.Fatalf("lost leader mapped to %d, want NOT_LEADER_OR_FOLLOWER", got)
	}
	if got := produceErrorCode(errors.New("failed to marshal record")); got != 0xFFFF {
		t.Fatalf("other errors mapped to %d, want UNKNOWN_SERVER_ERROR", got)
	}
}
