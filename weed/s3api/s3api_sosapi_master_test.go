package s3api

import (
	"context"
	"testing"
)

// TestGetCapacityInfoAsksTheLeaderAfterTheMastersMoved: the bucket usage in a
// SOSAPI capacity answer comes from the leader too, even when it is a master
// the S3 server was not started with.
func TestGetCapacityInfoAsksTheLeaderAfterTheMastersMoved(t *testing.T) {
	s3a := newS3ApiServerAfterTheMastersMoved(t)

	_, _, used, err := s3a.getCapacityInfo(context.Background(), "bucket")
	if err != nil {
		t.Fatalf("get capacity info: %v", err)
	}
	if used != 300 {
		t.Errorf("used %d, want the 300 bytes the leader reports", used)
	}
}
