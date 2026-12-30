package command

import (
	"errors"
	"fmt"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink/filersink"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestSyncMovesPastOnlyWhatTheSinkGaveUpOn(t *testing.T) {
	const start, failed, last = int64(10), int64(20), int64(30)
	for _, tc := range []struct {
		name  string
		err   error
		moves bool
	}{
		{"gave up", fmt.Errorf("create entry1 : %w", fmt.Errorf("%w: file over the limited 1048576 bytes", filersink.ErrGaveUp)), true},
		{"name refused", fmt.Errorf("create entry1 : %w", filer_pb.ErrEntryNameTooLong), true},
		{"rename refused", fmt.Errorf("move /t/f => /t/g: %w", status.Errorf(codes.InvalidArgument, "/t/g: %v", filer_pb.ErrEntryNameTooLong)), true},
		{"rename failed", fmt.Errorf("move /t/f => /t/g: %w", status.Error(codes.InvalidArgument, "bad path")), false},
		{"target is down", errors.New("create entry1 : the filer does not answer"), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			processor := NewMetadataProcessor(skipGivenUp(func(resp *filer_pb.SubscribeMetadataResponse) error {
				if resp.TsNs == failed {
					return tc.err
				}
				return nil
			}), 1, start)
			processor.AddSyncJob(createFileEvent("/t", "f", failed))
			processor.Drain()
			processor.AddSyncJob(createFileEvent("/t", "g", last))
			processor.Drain()

			if moves := processor.processedTsWatermark.Load() == last; moves != tc.moves {
				t.Errorf("watermark %d, want it to move past the failed event: %v", processor.processedTsWatermark.Load(), tc.moves)
			}
			if pinned := processor.OldestFailedTsNs() == failed; pinned == tc.moves {
				t.Errorf("oldest failure %d, want the event to be replayed: %v", processor.OldestFailedTsNs(), !tc.moves)
			}
		})
	}
}
