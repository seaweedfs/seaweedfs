package shell

import (
	"context"
	"io"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

type bucketQuotaTestFiler struct {
	*fsDuTestFilerServer
	updates []*filer_pb.Entry
}

func (s *bucketQuotaTestFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/buckets"}, nil
}

func (s *bucketQuotaTestFiler) UpdateEntry(_ context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	s.updates = append(s.updates, req.Entry)
	return &filer_pb.UpdateEntryResponse{}, nil
}

func TestS3BucketQuotaRefusesAnUnknownOp(t *testing.T) {
	for _, tt := range []struct {
		op      string
		wantErr bool
		updates int
	}{
		{op: "set", updates: 1},
		{op: "delete", wantErr: true},
		{op: "Set", wantErr: true},
	} {
		t.Run(tt.op, func(t *testing.T) {
			filer := &bucketQuotaTestFiler{fsDuTestFilerServer: newFsDuTestFilerServer()}
			filer.addDir("/buckets/b")

			err := (&commandS3BucketQuota{}).Do([]string{"-name=b", "-op=" + tt.op, "-sizeMB=1"}, newFsDuTestCommandEnv(t, filer), io.Discard)
			if (err != nil) != tt.wantErr {
				t.Errorf("error %v, want one: %v", err, tt.wantErr)
			}
			if len(filer.updates) != tt.updates {
				t.Errorf("%d updates, want %d", len(filer.updates), tt.updates)
			}
		})
	}
}
