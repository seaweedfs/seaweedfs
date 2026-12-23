package shell

import (
	"context"
	"io"
	"strings"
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
		bucket  string
		wantErr string
		quota   int64
	}{
		{op: "set", bucket: "b", quota: 1024 * 1024},
		{op: "delete", bucket: "b", wantErr: `unknown -op "delete"`},
		{op: "Set", bucket: "b", wantErr: `unknown -op "Set"`},
		{op: "delete", bucket: "missing", wantErr: `unknown -op "delete"`},
	} {
		t.Run(tt.op+"/"+tt.bucket, func(t *testing.T) {
			filer := &bucketQuotaTestFiler{fsDuTestFilerServer: newFsDuTestFilerServer()}
			filer.addDir("/buckets/b")

			err := (&commandS3BucketQuota{}).Do([]string{"-name=" + tt.bucket, "-op=" + tt.op, "-sizeMB=1"}, newFsDuTestCommandEnv(t, filer), io.Discard)
			if tt.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tt.wantErr) {
					t.Fatalf("error %v, want %q", err, tt.wantErr)
				}
				if len(filer.updates) != 0 {
					t.Fatalf("%d updates, want none", len(filer.updates))
				}
				return
			}
			if err != nil {
				t.Fatalf("error %v", err)
			}
			if len(filer.updates) != 1 || filer.updates[0].Quota != tt.quota {
				t.Fatalf("updates %v, want one with quota %d", filer.updates, tt.quota)
			}
		})
	}
}
