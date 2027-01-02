package shell

import (
	"context"
	"io"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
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

// Without a quota, enforcing them leaves the bucket as it is, so nothing else would unlock it.
func TestS3BucketQuotaOfZeroUnlocksTheBucket(t *testing.T) {
	for args, quota := range map[string]int64{"-op=set -sizeMB=0": 0, "-op=remove": 0, "-op=set -sizeMB=1": 1024 * 1024} {
		t.Run(args, func(t *testing.T) {
			fake := &bucketQuotaTestFiler{fsDuTestFilerServer: newFsDuTestFilerServer()}
			fake.addDir("/buckets")
			fake.addEntry("/buckets", &filer_pb.Entry{Name: "b", IsDirectory: true, Attributes: &filer_pb.FuseAttributes{}, Quota: 2 * 1024 * 1024})
			fake.addDir(filer.DirectoryEtcSeaweedFS)
			fake.addEntry(filer.DirectoryEtcSeaweedFS, &filer_pb.Entry{Name: filer.FilerConfName, Attributes: &filer_pb.FuseAttributes{},
				Content: []byte(`{"locations": [{"locationPrefix": "/buckets/b/", "readOnly": true}]}`)})

			var out strings.Builder
			if err := (&commandS3BucketQuota{}).Do(append([]string{"-name=b"}, strings.Fields(args)...), newFsDuTestCommandEnv(t, fake), &out); err != nil {
				t.Fatal(err)
			}
			if len(fake.updates) == 0 || fake.updates[0].Name != "b" || fake.updates[0].Quota != quota {
				t.Fatalf("updates %v, want the bucket with quota %d first", fake.updates, quota)
			}
			confs := fake.updates[1:]
			if quota > 0 {
				if len(confs) != 0 {
					t.Errorf("updates %v, want filer.conf left alone", confs)
				}
				return
			}
			if len(confs) != 1 || confs[0].Name != filer.FilerConfName {
				t.Fatalf("updates %v, want one of filer.conf", confs)
			}
			fc := filer.NewFilerConf()
			if err := fc.LoadFromBytes(confs[0].Content); err != nil {
				t.Fatal(err)
			}
			if fc.MatchStorageRule("/buckets/b/").ReadOnly {
				t.Error("the bucket is still read-only")
			}
			if !strings.Contains(out.String(), "cleared read-only for bucket b") {
				t.Errorf("output %q does not say that the bucket is writable again", out.String())
			}
		})
	}
}
