package s3vectors

import (
	"context"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// The vector policy is written next to the settings that the bucket has by then.
func TestVectorPolicyKeepsTheSettingsMadeMeanwhile(t *testing.T) {
	fs, s, dir, name := startReadBucket(t)
	fs.BeforeUpdate = func() {
		bucket := proto.Clone(fs.Get(dir, name)).(*filer_pb.Entry)
		bucket.Extended["s3-bucket-policy"] = []byte("{}")
		bucket.Quota = 7
		if _, err := fs.Client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: dir, Entry: bucket}); err != nil {
			t.Error(err)
		}
	}
	err := s.mutateVectorPolicy(context.Background(), name, func(ext map[string][]byte) error {
		ext[vectorPolicyKey] = []byte("policy")
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	bucket := fs.Get(dir, name)
	if string(bucket.Extended[vectorPolicyKey]) != "policy" || string(bucket.Extended["s3-bucket-policy"]) != "{}" || bucket.Quota != 7 {
		t.Errorf("bucket is %v, want both policies and quota 7", bucket)
	}
}
