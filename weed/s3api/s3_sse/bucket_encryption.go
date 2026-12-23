package s3_sse

import (
	"fmt"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/s3_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// BucketDefaultEncryption returns the default encryption of the bucket whose
// directory entry is bucket, or nil if it has none, the way the S3 gateway
// resolves it: the configuration PutBucketEncryption stored in the entry's
// Content (s3_pb.BucketMetadata), or else the encryption a table bucket's
// record declares. Callers check SseAlgorithm.
//
// Content that does not decode is an error rather than "no default
// encryption", so a caller can refuse a write it cannot classify.
func BucketDefaultEncryption(bucket *filer_pb.Entry) (*s3_pb.EncryptionConfiguration, error) {
	if bucket == nil {
		return nil, nil
	}
	if len(bucket.Content) > 0 {
		var metadata s3_pb.BucketMetadata
		if err := proto.Unmarshal(bucket.Content, &metadata); err != nil {
			return nil, fmt.Errorf("bucket %s metadata: %w", bucket.Name, err)
		}
		if metadata.Encryption != nil {
			return metadata.Encryption, nil
		}
	}
	if algorithm := s3tables.DeclaredBucketEncryption(bucket); algorithm != "" {
		return &s3_pb.EncryptionConfiguration{SseAlgorithm: algorithm}, nil
	}
	return nil, nil
}
