package repl_util

import (
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
)

// InitializeSSEForReplication sets up SSE-S3 and SSE-KMS decryption so that
// replication sinks can transparently decrypt encrypted objects.
// SSE-S3 takes its KEK the way the S3 gateway does: s3.sse.kek or
// s3.sse.key, else the KEK stored on the filer.
// SSE-KMS is initialized from Viper config (security.toml [kms] section or
// WEED_KMS_* environment variables).
// SSE-C cannot be decrypted (customer key not available) and will error at
// decryption time.
//
// Safe to call multiple times; only the first successful initialization takes
// effect. Failed attempts do not prevent future retries.
func InitializeSSEForReplication(filerSource filer_pb.FilerClient) error {
	_, err := s3_sse.Initialize(s3_sse.InitOptions{
		FilerClient:   filerSource,
		AllowFilerKEK: true,
		LoadKMS:       true,
	})
	return err
}
