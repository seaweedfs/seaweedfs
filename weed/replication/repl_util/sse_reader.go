package repl_util

import (
	"io"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// MaybeDecryptReader wraps reader with SSE decryption if the entry has encrypted chunks.
// Returns the original reader unchanged if no SSE encryption is detected.
// lookupFileId resolves chunk manifests; it may be nil for inline content.
func MaybeDecryptReader(reader io.Reader, entry *filer_pb.Entry, lookupFileId wdclient.LookupFileIdFunctionType) (io.Reader, error) {
	return s3_sse.MaybeDecryptReader(reader, entry, lookupFileId)
}

// MaybeDecryptContent decrypts inline entry content if SSE-encrypted.
// Returns the original content unchanged if no SSE encryption is detected.
func MaybeDecryptContent(content []byte, entry *filer_pb.Entry) ([]byte, error) {
	return s3_sse.MaybeDecryptContent(content, entry)
}
