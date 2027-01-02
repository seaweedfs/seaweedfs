package s3api

import (
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
)

// The operations refused while the gateway's container is near its memory
// limit, by what they move: object data written into the gateway, or read out
// of it. Each route that moves object data names one when it is registered
// (LimitObjectData), or in PostPolicyBucketHandler; every other route is never refused for memory pressure.
const (
	memoryPressureWrite = "write"
	memoryPressureRead  = "read"
)

// refuseForMemoryPressure answers 503 SlowDown with Retry-After while the
// gateway's container is near its memory limit (-memoryRefusePercent), and
// reports whether it did. kind is memoryPressureWrite or memoryPressureRead
// for an operation that moves object data, and empty for any other.
//
// Only operations that move object data are refused: PutObject, UploadPart,
// CopyObject, UploadPartCopy and POST-policy uploads write it, GetObject and
// GetPart read it. Deletes, listings (multipart uploads and parts included),
// HEAD, tagging, attributes, bucket configuration, renames, and the POSTs
// that start, complete or abort a multipart upload go on, so a client can
// still finish or clean up what it began. A mount's SSE-S3 publication goes on
// as well: the mount sends it once and never replays it, so a refusal would
// fail the application's flush instead of costing a retry. Only the upload
// limits bound it, and only when they are set.
func refuseForMemoryPressure(w http.ResponseWriter, r *http.Request, kind string) bool {
	if kind == "" || mempressure.Admit() {
		return false
	}
	mempressure.Refused("s3", kind)
	// As for a refused upload slot: the body is not read, over any protocol,
	// and an HTTP/1 connection that carries one is closed rather than drained.
	if r.ProtoMajor == 1 && r.ContentLength != 0 {
		w.Header().Set("Connection", "close")
	}
	refused := r.WithContext(r.Context())
	refused.Body = http.NoBody
	// WriteErrorResponse adds Retry-After to a SlowDown answer.
	s3err.WriteErrorResponse(w, refused, s3err.ErrTooManyRequest)
	return true
}
