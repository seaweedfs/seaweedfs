package s3api

import (
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
)

// refuseForMemoryPressure answers 503 SlowDown with Retry-After while the
// gateway's container is near its memory limit (-memoryRefusePercent), and
// reports whether it did.
//
// Only requests that move object data are refused: a PUT under a write action
// (PutObject, UploadPart, CopyObject, UploadPartCopy) and a GET under a read
// action (GetObject). Deletes, listings, HEAD, and the POSTs that start,
// complete or abort a multipart upload go on, so a client can still finish or
// clean up what it began.
func refuseForMemoryPressure(w http.ResponseWriter, r *http.Request, action string) bool {
	var kind string
	switch {
	case action == s3_constants.ACTION_WRITE && r.Method == http.MethodPut:
		kind = "write"
	case action == s3_constants.ACTION_READ && r.Method == http.MethodGet:
		kind = "read"
	default:
		return false
	}
	if !mempressure.Refusing() {
		return false
	}
	mempressure.Refused("s3", kind)
	// WriteErrorResponse adds Retry-After to a SlowDown answer.
	if kind == "write" && r.ProtoMajor == 1 {
		// As for a refused upload slot: do not drain the body.
		w.Header().Set("Connection", "close")
		r = r.WithContext(r.Context())
		r.Body = http.NoBody
	}
	s3err.WriteErrorResponse(w, r, s3err.ErrTooManyRequest)
	return true
}
