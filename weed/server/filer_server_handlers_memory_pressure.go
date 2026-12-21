package weed_server

import (
	"net/http"

	"github.com/seaweedfs/seaweedfs/weed/util/mempressure"
)

// refuseUploadForMemoryPressure answers 503 with Retry-After to an upload
// while the filer's container is near its memory limit (-memoryRefusePercent),
// and reports whether it did. Only a POST or PUT that carries a body is an
// upload: a rename (?mv.from), a tagging change or a directory creation has
// none and goes on, as do reads, deletes and every gRPC call.
func (fs *FilerServer) refuseUploadForMemoryPressure(w http.ResponseWriter, r *http.Request) bool {
	if r.ContentLength == 0 || !mempressure.Refusing() {
		return false
	}
	mempressure.Refused("filer", "write")
	w.Header().Set("Retry-After", mempressure.RetryAfterSeconds)
	if r.ProtoMajor == 1 {
		w.Header().Set("Connection", "close")
	}
	writeJsonError(w, r, http.StatusServiceUnavailable, errMemoryPressure)
	return true
}
