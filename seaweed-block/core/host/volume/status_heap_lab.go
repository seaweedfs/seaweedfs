//go:build swblock_lab_bigvol

package volume

import (
	"net/http"
	"net/http/pprof"
)

// registerLabHeapProfile uses the existing listener, but never exposes heap
// contents to a non-loopback client, even when status has an external bind.
func registerLabHeapProfile(mux *http.ServeMux) {
	handler := pprof.Handler("heap")
	mux.HandleFunc("GET /debug/pprof/heap", func(w http.ResponseWriter, r *http.Request) {
		if !isLoopbackRemote(r.RemoteAddr) {
			http.Error(w, "heap profile restricted to loopback", http.StatusForbidden)
			return
		}
		handler.ServeHTTP(w, r)
	})
}
