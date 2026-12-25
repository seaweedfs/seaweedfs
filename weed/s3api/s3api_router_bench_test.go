package s3api

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gorilla/mux"
)

func BenchmarkRouteObject(b *testing.B) {
	router := mux.NewRouter().SkipClean(true)
	setupRoutingTestServer(b).registerRouter(router)
	const object = "/bucket/2026/12/25/part-00000-6c0f5d1e-8a43-4a4e-9d5a-1d7b0d2f3c11.parquet"
	for _, bc := range []struct{ name, method, target string }{
		{"GET", http.MethodGet, object},
		{"GET with x-id", http.MethodGet, object + "?x-id=GetObject"},
		{"HEAD", http.MethodHead, object},
		{"PUT", http.MethodPut, object},
		{"UploadPart", http.MethodPut, object + "?partNumber=7&uploadId=6c0f5d1e8a434a4e9d5a1d7b0d2f3c11"},
		{"DELETE", http.MethodDelete, object},
		{"ListObjectsV2", http.MethodGet, "/bucket?list-type=2&prefix=2026%2F12%2F25%2F"},
	} {
		b.Run(bc.name, func(b *testing.B) {
			r := httptest.NewRequest(bc.method, bc.target, nil)
			b.ReportAllocs()
			for b.Loop() {
				var match mux.RouteMatch
				if !router.Match(r, &match) || match.MatchErr != nil {
					b.Fatal("no match")
				}
			}
		})
	}
}
