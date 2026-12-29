package operation

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
)

func TestDeleteAbandonedChunksEndsWithItsContext(t *testing.T) {
	var asked atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked.Add(1)
		<-r.Context().Done()
	}))
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	began := time.Now()
	chunkUrls := make([]string, 3*abandonedChunkDeleteConcurrency)
	for i := range chunkUrls {
		chunkUrls[i] = server.URL + "/3,01637037d6"
	}
	NewUploaderWithHttpClient(server.Client()).DeleteAbandonedChunks(ctx, chunkUrls, func() security.EncodedJwt { return "" })
	if took := time.Since(began); took > cleanupDeleteTimeout/2 {
		t.Errorf("took %v, although its context ended after 300ms", took)
	}
	if n := asked.Load(); n > abandonedChunkDeleteConcurrency {
		t.Errorf("sent %d deletes, want none after the context ended", n)
	}
}
