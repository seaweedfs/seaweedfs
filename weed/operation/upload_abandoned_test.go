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
	chunkUrls := make([]string, 3*abandonedChunkDeleteConcurrency)
	arrived := make(chan struct{}, len(chunkUrls))
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrived <- struct{}{}
		<-r.Context().Done()
	}))
	defer server.Close()
	for i := range chunkUrls {
		chunkUrls[i] = server.URL + "/3,01637037d6"
	}

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var begun atomic.Int32
	ended := make(chan struct{})
	go func() {
		defer close(ended)
		NewUploaderWithHttpClient(server.Client()).DeleteAbandonedChunks(ctx, chunkUrls, func() security.EncodedJwt {
			begun.Add(1)
			return ""
		})
	}()

	for i := range abandonedChunkDeleteConcurrency {
		select {
		case <-arrived:
		case <-time.After(5 * time.Second):
			t.Fatalf("%d deletes reached the server, want %d", i, abandonedChunkDeleteConcurrency)
		}
	}
	cancel()
	select {
	case <-ended:
	case <-time.After(5 * time.Second):
		t.Fatal("still running 5s after its context ended")
	}
	if n := begun.Load(); n != abandonedChunkDeleteConcurrency {
		t.Errorf("began %d deletes, want none after the first %d", n, abandonedChunkDeleteConcurrency)
	}
	if n := len(arrived); n != 0 {
		t.Errorf("%d more deletes reached the server after the context ended", n)
	}
}
