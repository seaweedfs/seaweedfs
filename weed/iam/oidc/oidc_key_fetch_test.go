package oidc

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

// While the provider is asked for a key that is not in the cache, tokens whose
// key is there are checked without waiting for its answer.
func TestACachedKeyDoesNotWaitForAKeyFetch(t *testing.T) {
	var fetches atomic.Int32
	asked, answer := make(chan struct{}), make(chan struct{})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if fetches.Add(1) == 2 {
			close(asked)
			<-answer
		}
		w.Write([]byte(`{"keys":[{"kty":"RSA","kid":"k1","n":"AQAB","e":"AQAB"}]}`))
	}))
	defer server.Close()

	p := NewOIDCProvider("test")
	if err := p.Initialize(&OIDCConfig{Issuer: server.URL, ClientID: "test-client", JWKSUri: server.URL}); err != nil {
		t.Fatalf("Initialize: %v", err)
	}
	if _, err := p.getPublicKey(context.Background(), "k1"); err != nil {
		t.Fatalf("first fetch: %v", err)
	}

	unknown := make(chan error, 1)
	go func() {
		_, err := p.getPublicKey(context.Background(), "unknown")
		unknown <- err
	}()
	<-asked

	cached := make(chan error, 1)
	go func() {
		_, err := p.getPublicKey(context.Background(), "k1")
		cached <- err
	}()
	select {
	case err := <-cached:
		if err != nil {
			t.Errorf("cached key: %v", err)
		}
	case <-time.After(3 * time.Second):
		t.Error("a cached key waits until the provider has answered for another one")
	}

	close(answer)
	if err := <-unknown; err == nil {
		t.Error("a key that the provider does not have was found")
	}
}
