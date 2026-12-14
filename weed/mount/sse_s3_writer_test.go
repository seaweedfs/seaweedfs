package mount

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	awshttp "github.com/aws/aws-sdk-go-v2/aws/transport/http"
)

func TestSSES3PutFile(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	t.Setenv("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
	for _, old := range []string{"", `"old"`} {
		calls := 0
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls++
			body, err := io.ReadAll(r.Body)
			if err != nil || string(body) != "fixture" || r.Method != "PUT" || r.URL.Path != "/bucket/alice/file" ||
				r.Header.Get("X-Amz-Server-Side-Encryption") != "AES256" || !strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
				t.Errorf("invalid signed PUT %s %s, body %q, read error %v", r.Method, r.URL.Path, body, err)
			}
			if r.Header.Get("If-Match") != old || ((r.Header.Get("If-None-Match") == "*") != (old == "")) {
				t.Error("lost conditional publication")
			}
			w.Header().Set("ETag", `"new"`)
			w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
		}))
		reader := gatewayReader(t, "/buckets/bucket", server.URL)
		reader.cfg.HTTPClient = server.Client()
		root := "/buckets/bucket/alice"
		for _, invalid := range []string{root, root + "/../bob/file", root + "2/file", root + `/report\final`} {
			if _, err := reader.putMountFile(context.Background(), root, invalid, old, "", 0, bytes.NewReader(nil), 0, nil); err == nil {
				t.Errorf("accepted %q outside mount", invalid)
			}
		}
		for _, invalid := range []string{"*", `W/"value"`, `"old","other"`} {
			if _, err := reader.putMountFile(context.Background(), root, root+"/file", invalid, "", 0, bytes.NewReader(nil), 0, nil); err == nil {
				t.Errorf("accepted invalid replacement condition %q", invalid)
			}
		}
		etag, err := reader.putMountFile(context.Background(), root, root+"/file", old, "", 0, strings.NewReader("fixture"), 7, nil)
		server.Close()
		if err != nil || etag != `"new"` || calls != 1 {
			t.Fatalf("PUT returned %q, %v; received %d requests", etag, err, calls)
		}
	}
}

func TestSSES3MountPrefix(t *testing.T) {
	ctx := context.Background()
	for _, invalid := range []string{"/buckets", "/buckets/b", "/outside/items", "buckets/a", "/buckets/a/../b", "/buckets/a//user"} {
		if _, err := NewSSES3ReaderForMount(ctx, "/buckets", invalid, "https://gateway.test"); err == nil {
			t.Errorf("accepted mount path %q", invalid)
		}
	}
	for _, endpoint := range []string{"", "http://gateway.test", "https://", "https://user@gateway.test", "https://gateway.test?redirect"} {
		if _, err := NewSSES3ReaderForMount(ctx, "/buckets", "/buckets/b/user", endpoint); err == nil {
			t.Errorf("accepted invalid write gateway %q", endpoint)
		}
	}
	if _, err := NewSSES3ReaderForMount(ctx, "/buckets", "/buckets/b/user\\data", "https://gateway.test"); err == nil {
		t.Fatal("accepted ambiguous writable mount root")
	}
	r, err := NewSSES3ReaderForMount(ctx, "/buckets", "/buckets/b/user", "https://gateway.test")
	if err != nil {
		t.Fatal(err)
	}
	if key, ok := r.objectKey("/buckets/b/user/item"); !ok || key != "user/item" {
		t.Fatalf("object key = %q, %v", key, ok)
	}
	for _, invalid := range []string{"/buckets/b/user2/item", "/buckets/b/user/../other", "/buckets/b/user", `/buckets/b/user/report\final`} {
		if _, ok := r.objectKey(invalid); ok {
			t.Errorf("accepted object key %q", invalid)
		}
	}
}

// The configured gateway remains the only destination for a write body,
// including same-host redirects.
func TestSSES3PutFileRejectsRedirect(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	// A 302 is followed even when the SDK cannot replay the body for 307 or 308.
	for _, status := range []int{http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status)+"-cross-host", func(t *testing.T) {
			var redirected atomic.Int32
			next := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				redirected.Add(1)
				w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
				w.Header().Set("ETag", `"other"`)
			}))
			defer next.Close()
			gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				http.Redirect(w, r, next.URL, status)
			}))
			defer gw.Close()
			reader := gatewayReader(t, "/buckets/bucket", gw.URL)
			reader.cfg.HTTPClient = gw.Client()
			// The SDK stream need not be replayable. Exercise the redirect
			// policy itself with a body net/http can replay on 307 and 308.
			req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, gw.URL, strings.NewReader("fixture"))
			if err != nil {
				t.Fatal(err)
			}
			resp, err := reader.redirectSafeClient().Do(req)
			if resp != nil {
				resp.Body.Close()
			}
			if redirected.Load() != 0 || err == nil && resp.StatusCode != status {
				t.Fatalf("replayed redirect %d: %v", status, err)
			}
			_, err = reader.putMountFile(t.Context(), "/buckets/bucket/alice", "/buckets/bucket/alice/file", "", "", 0, strings.NewReader("fixture"), 7, nil)
			if err == nil || redirected.Load() != 0 {
				t.Fatalf("unexpected redirect: %v, alternate requests=%d", err, redirected.Load())
			}
		})
		t.Run(http.StatusText(status)+"-same-host", func(t *testing.T) {
			var redirected atomic.Int32
			gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/redirected" {
					redirected.Add(1)
					w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
					w.Header().Set("ETag", `"other"`)
					return
				}
				http.Redirect(w, r, "/redirected", status)
			}))
			defer gw.Close()
			reader := gatewayReader(t, "/buckets/bucket", gw.URL)
			reader.cfg.HTTPClient = gw.Client()
			_, err := reader.putMountFile(t.Context(), "/buckets/bucket/alice", "/buckets/bucket/alice/file", "", "", 0, strings.NewReader("fixture"), 7, nil)
			if err == nil || redirected.Load() != 0 {
				t.Fatalf("unexpected same-host redirect: %v, redirected=%d", err, redirected.Load())
			}
		})
	}
}

func TestSSES3PutFileChecksBodyLength(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	var calls atomic.Int32
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || len(body) != 0 {
			t.Errorf("empty PUT got %d bytes: %v", len(body), err)
		}
		w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
		w.Header().Set("ETag", `"empty"`)
	}))
	defer gw.Close()
	reader := gatewayReader(t, "/buckets/bucket", gw.URL)
	reader.cfg.HTTPClient = gw.Client()
	write := func(value string, n int64) (string, error) {
		return reader.putMountFile(t.Context(), "/buckets/bucket", "/buckets/bucket/empty", "", "", 0, strings.NewReader(value), n, nil)
	}
	if _, err := write("unexpected", 0); err == nil {
		t.Error("accepted body longer than declared")
	}
	if _, err := write("", 1); err == nil {
		t.Error("accepted body shorter than declared")
	}
	if calls.Load() != 0 {
		t.Fatalf("sent %d mismatched requests", calls.Load())
	}
	if etag, err := write("", 0); err != nil || etag != `"empty"` || calls.Load() != 1 {
		t.Fatalf("empty encrypted write: %q %v, requests=%d", etag, err, calls.Load())
	}
}

func TestSSES3PutFileWithPlacementSuccess(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	payload := "encrypted payload"
	sum := sha256.Sum256([]byte(payload))
	wantChecksum := base64.StdEncoding.EncodeToString(sum[:])

	var calls atomic.Int32
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		body, err := io.ReadAll(r.Body)
		if err != nil || string(body) != payload {
			t.Errorf("body = %q, err = %v", body, err)
		}
		if r.Method != http.MethodPost || r.URL.Path != "/bucket/alice/file" ||
			r.URL.Query().Get("weed-mount-sse-s3") != "tenant-a" ||
			r.URL.Query().Get("weed-mount-inode") != "42" ||
			r.URL.Query().Get("weed-mount-revision") != "1234567890123456789" || len(r.URL.Query()) != 3 ||
			r.Header.Get("If-Match") != `"old"` ||
			r.Header.Get("X-Amz-Server-Side-Encryption") != "AES256" ||
			r.Header.Get("X-Amz-Checksum-Sha256") != wantChecksum ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Errorf("unexpected mount placement POST: %s %s headers=%v", r.Method, r.URL.RequestURI(), r.Header)
		}
		w.Header().Set("ETag", `"new"`)
		w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	}))
	defer gw.Close()

	reader := gatewayReader(t, "/buckets/bucket", gw.URL)
	reader.cfg.HTTPClient = gw.Client()
	const root = "/buckets/bucket/alice"
	if _, err := reader.putMountFile(t.Context(), root, root+"/file", `"old"`, "", 42, strings.NewReader(payload), int64(len(payload)), nil); err == nil || calls.Load() != 0 {
		t.Fatalf("inode without collection: err=%v, calls=%d", err, calls.Load())
	}
	if _, err := reader.putMountFile(t.Context(), root, root+"/file", `"old"`, "tenant-a", 42, strings.NewReader(payload), int64(len(payload)), nil); err == nil || calls.Load() != 0 {
		t.Fatalf("replacement without revision: %v", err)
	}
	etag, err := reader.putMountFile(t.Context(), root, root+"/file", `"old"`, "tenant-a", 42, strings.NewReader(payload), int64(len(payload)), &mountPublication{revision: 1234567890123456789})
	if err != nil || etag != `"new"` || calls.Load() != 1 {
		t.Fatalf("putMountFile = %q, %v; calls=%d", etag, err, calls.Load())
	}
}

func TestSSES3PutFileInCollectionNeverFallsBack(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	var calls atomic.Int32
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.Method != http.MethodPost || r.URL.RawQuery != "weed-mount-sse-s3=tenant-a" ||
			r.URL.Path != "/bucket/alice/file" || r.Header.Get("If-None-Match") != "*" ||
			!strings.HasPrefix(r.Header.Get("Authorization"), "AWS4-HMAC-SHA256 ") {
			t.Errorf("expected signed, conditional POST with placement assertion, got %s %s", r.Method, r.URL.RequestURI())
		}
		w.WriteHeader(http.StatusMethodNotAllowed)
	}))
	defer gw.Close()
	reader := gatewayReader(t, "/buckets/bucket", gw.URL)
	reader.cfg.HTTPClient = gw.Client()
	const root = "/buckets/bucket/alice"
	if _, err := reader.putMountFile(t.Context(), root, root+"/file", "", "tenant-a", 0, strings.NewReader("test"), 4, nil); err == nil || calls.Load() != 1 {
		t.Fatalf("unsupported gateway: %v, calls=%d", err, calls.Load())
	}
}

func TestSSES3PutFileEvictsDeadGateway(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")

	dead := httptest.NewTLSServer(http.NotFoundHandler())
	deadURL := dead.URL
	dead.Close()

	live := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("ETag", `"live"`)
		w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	}))
	defer live.Close()

	var mu sync.Mutex
	currentEndpoint := deadURL

	reader := gatewayReader(t, "/buckets/bucket", deadURL)
	reader.cfg.HTTPClient = live.Client()
	reader.cfg.Retryer = func() aws.Retryer { return aws.NopRetryer{} }
	reader.endpoints = func(context.Context) ([]string, error) {
		mu.Lock()
		defer mu.Unlock()
		return []string{currentEndpoint}, nil
	}

	const root = "/buckets/bucket/alice"
	if _, err := reader.putMountFile(t.Context(), root, root+"/file", `"old"`, "tenant-a", 7, strings.NewReader("abc"), 3, &mountPublication{revision: 1234567890123456789}); err == nil {
		t.Fatal("expected dead gateway write to fail")
	}

	mu.Lock()
	currentEndpoint = live.URL
	mu.Unlock()

	etag, err := reader.putMountFile(t.Context(), root, root+"/file", `"old"`, "tenant-a", 7, strings.NewReader("abc"), 3, &mountPublication{revision: 1234567890123456789})
	if err != nil || etag != `"live"` {
		t.Fatalf("write after gateway recovery = %q, %v; want %q, nil", etag, err, `"live"`)
	}
}

func TestSSES3PutFileDoesNotReplayAmbiguousWrite(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	for _, collection := range []string{"", "tenant-a"} {
		var calls atomic.Int32
		server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			calls.Add(1)
			w.WriteHeader(http.StatusServiceUnavailable)
		}))
		reader := gatewayReader(t, "/buckets/bucket", server.URL)
		reader.cfg.HTTPClient = server.Client()
		const root = "/buckets/bucket/alice"
		_, err := reader.putMountFile(t.Context(), root, root+"/file", "", collection, 0, strings.NewReader("abc"), 3, nil)
		server.Close()
		if err == nil || calls.Load() != 1 {
			t.Fatalf("collection %q: err=%v after %d requests, want one failed request", collection, err, calls.Load())
		}
	}
}

func TestSSES3CancelledChecksum(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	src := strings.NewReader("data")
	if _, err := io.Copy(sha256.New(), cancellableChecksumReader{ctx, src}); err != context.Canceled || src.Len() != 4 {
		t.Fatalf("checksum read after cancellation: %v", err)
	}
}

func TestSSES3PutFileReusesGatewayConnection(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "writer")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "fixture")
	t.Setenv("AWS_REGION", "us-east-1")
	var conns atomic.Int32
	gw := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"new"`)
		w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	}))
	gw.Config.ConnState = func(_ net.Conn, state http.ConnState) {
		if state == http.StateNew {
			conns.Add(1)
		}
	}
	gw.StartTLS()
	defer gw.Close()

	reader := gatewayReader(t, "/buckets/bucket", gw.URL)
	roots := gw.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs
	reader.cfg.HTTPClient = awshttp.NewBuildableClient().WithTransportOptions(func(tr *http.Transport) {
		tr.TLSClientConfig = &tls.Config{RootCAs: roots}
	})
	const root = "/buckets/bucket/alice"
	for i := 0; i < 3; i++ {
		if _, err := reader.putMountFile(t.Context(), root, root+"/file", `"old"`, "tenant-a", 42, strings.NewReader("data"), 4, &mountPublication{revision: 1234567890123456789}); err != nil {
			t.Fatal(err)
		}
	}
	if n := conns.Load(); n != 1 {
		t.Fatalf("three uploads opened %d connections, want 1", n)
	}
}

func TestSSES3PutFileCredentialFailureSendsNothing(t *testing.T) {
	t.Setenv("AWS_REGION", "us-east-1")
	var calls atomic.Int32
	gw := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		w.Header().Set("ETag", `"sent"`)
		w.Header().Set("X-Amz-Server-Side-Encryption", "AES256")
	}))
	defer gw.Close()
	reader := gatewayReader(t, "/buckets/bucket", gw.URL)
	reader.cfg.HTTPClient = gw.Client()
	reader.cfg.Credentials = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{}, errors.New("credential refresh failed")
	})
	const root = "/buckets/bucket/alice"
	publication := &mountPublication{revision: 1, id: "upload"}
	if _, err := reader.putMountFile(t.Context(), root, root+"/file", "", "tenant-a", 7, strings.NewReader("test"), 4, publication); err == nil || calls.Load() != 0 {
		t.Fatalf("put = %v after %d requests, want a credential error before any request", err, calls.Load())
	}
	if publication.attempted {
		t.Fatal("a publication that never reached the gateway counts as sent")
	}
}
