package s3api

import (
	"fmt"
	"io"
	"net"
	"net/http/httptest"
	"regexp"
	"testing"
	"time"

	"github.com/gorilla/mux"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The uploads are anonymous, so each ends in a 403.
func TestExpectContinueOfAnEmptyUpload(t *testing.T) {
	s3a := setupRoutingTestServer(t)
	s3a.cb = &CircuitBreaker{s3a: s3a}
	s3a.bucketConfigCache = NewBucketConfigCache(time.Minute)
	s3a.bucketConfigCache.Set("bucket", &BucketConfig{Name: "bucket"})
	router := mux.NewRouter().SkipClean(true)
	s3a.registerRouter(router)
	server := httptest.NewServer(router)
	defer server.Close()
	statusLine := regexp.MustCompile(`(?m)^HTTP/1\.[01] (\d{3})`)

	for _, tc := range []struct {
		name, proto, rest string
		want              []string
	}{
		{"empty upload", "HTTP/1.1", "Expect: 100-continue\r\nContent-Length: 0\r\n\r\n", []string{"100", "403"}},
		{"empty upload that did not ask", "HTTP/1.1", "Content-Length: 0\r\n\r\n", []string{"403"}},
		{"client that knows no interim responses", "HTTP/1.0", "Expect: 100-continue\r\nContent-Length: 0\r\n\r\n", []string{"403"}},
		{"upload with a body", "HTTP/1.1", "Expect: 100-continue\r\nContent-Length: 4\r\n\r\ndata", []string{"100", "403"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conn, err := net.Dial("tcp", server.Listener.Addr().String())
			require.NoError(t, err)
			defer conn.Close()
			require.NoError(t, conn.SetDeadline(time.Now().Add(10*time.Second)))
			_, err = fmt.Fprintf(conn, "PUT /bucket/key %s\r\nHost: s3\r\nConnection: close\r\n%s", tc.proto, tc.rest)
			require.NoError(t, err)
			reply, err := io.ReadAll(conn)
			require.NoError(t, err)

			var got []string
			for _, m := range statusLine.FindAllSubmatch(reply, -1) {
				got = append(got, string(m[1]))
			}
			assert.Equal(t, tc.want, got, "%s", reply)
		})
	}
}
