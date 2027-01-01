package iceberg

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/stretchr/testify/require"
)

type blanks struct{}

func (blanks) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = ' '
	}
	return len(p), nil
}

func TestRequestBodyHasALimitOfSize(t *testing.T) {
	s, auth := newAuthTestServer()
	auth.errCode = s3err.ErrNone
	read := func(size int64) (n int64, err error) {
		handler := s.Auth(func(_ http.ResponseWriter, r *http.Request) { n, err = io.Copy(io.Discard, r.Body) })
		handler(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/v1/namespaces", io.LimitReader(blanks{}, size)))
		return n, err
	}
	n, err := read(s3tables.MaxRequestBodySize)
	require.NoError(t, err)
	require.EqualValues(t, s3tables.MaxRequestBodySize, n)
	_, err = read(s3tables.MaxRequestBodySize + 1)
	require.Error(t, err)
}
