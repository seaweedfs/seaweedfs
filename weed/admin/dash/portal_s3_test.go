package dash

import (
	"errors"
	"testing"
)

func TestPickS3Endpoint(t *testing.T) {
	const plain, tls = "http://10.0.0.1:8333", "https://10.0.0.2:8443"
	for _, tc := range []struct {
		endpoints []string
		httpsOnly bool
		want      string
		err       error
	}{
		{nil, false, "", errNoS3Endpoint},
		{nil, true, "", errNoS3Endpoint},
		{[]string{plain}, false, plain, nil},
		{[]string{plain}, true, "", errS3NotHTTPS},
		{[]string{plain, tls, plain}, true, tls, nil},
	} {
		if got, err := pickS3Endpoint(tc.endpoints, tc.httpsOnly); got != tc.want || !errors.Is(err, tc.err) {
			t.Errorf("%v, httpsOnly %v: %q, %v", tc.endpoints, tc.httpsOnly, got, err)
		}
	}
}
