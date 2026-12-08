package dash

import "testing"

func TestLanceNamespaceURL(t *testing.T) {
	for _, tc := range []struct {
		address string
		port    uint32
		tls     bool
		want    string
	}{
		{"10.0.0.5:18333", 9101, false, "http://10.0.0.5:9101"},
		{"s3-0.s3.default:18333", 9200, false, "http://s3-0.s3.default:9200"},
		{"[fd00::5]:18333", 9101, false, "http://[fd00::5]:9101"},
		{"10.0.0.5:18333", 9101, true, "https://10.0.0.5:9101"},
		{"10.0.0.5:18333", 0, true, ""},
	} {
		if got := lanceNamespaceURL(tc.address, tc.port, tc.tls); got != tc.want {
			t.Errorf("lanceNamespaceURL(%q, %d, %v) = %q, want %q", tc.address, tc.port, tc.tls, got, tc.want)
		}
	}
}
