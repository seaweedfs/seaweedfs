package shell

import "testing"

func TestS3TablesIngestTablePath(t *testing.T) {
	for _, tc := range []struct {
		table, want string
		ok          bool
	}{
		{"arn:aws:s3tables:us-east-1:000000000000:bucket/tbk/table/ns/events", "/buckets/tbk/ns/events", true},
		{"tb/ns/events", "/buckets/tb/ns/events", true},
		{"/tb/ns/events/", "/buckets/tb/ns/events", true},
		{"tb/ns", "", false},
		{"tb//events", "", false},
		{"", "", false},
	} {
		got, err := s3TablesIngestTablePath(tc.table)
		if (err == nil) != tc.ok || got != tc.want {
			t.Errorf("%q: got %q, %v", tc.table, got, err)
		}
	}
}
