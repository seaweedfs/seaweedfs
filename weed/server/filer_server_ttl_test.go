package weed_server

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

func TestFilerWriteTTL(t *testing.T) {
	const seconds68Years = 68 * 365 * 24 * 60 * 60
	for _, tc := range []struct {
		name, query, rule string
		want              int32
		reject            bool
	}{
		{"no ttl", "", "", 0, false},
		{"query 68y", "68y", "", seconds68Years, false},
		{"query 69y", "69y", "1h", 0, true},
		{"query 100y", "100y", "", 0, true},
		{"query 256y", "256y", "1h", 0, true},
		{"negative query", "-1y", "1h", 0, true},
		{"zero uses rule", "0", "1h", 3600, false},
		{"rounded query", "257", "", 4 * 3600, false},
		{"rule 256y", "", "256y", 0, true},
		{"huge rule", "", "4611686018427387904m", 0, true},
		{"rule 68y", "", "68y", seconds68Years, false},
		{"rule 69y", "", "69y", 0, true},
		{"rule 100y", "", "100y", 0, true},
		{"query overrides rule", "1h", "100y", 3600, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conf := filer.NewFilerConf()
			if err := conf.SetLocationConf(&filer_pb.FilerConf_PathConf{
				LocationPrefix: "/data/",
				Ttl:            tc.rule,
			}); err != nil {
				t.Fatal(err)
			}
			fs := &FilerServer{
				option: &FilerOption{},
				filer:  &filer.Filer{FilerConf: conf, DirBucketsPath: "/buckets"},
			}
			so, err := fs.detectStorageOption0(context.Background(), "/data/file", "", "", tc.query, "", "", "", "", "", "")
			if !tc.reject {
				if err != nil {
					t.Fatal(err)
				}
				if so.TtlSeconds != tc.want {
					t.Fatalf("got %d seconds, want %d", so.TtlSeconds, tc.want)
				}
				return
			}
			if !errors.Is(err, errInvalidTTL) || so != nil {
				t.Fatalf("expected invalid ttl and no storage option, got %v, %v", so, err)
			}

			req := httptest.NewRequest(http.MethodPost, "/data/file?ttl="+tc.query, strings.NewReader("payload"))
			rec := httptest.NewRecorder()
			fs.PostHandler(rec, req, req.ContentLength)
			if rec.Code != http.StatusBadRequest || !strings.Contains(rec.Body.String(), "invalid ttl") {
				t.Fatalf("unexpected response %d: %s", rec.Code, rec.Body.String())
			}
		})
	}
}
