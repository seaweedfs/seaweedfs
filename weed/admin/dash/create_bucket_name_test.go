package dash

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

func TestCreateBucketRefusesInvalidNames(t *testing.T) {
	// No filer answers here: a name that gets past validation fails with a 500.
	admin := &AdminServer{
		grpcDialOption:       grpc.WithTransportCredentials(insecure.NewCredentials()),
		cachedFilers:         []string{"127.0.0.1:1.1"},
		lastFilerUpdate:      time.Now(),
		filerCacheExpiration: time.Hour,
	}

	for _, name := range []string{"ab", "B_bad..", "Upper", "abc/def", "  spaced  ", "-abc", "192.168.0.1", "filemeta"} {
		w := httptest.NewRecorder()
		admin.CreateBucket(w, httptest.NewRequest(http.MethodPost, "/api/s3/buckets", strings.NewReader(`{"name":"`+name+`"}`)))
		assert.Equal(t, http.StatusBadRequest, w.Code, "name %q: %s", name, w.Body.String())
	}
}
