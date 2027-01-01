package needle

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"reflect"
	"strings"
	"testing"
)

// An upload stores its pairs without those that would frame a reply.
func TestParseUploadLeavesOutFramingPairs(t *testing.T) {
	r := httptest.NewRequest(http.MethodPut, "/3,01637037d6", strings.NewReader("data"))
	for _, name := range []string{"Color", "Content-Length", "transfer-encoding", "Content-Range", "Connection", "Trailer", "Upgrade"} {
		r.Header.Set(PairNamePrefix+name, "2")
	}
	pu, err := ParseUpload(r, 1024, new(bytes.Buffer))
	if err != nil {
		t.Fatal(err)
	}
	if want := map[string]string{"Seaweed-Color": "2"}; !reflect.DeepEqual(pu.PairMap, want) {
		t.Errorf("pairs %v, want %v", pu.PairMap, want)
	}
}
