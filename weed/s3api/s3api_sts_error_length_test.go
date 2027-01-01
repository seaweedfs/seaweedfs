package s3api

import (
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
)

// What an error repeats of the request is cut, as the caller may be anyone.
func TestSTSErrorsAreShort(t *testing.T) {
	h := newUserSessionSTS(t)
	long := strings.Repeat("\"", 64<<10)
	for name, form := range map[string]url.Values{
		"version": {"Version": {long}},
		"action":  {"Action": {long}},
	} {
		r := httptest.NewRequest(http.MethodPost, "/", strings.NewReader(form.Encode()))
		r.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		rec := httptest.NewRecorder()
		h.HandleSTSRequest(rec, r)
		assert.Equal(t, http.StatusBadRequest, rec.Code, name)
		assert.Less(t, rec.Body.Len(), 8<<10, name)
	}
}
