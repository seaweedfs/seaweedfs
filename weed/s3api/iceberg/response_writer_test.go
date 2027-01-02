package iceberg

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// What wraps the response for the log does not hide the controls of the connection.
func TestLoggedResponseKeepsItsController(t *testing.T) {
	logged := loggingMiddleware(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		if err := http.NewResponseController(w).Flush(); err != nil {
			t.Error(err)
		}
	}))
	recorder := httptest.NewRecorder()
	logged.ServeHTTP(recorder, httptest.NewRequest(http.MethodGet, "/", nil))
	if !recorder.Flushed {
		t.Error("not flushed")
	}
}
