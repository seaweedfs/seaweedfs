package answer_test

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestProducedHTTPStatusPolicyRows(t *testing.T) {
	for _, row := range []struct {
		status int
		code   string
		retry  bool
		exit   int
	}{
		{400, "bad_request", false, 2}, {401, "not_authorized", false, 5}, {403, "not_authorized", false, 5},
		{404, "not_found", false, 1}, {405, "unsupported", false, 1}, {406, "bad_request", false, 2},
		{409, "not_admitted", false, 1}, {410, "not_found", false, 1}, {412, "not_admitted", false, 1},
		{413, "bad_request", false, 2}, {415, "bad_request", false, 2}, {422, "bad_request", false, 2},
		{428, "not_admitted", false, 1}, {429, "outcome_unknown", true, 3}, {500, "outcome_unknown", true, 3},
		{501, "unsupported", false, 1}, {502, "outcome_unknown", true, 3}, {503, "outcome_unknown", true, 3},
		{504, "outcome_unknown", true, 3}, {507, "outcome_unknown", true, 3}, {508, "outcome_unknown", true, 3},
	} {
		t.Run(fmt.Sprint(row.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(row.status) }))
			defer server.Close()
			req, _ := http.NewRequest(http.MethodPost, server.URL, nil)
			resp, err := answer.DoHTTP(server.Client(), req, answer.Unsent)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			err = answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("server answered %s", resp.Status))
			got, check := answer.PolicyOf(err)
			if check != nil || got.Code != row.code || got.Retryable != row.retry || got.Exit != row.exit || got.Cure == "" {
				t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
			}
		})
	}
}
