package ops

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func testRuntimeHTTPRefusalContract(t *testing.T, execute func(context.Context, string, *http.Client) error) {
	t.Helper()
	for _, row := range []struct {
		status          int
		code            string
		retry, definite bool
		exit            int
	}{
		{409, "not_admitted", false, true, 1},
		{412, "not_admitted", false, true, 1},
		{428, "not_admitted", false, true, 1},
		{503, "outcome_unknown", true, false, 3},
	} {
		t.Run(fmt.Sprint(row.status), func(t *testing.T) {
			type received struct {
				method, volume string
				err            error
			}
			got := make(chan received, 1)
			var posts atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				posts.Add(1)
				var body struct {
					VolumeName string `json:"volumeName"`
				}
				err := json.NewDecoder(r.Body).Decode(&body)
				select {
				case got <- received{r.Method, body.VolumeName, err}:
				default:
				}
				// This runtime refuses before performing work. No typed body is required
				// to establish its documented precondition-refusal contract.
				http.Error(w, "runtime response", row.status)
			}))
			defer server.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err := execute(ctx, server.URL, server.Client())
			select {
			case request := <-got:
				if request.err != nil || request.method != http.MethodPost || request.volume != "contract-volume" {
					t.Fatalf("request=%+v", request)
				}
			default:
				t.Fatal("runtime request never reached the server")
			}
			policy, check := answer.PolicyOf(err, answer.Ops)
			if err == nil || check != nil || policy.Code != row.code || policy.Retryable != row.retry || policy.Exit != row.exit || answer.DefiniteAnswer(err) != row.definite || policy.Cure == "" || posts.Load() != 1 {
				t.Fatalf("error=%v policy=%+v check=%v definite=%v calls=%d", err, policy, check, answer.DefiniteAnswer(err), posts.Load())
			}
		})
	}
}

func TestHTTPAuthorityRebuildRuntimeRefusalContract(t *testing.T) {
	testRuntimeHTTPRefusalContract(t, func(ctx context.Context, endpoint string, client *http.Client) error {
		_, err := NewHTTPAuthorityRebuildRuntime(endpoint, client).ExecuteRebuild(ctx, AuthorityRebuildRuntimeRequest{VolumeName: "contract-volume"})
		return err
	})
}

func TestHTTPFailbackRuntimeRefusalContract(t *testing.T) {
	testRuntimeHTTPRefusalContract(t, func(ctx context.Context, endpoint string, client *http.Client) error {
		_, err := NewHTTPFailbackRuntime(endpoint, client).ExecuteFailback(ctx, FailbackRuntimeRequest{VolumeName: "contract-volume"})
		return err
	})
}

func TestHTTPFrontendPublicationRuntimeRefusalContract(t *testing.T) {
	testRuntimeHTTPRefusalContract(t, func(ctx context.Context, endpoint string, client *http.Client) error {
		_, err := NewHTTPFrontendPublicationRuntime(endpoint, client).ExecuteFrontendPublication(ctx, FrontendPublicationRuntimeRequest{VolumeName: "contract-volume"})
		return err
	})
}
