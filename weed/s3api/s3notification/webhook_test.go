package s3notification

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util/netguard"
)

// webhookServer records what reaches it and answers with status.
type webhookServer struct {
	*httptest.Server
	mu       sync.Mutex
	status   int
	bodies   []string
	auth     []string
	received int
}

func newWebhookServer(t *testing.T) *webhookServer {
	t.Helper()
	s := &webhookServer{status: http.StatusOK}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		s.mu.Lock()
		s.received++
		status := s.status
		if status/100 == 2 {
			s.bodies = append(s.bodies, string(body))
			s.auth = append(s.auth, r.Header.Get("Authorization"))
		}
		s.mu.Unlock()
		w.WriteHeader(status)
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *webhookServer) setStatus(status int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.status = status
}

func (s *webhookServer) delivered() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.bodies...)
}

func (s *webhookServer) attempts() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.received
}

func webhookTarget(endpoint string) *Target {
	return &Target{Name: "hook", Type: TargetTypeWebhook, Enabled: true, Endpoint: endpoint, BearerToken: "secret"}
}

// namedRecord carries only a name, which renderTestRecords puts in the body.
func namedRecord(name string) *schema_pb.RecordValue {
	return &schema_pb.RecordValue{Fields: map[string]*schema_pb.Value{
		"n": {Kind: &schema_pb.Value_StringValue{StringValue: name}},
	}}
}

func renderTestRecords(records []*schema_pb.RecordValue) ([]byte, error) {
	type named struct {
		N string `json:"n"`
	}
	body := struct {
		Records []named `json:"Records"`
	}{Records: []named{}}
	for _, r := range records {
		name := r.Fields["n"].GetStringValue()
		if name == "unrenderable" || (isTestRecord(r) && len(records) > 1) {
			return nil, errors.New("unrenderable batch")
		}
		body.Records = append(body.Records, named{N: name})
	}
	return json.Marshal(body)
}

// isTestRecord marks the records renderTestRecords renders only alone.
func isTestRecord(r *schema_pb.RecordValue) bool {
	return strings.HasPrefix(r.Fields["n"].GetStringValue(), "test-event")
}

func init() {
	renderRecords = renderTestRecords
	rendersAlone = isTestRecord
}

func TestWebhookPostsATestEventOnItsOwnInOrder(t *testing.T) {
	server := newWebhookServer(t)
	hook := newWebhook(webhookTarget(server.URL))
	err := hook.Send(context.Background(), []*schema_pb.RecordValue{
		namedRecord("a"), namedRecord("test-event-1"), namedRecord("test-event-2"), namedRecord("b"), namedRecord("c"),
	})
	if err != nil {
		t.Fatal(err)
	}
	want := []string{
		`{"Records":[{"n":"a"}]}`,
		`{"Records":[{"n":"test-event-1"}]}`,
		`{"Records":[{"n":"test-event-2"}]}`,
		`{"Records":[{"n":"b"},{"n":"c"}]}`,
	}
	if got := server.delivered(); strings.Join(got, "|") != strings.Join(want, "|") {
		t.Fatalf("posted %v, want %v", got, want)
	}
}

func TestWebhookPostsOneBodyPerBatch(t *testing.T) {
	server := newWebhookServer(t)
	server.setStatus(http.StatusNoContent)
	hook := newWebhook(webhookTarget(server.URL + "/events"))
	if err := hook.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a"), namedRecord("b")}); err != nil {
		t.Fatal(err)
	}
	bodies := server.delivered()
	if len(bodies) != 1 {
		t.Fatalf("%d posts, want 1", len(bodies))
	}
	if want := `{"Records":[{"n":"a"},{"n":"b"}]}`; bodies[0] != want {
		t.Fatalf("body %s, want %s", bodies[0], want)
	}
	server.mu.Lock()
	defer server.mu.Unlock()
	if server.auth[0] != "Bearer secret" {
		t.Fatalf("authorization %q", server.auth[0])
	}
}

func TestWebhookNamesTheRecordsItCannotRenderAndPostsNothing(t *testing.T) {
	server := newWebhookServer(t)
	err := newWebhook(webhookTarget(server.URL)).Send(context.Background(), []*schema_pb.RecordValue{
		namedRecord("a"), namedRecord("test-event"), namedRecord("b"), namedRecord("unrenderable"), namedRecord("c"),
	})
	var unrenderable *unrenderableError
	if !errors.As(err, &unrenderable) || fmt.Sprint(unrenderable.indexes) != "[3]" {
		t.Fatalf("send with an unrenderable record: %v", err)
	}
	if n := server.attempts(); n != 0 {
		t.Fatalf("%d posts before the batch was known to render", n)
	}
}

func TestWebhookTreatsAnythingButTwoHundredsAsFailed(t *testing.T) {
	server := newWebhookServer(t)
	hook := newWebhook(webhookTarget(server.URL))
	for _, status := range []int{http.StatusInternalServerError, http.StatusUnauthorized, http.StatusBadRequest} {
		server.setStatus(status)
		if err := hook.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("x")}); err == nil || !strings.Contains(err.Error(), http.StatusText(status)) {
			t.Fatalf("status %d: %v", status, err)
		}
	}
}

func TestWebhookFollowsOnlySameHostRedirects(t *testing.T) {
	target := newWebhookServer(t)
	redirector := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/moved" {
			http.Redirect(w, r, "/here", http.StatusTemporaryRedirect)
			return
		}
		if r.URL.Path == "/here" {
			w.WriteHeader(http.StatusOK)
			return
		}
		http.Redirect(w, r, target.URL+"/stolen", http.StatusTemporaryRedirect)
	}))
	t.Cleanup(redirector.Close)

	if err := newWebhook(webhookTarget(redirector.URL+"/moved")).Send(context.Background(), []*schema_pb.RecordValue{namedRecord("x")}); err != nil {
		t.Fatalf("same-host redirect: %v", err)
	}
	err := newWebhook(webhookTarget(redirector.URL+"/elsewhere")).Send(context.Background(), []*schema_pb.RecordValue{namedRecord("x")})
	if err == nil || !strings.Contains(err.Error(), "refusing redirect") {
		t.Fatalf("cross-host redirect: %v", err)
	}
	if n := target.attempts(); n != 0 {
		t.Fatalf("the other host got %d requests", n)
	}
}

func TestWebhookRefusesMetadataAndLinkLocalAddresses(t *testing.T) {
	original := netguard.LookupIPAddr
	t.Cleanup(func() { netguard.LookupIPAddr = original })
	netguard.LookupIPAddr = func(ctx context.Context, host string) ([]net.IPAddr, error) {
		return []net.IPAddr{{IP: net.ParseIP("169.254.10.1")}}, nil
	}
	for _, endpoint := range []string{
		"http://169.254.169.254/latest",
		"http://[fe80::1]:8080/",
		"http://metadata.google.internal/",
		"http://rebound.example.com/hook",
	} {
		err := newWebhook(webhookTarget(endpoint)).Send(context.Background(), []*schema_pb.RecordValue{namedRecord("x")})
		if err == nil || !(strings.Contains(err.Error(), "metadata") || strings.Contains(err.Error(), "link-local")) {
			t.Errorf("%s: %v", endpoint, err)
		}
	}
}
