package s3notification

import (
	"cmp"
	"context"
	"crypto/md5"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

// sqsServer answers the SQS API for the queue "events" and keeps the message
// bodies of each batch it takes.
type sqsServer struct {
	*httptest.Server
	mu      sync.Mutex
	missing bool   // the queue is not created yet
	refuse  string // the body of a message to refuse holds this
	code    string // the error code of a refused message, InternalError if empty
	empty   bool   // answer {} to every batch
	lookups int
	batches [][]string
}

func newSqsServer(t *testing.T) *sqsServer {
	s := &sqsServer{}
	s.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.mu.Lock()
		defer s.mu.Unlock()
		var in struct {
			QueueName, QueueUrl string
			Entries             []struct{ Id, MessageBody string }
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		switch target := r.Header.Get("X-Amz-Target"); target {
		case "AmazonSQS.GetQueueUrl":
			s.lookups++
			if s.missing || in.QueueName != "events" {
				w.WriteHeader(http.StatusBadRequest)
				fmt.Fprint(w, `{"__type":"com.amazonaws.sqs#QueueDoesNotExist","message":"The specified queue does not exist."}`)
				return
			}
			fmt.Fprintf(w, `{"QueueUrl":"%s/1/events"}`, s.URL)
		case "AmazonSQS.SendMessageBatch":
			if in.QueueUrl != s.URL+"/1/events" || len(in.Entries) > 10 {
				t.Errorf("batch of %d messages for %s", len(in.Entries), in.QueueUrl)
			}
			if s.empty {
				fmt.Fprint(w, `{}`)
				return
			}
			var batch, taken, refused []string
			for _, e := range in.Entries {
				if s.refuse != "" && strings.Contains(e.MessageBody, s.refuse) {
					refused = append(refused, fmt.Sprintf(`{"Id":%q,"Code":%q,"Message":"try again","SenderFault":false}`, e.Id, cmp.Or(s.code, "InternalError")))
					continue
				}
				batch = append(batch, e.MessageBody)
				taken = append(taken, fmt.Sprintf(`{"Id":%q,"MessageId":"m","MD5OfMessageBody":"%x"}`, e.Id, md5.Sum([]byte(e.MessageBody))))
			}
			s.batches = append(s.batches, batch)
			fmt.Fprintf(w, `{"Successful":[%s],"Failed":[%s]}`, strings.Join(taken, ","), strings.Join(refused, ","))
		default:
			t.Errorf("unexpected request %s", target)
		}
	}))
	t.Cleanup(s.Close)
	return s
}

func (s *sqsServer) messages() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return slices.Concat(s.batches...)
}

func (s *sqsServer) registry(t *testing.T) *Registry {
	t.Helper()
	reg, err := ParseTargets([]byte(fmt.Sprintf(`{"targets":[{"name":"q","type":"aws_sqs","enabled":true,"region":"us-east-1","sqs_queue_name":"events",
		"endpoint":%q,"aws_access_key_id":"id","aws_secret_access_key":"secret","allowed_buckets":["*"]}]}`, s.URL)))
	if err != nil {
		t.Fatal(err)
	}
	return reg
}

func (s *sqsServer) destination(t *testing.T) *sqsDestination {
	t.Helper()
	target, _ := s.registry(t).Lookup("q")
	return newSqs(target)
}

func TestSqsSendsEachRecordInItsOwnMessage(t *testing.T) {
	server := newSqsServer(t)
	dest := server.destination(t)
	var records []*schema_pb.RecordValue
	var want []string
	for _, name := range append(sequence(0, 11), "test-event") {
		r := namedRecord(name)
		body, err := Render(r)
		if err != nil {
			t.Fatal(err)
		}
		records, want = append(records, r), append(want, string(body))
	}
	for range 2 {
		if err := dest.Send(context.Background(), records); err != nil {
			t.Fatal(err)
		}
	}
	if got := server.messages(); !slices.Equal(got, slices.Concat(want, want)) {
		t.Errorf("queue holds %q, want %q twice", got, want)
	}
	if len(server.batches) != 4 || server.lookups != 1 {
		t.Errorf("%d batches and %d queue lookups, want 4 and 1", len(server.batches), server.lookups)
	}
}

func TestSqsKeepsABatchUnderTheBodyLimit(t *testing.T) {
	server := newSqsServer(t)
	dest := server.destination(t)
	key := strings.Repeat("k", sqsBatchBytes/3)
	var records []*schema_pb.RecordValue
	for _, name := range []string{"a", "b", "c", "d"} {
		records = append(records, namedRecord(name+key))
	}
	if err := dest.Send(context.Background(), records); err != nil {
		t.Fatal(err)
	}
	var sizes []int
	for _, batch := range server.batches {
		sizes = append(sizes, len(batch))
	}
	if !slices.Equal(sizes, []int{2, 2}) || len(server.messages()) != 4 {
		t.Errorf("batches of %v messages, want [2 2]", sizes)
	}
}

func TestSqsReportsUnrenderableRecordsAndSendsNothing(t *testing.T) {
	server := newSqsServer(t)
	dest := server.destination(t)
	dest.render = renderRefusing
	err := dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a"), namedRecord("unrenderable"), namedRecord("b")})
	var unrenderable *unrenderableError
	if !errors.As(err, &unrenderable) || !slices.Equal(unrenderable.indexes, []int{1}) {
		t.Fatalf("Send = %v, want record 1 unrenderable", err)
	}
	if got := server.messages(); len(got) != 0 {
		t.Fatalf("sent %q before reporting the unrenderable record", got)
	}
}

// SQS answers 200 to a batch it took in part.
func TestSqsReturnsMessagesNotTaken(t *testing.T) {
	server := newSqsServer(t)
	dest := server.destination(t)
	records := []*schema_pb.RecordValue{namedRecord("a"), namedRecord("b")}
	server.refuse = `"key":"b"`
	err := dest.Send(context.Background(), records)
	if err == nil || !strings.Contains(err.Error(), "took 1 of 2 messages, the first refused with InternalError: try again") {
		t.Fatalf("Send = %v, want the refusal", err)
	}
	server.empty = true
	err = dest.Send(context.Background(), records)
	if err == nil || !strings.Contains(err.Error(), "took 0 of 2 messages") {
		t.Fatalf("Send = %v, want no message taken", err)
	}
}

func TestSqsFollowsNoRedirectToAnotherHost(t *testing.T) {
	server := newSqsServer(t)
	front := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, server.URL+r.URL.Path, http.StatusTemporaryRedirect)
	}))
	defer front.Close()
	target, _ := server.registry(t).Lookup("q")
	target.Endpoint = front.URL
	err := newSqs(target).Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")})
	if err == nil || !strings.Contains(err.Error(), "refusing redirect") {
		t.Fatalf("Send = %v, want the redirect refused", err)
	}
	if server.lookups != 0 {
		t.Fatalf("the redirect reached the other host %d times", server.lookups)
	}
}

func TestForwarderDeliversAnSqsTargetOnceItsQueueExists(t *testing.T) {
	s := newForwarderSetup(t)
	s.broker.appendRecords("a", "b", "c")
	server := newSqsServer(t)
	server.missing = true
	s.forwarder(t, "gw1").Sync(server.registry(t))

	lookups := func() int {
		server.mu.Lock()
		defer server.mu.Unlock()
		return server.lookups
	}
	waitUntil(t, "a second lookup of the missing queue", func() bool { return lookups() > 1 })
	server.mu.Lock()
	server.missing = false
	server.mu.Unlock()
	waitUntil(t, "offset 3 stored", func() bool { return s.positions.get(0).Value == 3 })
	var names []string
	for _, body := range server.messages() {
		names = append(names, bodyNames(t, body)...)
	}
	if !slices.Equal(names, []string{"a", "b", "c"}) {
		t.Fatalf("queue holds %v", names)
	}
}
