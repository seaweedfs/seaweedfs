package s3notification

import (
	"context"
	"errors"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/IBM/sarama"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"google.golang.org/protobuf/proto"
)

func skippedFor(target, reason string) float64 {
	return testutil.ToFloat64(stats.S3NotificationSkippedCounter.WithLabelValues(target, reason))
}

func refusalReason(err error) string {
	var refused *refusedError
	if errors.As(err, &refused) {
		return refused.reason
	}
	return ""
}

func TestForwarderPassesOverOnlyTheRecordsThatAreRefused(t *testing.T) {
	s := newForwarderSetup(t)
	s.hook.refuse = func(body string) int {
		switch {
		case len(body) > 2000:
			return http.StatusRequestEntityTooLarge
		case strings.Contains(body, `"bad"`):
			return http.StatusBadRequest
		}
		return 0
	}
	s.broker.appendRecords(sequence(0, 10)...)
	s.broker.appendRecords(strings.Repeat("!", 1000), "bad")
	s.broker.appendRecords(sequence(10, 20)...)
	s.broker.appendRecords("bad", strings.Repeat("!", webhookBodyLimit/3))
	s.broker.appendRecords(sequence(20, 30)...)
	oversizedBefore, refusedBefore := skippedFor("shared", "oversized"), skippedFor("shared", "refused")
	s.forwarder(t, "gw1").Sync(s.registry(t, "shared"))

	waitForRecords(t, s.hook, sequence(0, 30))
	waitUntil(t, "offset 34 stored", func() bool { return s.positions.get(0).Value == 34 })
	if got := skippedFor("shared", "oversized") - oversizedBefore; got != 2 {
		t.Errorf("skipped %v oversized records, want 2", got)
	}
	if got := skippedFor("shared", "refused") - refusedBefore; got != 2 {
		t.Errorf("skipped %v refused records, want 2", got)
	}
}

// A record is passed over only for an answer about the record.
func TestWebhookAnswersThatRefuseARecord(t *testing.T) {
	server := newWebhookServer(t)
	hook := newWebhook(webhookTarget(server.URL))
	for status, want := range map[int]string{
		http.StatusRequestEntityTooLarge: "oversized",
		http.StatusBadRequest:            "refused",
		http.StatusUnprocessableEntity:   "refused",
		http.StatusUnauthorized:          "",
		http.StatusForbidden:             "",
		http.StatusNotFound:              "",
		http.StatusMethodNotAllowed:      "",
		http.StatusRequestTimeout:        "",
		http.StatusTooManyRequests:       "",
		http.StatusInternalServerError:   "",
		http.StatusServiceUnavailable:    "",
	} {
		server.setStatus(status)
		err := hook.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a")})
		if err == nil || refusalReason(err) != want {
			t.Errorf("answer %d: Send = %v, refusal %q, want %q", status, err, refusalReason(err), want)
		}
	}
}

func TestWebhookPostsNothingOfABatchWithABodyOverTheLimit(t *testing.T) {
	server := newWebhookServer(t)
	err := newWebhook(webhookTarget(server.URL)).Send(context.Background(), []*schema_pb.RecordValue{
		namedRecord("test-event"), namedRecord(strings.Repeat("!", webhookBodyLimit/3)),
	})
	if refusalReason(err) != "oversized" || server.attempts() != 0 {
		t.Fatalf("Send = %v after %d posts", err, server.attempts())
	}
}

func TestKafkaAnswersThatRefuseARecord(t *testing.T) {
	for _, tc := range []struct {
		key    string
		answer sarama.KError
		want   string
	}{
		{strings.Repeat("!", 250000), sarama.ErrNoError, "oversized"}, // refused by the client
		{"a", sarama.ErrMessageSizeTooLarge, "oversized"},
		{"a", sarama.ErrMessageSetSizeTooLarge, "oversized"},
		{"a", sarama.ErrInvalidRecord, "refused"},
		{"a", sarama.ErrTopicAuthorizationFailed, ""},
	} {
		broker := sarama.NewMockBroker(t, 1)
		broker.SetHandlerByMap(map[string]sarama.MockResponse{
			"ApiVersionsRequest": sarama.NewMockApiVersionsResponse(t).SetApiKeys([]sarama.ApiVersionsResponseKey{
				{ApiKey: 0, MaxVersion: 8}, // Produce
				{ApiKey: 3, MaxVersion: 8}, // Metadata
			}),
			"MetadataRequest": sarama.NewMockMetadataResponse(t).
				SetBroker(broker.Addr(), broker.BrokerID()).
				SetLeader("events", 0, broker.BrokerID()),
			"ProduceRequest": sarama.NewMockProduceResponse(t).SetError("events", 0, tc.answer),
		})
		k := newKafka(&Target{Name: "k", Type: TargetTypeKafka, Hosts: []string{broker.Addr()}, Topic: "events"})
		err := k.Send(context.Background(), []*schema_pb.RecordValue{namedRecord(tc.key)})
		if err == nil || refusalReason(err) != tc.want {
			t.Errorf("a key of %d bytes, answer %v: Send = %v, refusal %q, want %q", len(tc.key), tc.answer, err, refusalReason(err), tc.want)
		}
		k.Close()
		broker.Close()
	}
}

func TestSqsAnswersThatRefuseARecord(t *testing.T) {
	server := newSqsServer(t)
	dest := server.destination(t)
	server.refuse = `"key":"b"`
	for code, want := range map[string]string{
		"InvalidMessageContents":                     "refused",
		"InvalidParameterValue":                      "refused",
		"AWS.SimpleQueueService.BatchRequestTooLong": "oversized",
		"KmsAccessDenied":                            "",
		"InternalError":                              "",
	} {
		server.code = code
		err := dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord("a"), namedRecord("b")})
		if err == nil || refusalReason(err) != want {
			t.Errorf("answer %s: Send = %v, refusal %q, want %q", code, err, refusalReason(err), want)
		}
	}
	err := dest.Send(context.Background(), []*schema_pb.RecordValue{namedRecord(strings.Repeat("!", sqsMessageBytes/3))})
	if refusalReason(err) != "oversized" {
		t.Errorf("a message over the limit: Send = %v", err)
	}
}

func TestGooglePubSubRefusesARequestOverTheLimit(t *testing.T) {
	server := newPubSubServer(t)
	server.createTopic(t)
	err := pubSubDestination(t).Send(context.Background(), []*schema_pb.RecordValue{namedRecord(strings.Repeat("!", googlePubSubRequestBytes/3))})
	if refusalReason(err) != "oversized" {
		t.Fatalf("Send = %v", err)
	}
}

func TestEventCutsWhatTheRequestSaysAboutItself(t *testing.T) {
	long := strings.Repeat("\u00e9", 100000)
	e := &Event{Name: EventObjectRemovedDelete, Bucket: "photos", Key: "a", SourceIP: long, VersionID: long, LogTsNs: 1}
	body, err := Render(e.RecordValue("rule"))
	if err != nil || len(body) > 2000 || strings.Contains(string(body), "\ufffd") {
		t.Fatalf("an event of %d bytes: %v", len(body), err)
	}
	e.SourceIP, e.VersionID = "2001:db8::1", "0123456789abcdef0123456789abcdef"
	r := e.RecordValue("rule")
	if got := []string{stringField(r, ColumnSourceIP), stringField(r, ColumnObjectVersionID)}; !slices.Equal(got, []string{e.SourceIP, e.VersionID}) {
		t.Fatalf("got %v", got)
	}
}

func TestEventIsPublishedWhenItsRequestHasInvalidText(t *testing.T) {
	e := &Event{Name: EventObjectRemovedDelete, Bucket: "photos", Key: "a", SourceIP: "10.0.0.1\xff", VersionID: "\xffv1", LogTsNs: 1}
	r := e.RecordValue("rule")
	if _, err := proto.Marshal(r); err != nil {
		t.Fatal(err)
	}
	if got := []string{stringField(r, ColumnSourceIP), stringField(r, ColumnObjectVersionID)}; !slices.Equal(got, []string{"10.0.0.1\uFFFD", "\uFFFDv1"}) {
		t.Fatalf("got %q", got)
	}
}
