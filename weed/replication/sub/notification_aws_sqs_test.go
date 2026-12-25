package sub

import (
	"crypto/md5"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"strings"
	"testing"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/notification/aws_sqs"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// sqsBody is what an SQS queue stores for a message body: characters outside
// the documented set become U+FFFD.
func sqsBody(body string) string {
	return strings.Map(func(r rune) rune {
		if r == 0x9 || r == 0xA || r == 0xD || r >= 0x20 && r <= 0xD7FF || r >= 0xE000 && r <= 0xFFFD || r >= 0x10000 {
			return r
		}
		return 0xFFFD
	}, body)
}

type redirectTransport struct {
	to   *url.URL
	next http.RoundTripper
}

func (t redirectTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = t.to.Scheme, t.to.Host
	return t.next.RoundTrip(r)
}

// startFakeSqs serves a queue of one message, and sends the AWS SDK's requests to it.
func startFakeSqs(t *testing.T) {
	var body, key string
	sum := func(s string) string { return fmt.Sprintf("%x", md5.Sum([]byte(s))) }
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			MessageBody       string
			MessageAttributes map[string]struct{ StringValue string }
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil {
			t.Error(err)
		}
		var out any = struct{}{}
		switch r.Header.Get("X-Amz-Target") {
		case "AmazonSQS.GetQueueUrl":
			out = map[string]string{"QueueUrl": "https://sqs.us-east-2.amazonaws.com/1/q"}
		case "AmazonSQS.SendMessage":
			body, key = sqsBody(in.MessageBody), in.MessageAttributes["key"].StringValue
			out = map[string]string{"MD5OfMessageBody": sum(in.MessageBody)}
		case "AmazonSQS.ReceiveMessage":
			message := map[string]any{"Body": body, "MD5OfBody": sum(body), "ReceiptHandle": "h"}
			if key != "" {
				message["MessageAttributes"] = map[string]any{"key": map[string]string{"DataType": "String", "StringValue": key}}
			}
			out = map[string]any{"Messages": []any{message}}
		}
		w.Header().Set("Content-Type", "application/x-amz-json-1.0")
		json.NewEncoder(w).Encode(out)
	}))
	t.Cleanup(server.Close)

	to, err := url.Parse(server.URL)
	if err != nil {
		t.Fatal(err)
	}
	saved := http.DefaultClient.Transport
	http.DefaultClient.Transport = redirectTransport{to, http.DefaultTransport}
	t.Cleanup(func() { http.DefaultClient.Transport = saved })
}

func sqsTestConfig() util.Configuration {
	config := util.GetViper()
	for name, value := range map[string]string{
		"region": "us-east-2", "sqs_queue_name": "q",
		"aws_access_key_id": "id", "aws_secret_access_key": "secret",
	} {
		config.Set("sqs_test."+name, value)
	}
	return config
}

func TestAwsSqsMessageReadsBackAsSent(t *testing.T) {
	startFakeSqs(t)
	config := sqsTestConfig()
	publisher, input := &aws_sqs.AwsSqsPub{}, &AwsSqsInput{}
	if err := publisher.Initialize(config, "sqs_test."); err != nil {
		t.Fatal(err)
	}
	if err := input.Initialize(config, "sqs_test."); err != nil {
		t.Fatal(err)
	}

	digest := md5.Sum([]byte("content"))
	sent := &filer_pb.EventNotification{
		NewParentPath: "/buckets/data",
		NewEntry: &filer_pb.Entry{
			Name:       "report.txt",
			Attributes: &filer_pb.FuseAttributes{Mtime: 1798000000, FileMode: 0644, FileSize: 7, Md5: digest[:]},
			Chunks:     []*filer_pb.FileChunk{{FileId: "3,01637037d6", Size: 7, ModifiedTsNs: 1798000000000000000}},
		},
		Signatures: []int32{-123456789},
	}
	if err := publisher.SendMessage("/buckets/data/report.txt", sent); err != nil {
		t.Fatal(err)
	}
	key, got, _, _, err := input.ReceiveMessage()
	if err != nil {
		t.Fatal(err)
	}
	if key != "/buckets/data/report.txt" || !proto.Equal(got, sent) {
		t.Errorf("received %s %v, want %v", key, got, sent)
	}
}

func TestAwsSqsMessageWithoutKeyIsAnError(t *testing.T) {
	startFakeSqs(t)
	input := &AwsSqsInput{}
	if err := input.Initialize(sqsTestConfig(), "sqs_test."); err != nil {
		t.Fatal(err)
	}
	if _, _, onSuccessFn, _, err := input.ReceiveMessage(); err == nil || onSuccessFn != nil {
		t.Errorf("received a message without a key: err %v", err)
	}
}
