package s3notification

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/awserr"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/sqs"

	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

const (
	sqsTimeout = 30 * time.Second
	// sqsBatchMessages is the most messages SQS takes in one request, and
	// sqsBatchBytes the most body bytes: AWS takes 1 MiB, other services less.
	sqsBatchMessages = 10
	sqsBatchBytes    = 256 * 1024
	// sqsMessageBytes is the most that AWS takes in one message.
	sqsMessageBytes = 1 << 20
)

// sqsDestination sends each record as its own message, the {"Records":[...]}
// body AWS puts in a queue for one event.
type sqsDestination struct {
	target *Target
	render func(records ...*schema_pb.RecordValue) ([]byte, error)

	mu       sync.Mutex
	client   *sqs.SQS
	queueURL *string
}

func newSqs(t *Target) *sqsDestination {
	return &sqsDestination{target: t, render: Render}
}

func (s *sqsDestination) Send(ctx context.Context, records []*schema_pb.RecordValue) error {
	bodies, err := renderEach(s.render, records)
	if err != nil {
		return err
	}
	entries := make([]*sqs.SendMessageBatchRequestEntry, len(bodies))
	for i, body := range bodies {
		if len(body) > sqsMessageBytes {
			return oversized(fmt.Errorf("a message of %d bytes", len(body)))
		}
		entries[i] = &sqs.SendMessageBatchRequestEntry{
			Id:          aws.String(strconv.Itoa(i)),
			MessageBody: aws.String(string(body)),
		}
	}
	client, queueURL, err := s.queue(ctx)
	if err != nil {
		return err
	}
	for len(entries) > 0 {
		n, size := 1, len(*entries[0].MessageBody)
		for n < len(entries) && n < sqsBatchMessages && size+len(*entries[n].MessageBody) <= sqsBatchBytes {
			size += len(*entries[n].MessageBody)
			n++
		}
		batch := entries[:n]
		entries = entries[n:]
		out, err := client.SendMessageBatchWithContext(ctx, &sqs.SendMessageBatchInput{QueueUrl: queueURL, Entries: batch})
		if err != nil {
			return sqsRefusal(err, fmt.Errorf("send to sqs queue %s: %w", s.target.SqsQueueName, err))
		}
		if len(out.Successful) != len(batch) {
			err := fmt.Errorf("sqs queue %s took %d of %d messages", s.target.SqsQueueName, len(out.Successful), len(batch))
			if len(out.Failed) > 0 {
				first := out.Failed[0]
				err = fmt.Errorf("%w, the first refused with %s: %s", err, aws.StringValue(first.Code), aws.StringValue(first.Message))
			}
			for _, f := range out.Failed {
				if refusal := sqsRefusal(awserr.New(aws.StringValue(f.Code), "", nil), err); refusal != err {
					return refusal
				}
			}
			return err
		}
	}
	return nil
}

// sqsRefusal returns err as a *refusedError if cause is about the messages sent,
// and not about the queue or the access to it.
func sqsRefusal(cause, err error) error {
	var response awserr.RequestFailure
	if errors.As(cause, &response) && response.StatusCode() == http.StatusRequestEntityTooLarge {
		return oversized(err)
	}
	var coded awserr.Error
	if !errors.As(cause, &coded) {
		return err
	}
	switch strings.TrimPrefix(coded.Code(), "AWS.SimpleQueueService.") {
	case "BatchRequestTooLong":
		return oversized(err)
	case "InvalidMessageContents", "InvalidParameterValue":
		// SQS answers the second to a message over the size limit of the queue
		return refused(err)
	}
	return err
}

// queue looks the queue up on first use, so a service that is down, or a queue
// not created yet, is retried like a failed send.
func (s *sqsDestination) queue(ctx context.Context) (*sqs.SQS, *string, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.queueURL != nil {
		return s.client, s.queueURL, nil
	}
	t := s.target
	config := &aws.Config{Region: aws.String(t.Region)}
	if t.AwsAccessKeyID != "" && t.AwsSecretAccessKey != "" {
		config.Credentials = credentials.NewStaticCredentials(t.AwsAccessKeyID, t.AwsSecretAccessKey, "")
	}
	sess, err := session.NewSession(config)
	if err != nil {
		return nil, nil, fmt.Errorf("create aws session: %w", err)
	}
	// Only the queue's own client: the session reads instance credentials
	// from the metadata service, which the endpoint's guard refuses.
	clientConfig := &aws.Config{HTTPClient: &http.Client{Timeout: sqsTimeout}}
	if t.Endpoint != "" {
		if err := checkEndpointHost(t.Endpoint); err != nil {
			return nil, nil, err
		}
		clientConfig.Endpoint = aws.String(t.Endpoint)
		clientConfig.HTTPClient = endpointClient(t.Endpoint, sqsTimeout)
	}
	client := sqs.New(sess, clientConfig)
	out, err := client.GetQueueUrlWithContext(ctx, &sqs.GetQueueUrlInput{QueueName: aws.String(t.SqsQueueName)})
	if err != nil {
		return nil, nil, fmt.Errorf("find sqs queue %s: %w", t.SqsQueueName, err)
	}
	s.client, s.queueURL = client, out.QueueUrl
	return s.client, s.queueURL, nil
}
