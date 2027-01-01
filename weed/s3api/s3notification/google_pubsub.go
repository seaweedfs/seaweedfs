package s3notification

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"cloud.google.com/go/pubsub/v2/apiv1/pubsubpb"
	"google.golang.org/api/option"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

const (
	googlePubSubTimeout = 30 * time.Second
	// googlePubSubRequestBytes is the most that Pub/Sub takes in one request.
	googlePubSubRequestBytes = 10_000_000
)

// googlePubSubDestination publishes each record as its own message, the
// {"Records":[...]} body a webhook gets for one event. A batch goes in one
// Publish request: the client's Publisher keeps counters that panic on 32-bit
// platforms, and a forwarder batch is well within one request's limits.
type googlePubSubDestination struct {
	target *Target
	render func(records ...*schema_pb.RecordValue) ([]byte, error)

	mu     sync.Mutex
	client *pubsub.Client
	sends  sync.WaitGroup
	closed bool
}

func newGooglePubSub(t *Target) *googlePubSubDestination {
	return &googlePubSubDestination{target: t, render: Render}
}

func (g *googlePubSubDestination) Send(ctx context.Context, records []*schema_pb.RecordValue) error {
	bodies, err := renderEach(g.render, records)
	if err != nil {
		return err
	}
	messages := make([]*pubsubpb.PubsubMessage, len(bodies))
	for i, body := range bodies {
		messages[i] = &pubsubpb.PubsubMessage{Data: body}
	}
	client, err := g.open()
	if err != nil {
		return err
	}
	defer g.sends.Done()
	ctx, cancel := context.WithTimeout(ctx, googlePubSubTimeout)
	defer cancel()
	topic := g.topicName(client)
	request := &pubsubpb.PublishRequest{Topic: topic, Messages: messages}
	if size := proto.Size(request); size > googlePubSubRequestBytes {
		return oversized(fmt.Errorf("a request of %d bytes to %s", size, topic))
	}
	if _, err := client.TopicAdminClient.Publish(ctx, request); err != nil {
		return fmt.Errorf("publish to %s: %w", topic, err)
	}
	return nil
}

// topicName is the target's topic as a full name, the way the client's
// Publisher names it: in the client's resolved project, unless it is one.
func (g *googlePubSubDestination) topicName(client *pubsub.Client) string {
	if strings.Count(g.target.Topic, "/") == 3 {
		return g.target.Topic
	}
	return fmt.Sprintf("projects/%s/topics/%s", client.Project(), g.target.Topic)
}

// open creates the client on first use, so credentials that are not there yet
// are retried like a failed send. The caller ends its send with g.sends.Done.
func (g *googlePubSubDestination) open() (*pubsub.Client, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, errDestinationClosed
	}
	if g.client == nil {
		var options []option.ClientOption
		if g.target.GoogleApplicationCredentials != "" {
			options = append(options, option.WithCredentialsFile(g.target.GoogleApplicationCredentials))
		}
		// the client outlives this send, so it does not get its context
		client, err := pubsub.NewClient(context.Background(), g.target.ProjectID, options...)
		if err != nil {
			return nil, fmt.Errorf("create google pub/sub client: %w", err)
		}
		g.client = client
	}
	g.sends.Add(1)
	return g.client, nil
}

// Close refuses later sends. The client closes in the background once the
// sends in flight end, so a stalled service does not hold up a shutdown.
func (g *googlePubSubDestination) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if client := g.client; client != nil && !g.closed {
		go func() {
			g.sends.Wait()
			if err := client.Close(); err != nil {
				glog.V(1).Infof("close google pub/sub client for %s: %v", g.topicName(client), err)
			}
		}()
	}
	g.closed = true
	return nil
}
