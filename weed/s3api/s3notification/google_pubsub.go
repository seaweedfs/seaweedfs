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

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

const googlePubSubTimeout = 30 * time.Second

// googlePubSubDestination publishes each record as its own message, the
// {"Records":[...]} body a webhook gets for one event. A batch goes in one
// Publish request: the client's Publisher keeps counters that panic on 32-bit
// platforms, and a forwarder batch is well within one request's limits.
type googlePubSubDestination struct {
	target *Target
	topic  string
	render func(records ...*schema_pb.RecordValue) ([]byte, error)

	mu     sync.Mutex
	client *pubsub.Client
	sends  sync.WaitGroup
	closed bool
}

func newGooglePubSub(t *Target) *googlePubSubDestination {
	topic := t.Topic
	// a full topic name is taken as is, as the client's Publisher does
	if strings.Count(topic, "/") != 3 {
		topic = fmt.Sprintf("projects/%s/topics/%s", t.ProjectID, topic)
	}
	return &googlePubSubDestination{target: t, topic: topic, render: Render}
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
	if _, err := client.TopicAdminClient.Publish(ctx, &pubsubpb.PublishRequest{Topic: g.topic, Messages: messages}); err != nil {
		return fmt.Errorf("publish to %s: %w", g.topic, err)
	}
	return nil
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
				glog.V(1).Infof("close google pub/sub client for %s: %v", g.topic, err)
			}
		}()
	}
	g.closed = true
	return nil
}
