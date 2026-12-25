package s3notification

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"cloud.google.com/go/pubsub/v2"
	"google.golang.org/api/option"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

const googlePubSubTimeout = 30 * time.Second

// googlePubSubDestination publishes each record as its own message, the
// {"Records":[...]} body a webhook gets for one event.
type googlePubSubDestination struct {
	target *Target
	render func(records ...*schema_pb.RecordValue) ([]byte, error)

	mu        sync.Mutex
	client    *pubsub.Client
	publisher *pubsub.Publisher
	closed    bool
}

func newGooglePubSub(t *Target) *googlePubSubDestination {
	return &googlePubSubDestination{target: t, render: Render}
}

func (g *googlePubSubDestination) Send(ctx context.Context, records []*schema_pb.RecordValue) error {
	bodies, err := renderEach(g.render, records)
	if err != nil {
		return err
	}
	publisher, err := g.open()
	if err != nil {
		return err
	}
	results := make([]*pubsub.PublishResult, len(bodies))
	for i, body := range bodies {
		results[i] = publisher.Publish(ctx, &pubsub.Message{Data: body})
	}
	for _, result := range results {
		if _, err := result.Get(ctx); errors.Is(err, pubsub.ErrPublisherStopped) {
			return errDestinationClosed
		} else if err != nil {
			return fmt.Errorf("publish to %s: %w", publisher, err)
		}
	}
	return nil
}

// open creates the client on first use, so credentials that are not there yet
// are retried like a failed send.
func (g *googlePubSubDestination) open() (*pubsub.Publisher, error) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.closed {
		return nil, errDestinationClosed
	}
	if g.publisher != nil {
		return g.publisher, nil
	}
	var options []option.ClientOption
	if g.target.GoogleApplicationCredentials != "" {
		options = append(options, option.WithCredentialsFile(g.target.GoogleApplicationCredentials))
	}
	// the client outlives this send, so it does not get its context
	client, err := pubsub.NewClient(context.Background(), g.target.ProjectID, options...)
	if err != nil {
		return nil, fmt.Errorf("create google pub/sub client: %w", err)
	}
	g.client, g.publisher = client, client.Publisher(g.target.Topic)
	g.publisher.PublishSettings.Timeout = googlePubSubTimeout
	return g.publisher, nil
}

// Close refuses later sends. The client stops in the background, since it waits
// for a publish in flight, so a stalled service does not hold up a shutdown.
func (g *googlePubSubDestination) Close() error {
	g.mu.Lock()
	defer g.mu.Unlock()
	if client, publisher := g.client, g.publisher; client != nil && !g.closed {
		go func() {
			publisher.Stop()
			if err := client.Close(); err != nil {
				glog.V(1).Infof("close google pub/sub client for %s: %v", publisher, err)
			}
		}()
	}
	g.closed = true
	return nil
}
