package s3notification

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/IBM/sarama"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/notification/kafka"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
)

var errDestinationClosed = errors.New("destination closed")

// kafkaDestination produces each record as its own message, the
// {"Records":[...]} body a webhook gets for one event, keyed by bucket/key so
// an object's events land in one Kafka partition in order.
type kafkaDestination struct {
	topic       string
	render      func(records ...*schema_pb.RecordValue) ([]byte, error)
	newProducer func() (sarama.SyncProducer, error)

	// turn is held for a whole produce, so produces never overlap and the
	// producer is closed only between them
	turn     chan struct{}
	mu       sync.Mutex
	producer sarama.SyncProducer
	closed   bool
}

func newKafka(t *Target) *kafkaDestination {
	hosts, saslTLS := append([]string(nil), t.Hosts...), t.kafkaSASLTLS()
	return &kafkaDestination{
		topic:  t.Topic,
		render: Render,
		turn:   make(chan struct{}, 1),
		newProducer: func() (sarama.SyncProducer, error) {
			config := sarama.NewConfig()
			config.ClientID = "seaweedfs-s3-notification"
			config.Producer.RequiredAcks = sarama.WaitForAll
			config.Producer.MaxMessageBytes = kafka.MaxMessageBytes
			config.Producer.Partitioner = sarama.NewHashPartitioner
			config.Producer.Return.Successes = true
			config.Producer.Return.Errors = true
			// one request in flight, so the client's own retries keep an object's events in order
			config.Net.MaxOpenRequests = 1
			if err := kafka.ConfigureSASLTLS(config, saslTLS); err != nil {
				return nil, err
			}
			return sarama.NewSyncProducer(hosts, config)
		},
	}
}

func (k *kafkaDestination) Send(ctx context.Context, records []*schema_pb.RecordValue) error {
	bodies, err := renderEach(k.render, records)
	if err != nil {
		return err
	}
	messages := make([]*sarama.ProducerMessage, len(records))
	for i, r := range records {
		messages[i] = &sarama.ProducerMessage{
			Topic: k.topic,
			// the key the record was published to its MQ topic with; a test event has no object key
			Key:   sarama.ByteEncoder(MessageKey(stringField(r, ColumnBucketName), stringField(r, ColumnObjectKey))),
			Value: sarama.ByteEncoder(bodies[i]),
		}
	}

	select {
	case k.turn <- struct{}{}:
	case <-ctx.Done():
		return ctx.Err()
	}
	k.mu.Lock()
	closed, producer := k.closed, k.producer
	k.mu.Unlock()
	if closed {
		k.endTurn()
		return errDestinationClosed
	}
	if err := ctx.Err(); err != nil {
		k.endTurn()
		return err
	}
	done := make(chan error, 1)
	go func() {
		err := k.produce(producer, messages)
		k.endTurn()
		done <- err
	}()
	select {
	case err := <-done:
		return err
	case <-ctx.Done():
		// a sarama send cannot be called off; it keeps the turn until it ends
		return ctx.Err()
	}
}

func (k *kafkaDestination) produce(producer sarama.SyncProducer, messages []*sarama.ProducerMessage) error {
	// built on first use, so a cluster that is down at startup is retried like a failed send
	if producer == nil {
		var err error
		if producer, err = k.newProducer(); err != nil {
			return fmt.Errorf("connect to kafka: %w", err)
		}
		k.mu.Lock()
		k.producer = producer
		k.mu.Unlock()
	}
	if err := producer.SendMessages(messages); err != nil {
		var failed sarama.ProducerErrors
		errors.As(err, &failed)
		for _, f := range failed {
			var overClientLimit sarama.ConfigurationError // what sarama returns for a message over MaxMessageBytes
			switch {
			case errors.As(f.Err, &overClientLimit), errors.Is(f.Err, sarama.ErrMessageSizeTooLarge), errors.Is(f.Err, sarama.ErrMessageSetSizeTooLarge):
				return oversized(fmt.Errorf("produce to kafka topic %s: %w", k.topic, f.Err))
			case errors.Is(f.Err, sarama.ErrInvalidRecord):
				return refused(fmt.Errorf("produce to kafka topic %s: %w", k.topic, f.Err))
			}
		}
		return fmt.Errorf("produce to kafka topic %s: %w", k.topic, err)
	}
	return nil
}

// endTurn gives the turn back, closing the producer first once Close ran.
func (k *kafkaDestination) endTurn() {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		k.closeProducer()
	}
	<-k.turn
}

// Close refuses later sends and closes the producer, or leaves that to a send
// in flight as it ends, so a stalled broker does not hold up a shutdown.
func (k *kafkaDestination) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.closed = true
	select {
	case k.turn <- struct{}{}:
		k.closeProducer()
		<-k.turn
	default:
	}
	return nil
}

// closeProducer runs under mu and the turn. It closes in the background,
// since a sarama close waits out a metadata refresh in flight.
func (k *kafkaDestination) closeProducer() {
	producer := k.producer
	if producer == nil {
		return
	}
	k.producer = nil
	go func() {
		if err := producer.Close(); err != nil {
			glog.V(1).Infof("close kafka producer for topic %s: %v", k.topic, err)
		}
	}()
}
