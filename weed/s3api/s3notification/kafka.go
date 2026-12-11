package s3notification

import (
	"context"
	"errors"
	"fmt"
	"sync"

	"github.com/Shopify/sarama"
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

	// mu covers a whole send, so Close waits for one in flight
	mu       sync.Mutex
	producer sarama.SyncProducer
	closed   bool
}

func newKafka(t *Target) *kafkaDestination {
	hosts, saslTLS := append([]string(nil), t.Hosts...), t.kafkaSASLTLS()
	return &kafkaDestination{
		topic:  t.Topic,
		render: Render,
		newProducer: func() (sarama.SyncProducer, error) {
			config := sarama.NewConfig()
			config.ClientID = "seaweedfs-s3-notification"
			config.Producer.RequiredAcks = sarama.WaitForAll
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
	messages := make([]*sarama.ProducerMessage, 0, len(records))
	unrenderable := &unrenderableError{}
	for i, r := range records {
		body, err := k.render(r)
		if err != nil {
			unrenderable.indexes = append(unrenderable.indexes, i)
			unrenderable.err = err
			continue
		}
		messages = append(messages, &sarama.ProducerMessage{
			Topic: k.topic,
			// the key the record was published to its MQ topic with; a test event has no object key
			Key:   sarama.ByteEncoder(MessageKey(stringField(r, ColumnBucketName), stringField(r, ColumnObjectKey))),
			Value: sarama.ByteEncoder(body),
		})
	}
	if len(unrenderable.indexes) > 0 {
		return unrenderable
	}

	k.mu.Lock()
	defer k.mu.Unlock()
	if k.closed {
		return errDestinationClosed
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// built on first use, so a cluster that is down at startup is retried like a failed send
	if k.producer == nil {
		producer, err := k.newProducer()
		if err != nil {
			return fmt.Errorf("connect to kafka: %w", err)
		}
		k.producer = producer
	}
	if err := k.producer.SendMessages(messages); err != nil {
		return fmt.Errorf("produce to kafka topic %s: %w", k.topic, err)
	}
	return nil
}

func (k *kafkaDestination) Close() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.closed = true
	if k.producer == nil {
		return nil
	}
	err := k.producer.Close()
	k.producer = nil
	return err
}
