package kafka

import (
	"fmt"

	"github.com/IBM/sarama"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/notification"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func init() {
	notification.MessageQueues = append(notification.MessageQueues, &KafkaQueue{})
}

// MaxMessageBytes keeps a batch below the 1000012 bytes that brokers before
// Kafka 2.5 accept by default. Sarama fills batches up to 1 MiB.
const MaxMessageBytes = 1000000

type KafkaQueue struct {
	topic    string
	producer sarama.AsyncProducer
	filter   *notification.EventFilter
}

func (k *KafkaQueue) GetName() string {
	return "kafka"
}

func (k *KafkaQueue) Initialize(configuration util.Configuration, prefix string) (err error) {
	glog.V(0).Infof("filer.notification.kafka.hosts: %v\n", configuration.GetStringSlice(prefix+"hosts"))
	glog.V(0).Infof("filer.notification.kafka.topic: %v\n", configuration.GetString(prefix+"topic"))
	glog.V(0).Infof("filer.notification.kafka.event_types: %v\n", configuration.GetStringSlice(prefix+"event_types"))
	glog.V(0).Infof("filer.notification.kafka.path_prefixes: %v\n", configuration.GetStringSlice(prefix+"path_prefixes"))
	k.filter = notification.LoadEventFilter(configuration, prefix)
	return k.initialize(
		configuration.GetStringSlice(prefix+"hosts"),
		configuration.GetString(prefix+"topic"),
		SASLTLSConfig{
			SASLEnabled:           configuration.GetBool(prefix + "sasl_enabled"),
			SASLMechanism:         configuration.GetString(prefix + "sasl_mechanism"),
			SASLUsername:          configuration.GetString(prefix + "sasl_username"),
			SASLPassword:          configuration.GetString(prefix + "sasl_password"),
			TLSEnabled:            configuration.GetBool(prefix + "tls_enabled"),
			TLSCACert:             configuration.GetString(prefix + "tls_ca_cert"),
			TLSClientCert:         configuration.GetString(prefix + "tls_client_cert"),
			TLSClientKey:          configuration.GetString(prefix + "tls_client_key"),
			TLSInsecureSkipVerify: configuration.GetBool(prefix + "tls_insecure_skip_verify"),
		},
	)
}

func (k *KafkaQueue) initialize(hosts []string, topic string, saslTLS SASLTLSConfig) (err error) {
	config := sarama.NewConfig()
	config.Producer.RequiredAcks = sarama.WaitForLocal
	config.Producer.MaxMessageBytes = MaxMessageBytes
	config.Producer.Partitioner = sarama.NewHashPartitioner
	config.Producer.Return.Successes = true
	config.Producer.Return.Errors = true
	if err = ConfigureSASLTLS(config, saslTLS); err != nil {
		return fmt.Errorf("kafka producer security configuration: %w", err)
	}
	k.producer, err = sarama.NewAsyncProducer(hosts, config)
	if err != nil {
		return err
	}
	k.topic = topic
	go k.handleSuccess()
	go k.handleError()
	return nil
}

func (k *KafkaQueue) SendMessage(key string, message proto.Message) (err error) {
	if !k.filter.ShouldPublish(key, message) {
		return nil
	}

	bytes, err := proto.Marshal(message)
	if err != nil {
		return
	}

	msg := &sarama.ProducerMessage{
		Topic: k.topic,
		Key:   sarama.StringEncoder(key),
		Value: sarama.ByteEncoder(bytes),
	}

	k.producer.Input() <- msg

	return nil
}

func (k *KafkaQueue) handleSuccess() {
	for {
		pm := <-k.producer.Successes()
		if pm != nil {
			glog.V(3).Infof("producer message success, partition:%d offset:%d key:%v", pm.Partition, pm.Offset, pm.Key)
		}
	}
}

func (k *KafkaQueue) handleError() {
	for {
		err := <-k.producer.Errors()
		if err != nil {
			glog.Errorf("producer message error, partition:%d offset:%d key:%v value:%s error(%v) topic:%s", err.Msg.Partition, err.Msg.Offset, err.Msg.Key, err.Msg.Value, err.Err, k.topic)
		}
	}
}
