package pub_client

import (
	"bytes"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/golang/protobuf/proto"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

var errPublisherClosed = errors.New("publisher is closed")

// Publish queues the message and returns a channel closed once the broker acks
// it. A message still unacked when the publisher shuts down never closes it.
func (p *TopicPublisher) Publish(key, value []byte) (acked <-chan struct{}, err error) {
	if p.config.RecordType != nil {
		return nil, fmt.Errorf("record type is set, use PublishRecord instead")
	}
	return p.doPublish(key, value)
}

// doPublish blocks while the partition already holds maxBufferedMessages queued or unacked messages.
// The returned channel is closed once the broker acks the message.
func (p *TopicPublisher) doPublish(key, value []byte) (<-chan struct{}, error) {
	hashKey := util.HashToInt32(key) % pub_balancer.MaxPartitionCount
	if hashKey < 0 {
		hashKey = -hashKey
	}
	p.Lock()
	job, found := p.partition2Buffer.Floor(hashKey+1, hashKey+1)
	p.Unlock()
	if !found {
		return nil, fmt.Errorf("no input buffer found for key %d", hashKey)
	}

	select {
	case job.slots <- struct{}{}:
	case <-p.inputDone:
		return nil, errPublisherClosed
	}

	p.inputLock.RLock()
	defer p.inputLock.RUnlock()
	if p.inputClosed {
		<-job.slots
		return nil, errPublisherClosed
	}
	// the in-flight list matches acks by TsNs, so a partition's queue must be in TsNs order
	job.enqueueLock.Lock()
	job.accepted.Add(1)
	data := &mq_pb.DataMessage{
		// The caller may reuse its buffers while this message awaits a retry.
		Key:   bytes.Clone(key),
		Value: bytes.Clone(value),
		TsNs:  p.nextTsNs(),
	}
	acked := make(chan struct{})
	job.addWaiter(data.TsNs, acked)
	job.inputQueue <- data
	job.enqueueLock.Unlock()
	return acked, nil
}

func (p *TopicPublisher) nextTsNs() int64 {
	for {
		last := atomic.LoadInt64(&p.lastTsNs)
		tsNs := time.Now().UnixNano()
		if tsNs <= last {
			tsNs = last + 1
		}
		if atomic.CompareAndSwapInt64(&p.lastTsNs, last, tsNs) {
			return tsNs
		}
	}
}

// PublishRecord is Publish for a topic with a record type.
func (p *TopicPublisher) PublishRecord(key []byte, recordValue *schema_pb.RecordValue) (acked <-chan struct{}, err error) {
	value, err := proto.Marshal(recordValue)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal record value: %w", err)
	}
	return p.doPublish(key, value)
}

// FinishPublish sends the close marker to every partition and stops accepting messages.
// Queued messages are still delivered in the background; Shutdown waits for them.
func (p *TopicPublisher) FinishPublish() error {
	p.closeInput(&mq_pb.ControlMessage{
		IsClose:       true,
		PublisherName: p.config.PublisherName,
	})
	return nil
}

func (p *TopicPublisher) closeInput(ctrl *mq_pb.ControlMessage) {
	p.inputLock.Lock()
	defer p.inputLock.Unlock()
	if p.inputClosed {
		return
	}
	p.inputClosed = true
	close(p.inputDone)

	p.Lock()
	jobs := p.jobs
	p.Unlock()
	for _, job := range jobs {
		if ctrl != nil {
			// the queue keeps one spare slot for this marker
			job.inputQueue <- &mq_pb.DataMessage{
				TsNs: p.nextTsNs(),
				Ctrl: ctrl,
			}
		}
		close(job.inputQueue)
	}
	time.AfterFunc(flushTimeout, p.stop)
}
