package pub_client

import (
	"fmt"
	"sync"
	"time"

	"github.com/rdleal/intervalst/interval"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/pb/schema_pb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
)

// how long FinishPublish or Shutdown keeps resending before giving up on unacked messages
var flushTimeout = time.Minute

type PublisherConfiguration struct {
	Topic          topic.Topic
	PartitionCount int32
	Brokers        []string
	PublisherName  string // for debugging
	RecordType     *schema_pb.RecordType
	GrpcDialOption grpc.DialOption // insecure when nil
}

type TopicPublisher struct {
	partition2Buffer *interval.SearchTree[*EachPartitionPublishJob, int32]
	grpcDialOption   grpc.DialOption
	sync.Mutex       // protects partition2Buffer, jobs, and each job's run state
	config           *PublisherConfiguration
	jobs             []*EachPartitionPublishJob
	jobEnded         chan struct{}
	lastTsNs         int64

	inputLock     sync.RWMutex // held shared while enqueueing, exclusively to close the input
	inputClosed   bool
	inputDone     chan struct{}
	stopped       chan struct{}
	stopOnce      sync.Once
	schedulerDone chan struct{}
}

func NewTopicPublisher(config *PublisherConfiguration) (tp *TopicPublisher, err error) {
	grpcDialOption := config.GrpcDialOption
	if grpcDialOption == nil {
		grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
	}
	tp = &TopicPublisher{
		partition2Buffer: interval.NewSearchTree[*EachPartitionPublishJob](func(a, b int32) int {
			return int(a - b)
		}),
		grpcDialOption: grpcDialOption,
		config:         config,
		jobEnded:       make(chan struct{}, 1),
		inputDone:      make(chan struct{}),
		stopped:        make(chan struct{}),
		schedulerDone:  make(chan struct{}),
	}

	if err = tp.doConfigureTopic(); err != nil {
		return nil, fmt.Errorf("configure topic %s: %w", config.Topic, err)
	}

	wg := sync.WaitGroup{}
	wg.Add(1)
	go tp.startSchedulerThread(&wg)
	wg.Wait()

	return
}

// Shutdown stops accepting messages and returns once every queued message is acked,
// or with an error once flushTimeout passes.
func (p *TopicPublisher) Shutdown() error {
	p.closeInput(nil)
	<-p.schedulerDone

	p.Lock()
	jobs := p.jobs
	p.Unlock()
	unacked := 0
	for _, job := range jobs {
		unacked += job.unackedCount()
	}
	if unacked > 0 {
		return fmt.Errorf("publish to %s: %d messages not acknowledged", p.config.Topic, unacked)
	}
	return nil
}

func (p *TopicPublisher) stop() {
	p.stopOnce.Do(func() { close(p.stopped) })
}
