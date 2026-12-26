package broker

import (
	"context"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer_client"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/pub_balancer"
	"github.com/seaweedfs/seaweedfs/weed/mq/sub_coordinator"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/cluster/lock_manager"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	icebergcatalog "github.com/seaweedfs/seaweedfs/weed/s3api/iceberg"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

type MessageQueueBrokerOption struct {
	Masters            map[string]pb.ServerAddress
	FilerGroup         string
	DataCenter         string
	Rack               string
	DefaultReplication string
	MaxMB              int
	Ip                 string
	Port               int
	VolumeServerAccess string // how to access volume servers
	LogFlushInterval   int    // log buffer flush interval in seconds
}

func (option *MessageQueueBrokerOption) BrokerAddress() pb.ServerAddress {
	return pb.NewServerAddress(option.Ip, option.Port, 0)
}

// topicCacheEntry caches both topic existence and configuration
// If conf is nil, topic doesn't exist (negative cache)
// If conf is non-nil, topic exists with this configuration (positive cache)
type topicCacheEntry struct {
	conf      *mq_pb.ConfigureTopicResponse // nil = topic doesn't exist
	expiresAt time.Time
}

type MessageQueueBroker struct {
	mq_pb.UnimplementedSeaweedMessagingServer
	option            *MessageQueueBrokerOption
	grpcDialOption    grpc.DialOption
	MasterClient      *wdclient.MasterClient
	filersLock        sync.RWMutex
	filers            map[pb.ServerAddress]struct{}
	currentFiler      pb.ServerAddress
	filerCiphers      map[pb.ServerAddress]bool // whether each filer runs with -encryptVolumeData
	filerUpdates      uint64                    // filer updates seen, each dropping its filer's answer
	localTopicManager *topic.LocalTopicManager
	PubBalancer       *pub_balancer.PubBalancer
	// nil until a filer is found to hold the balancer election on
	lockAsBalancer atomic.Pointer[cluster.LiveLock]
	balancerSettle balancerSettle
	balancerRing   lockRing

	// new generations saved to topic.conf that their leaders have not taken yet
	pendingGenerations pendingGenerations
	generationsPending chan struct{}
	// ended generations whose report to the balancer is still being retried
	generationReports sync.Map

	// TODO: Add native offset management to broker
	// ASSUMPTION: BrokerOffsetManager handles all partition offset assignment
	offsetManager  *BrokerOffsetManager
	SubCoordinator *sub_coordinator.SubCoordinator
	// Removed gatewayRegistry - no longer needed
	accessLock sync.Mutex
	// stops the renewals of each stale copy's fence while its last flush lands; guarded by accessLock
	retiringFences map[*topic.LocalPartition]func()
	// orders read-modify-writes of topic.conf, all of which run on the balancer
	topicConfLock topicConfMutex
	fca           *filer_client.FilerClientAccessor
	// the Iceberg catalog of the table buckets topic tables live in, and the filers it reads
	topicTables *icebergcatalog.Server
	tableFilers icebergcatalog.FilerClient
	// views of topic tables, made on first use from topicTables
	tableViews     *topictable.Tables
	tableViewsOnce sync.Once
	// Unified topic cache for both existence and configuration
	// Caches topic config (positive: conf != nil) and non-existence (negative: conf == nil)
	// Eliminates 60% CPU overhead from repeated filer reads and JSON unmarshaling
	topicCache    map[string]*topicCacheEntry
	topicCacheMu  sync.RWMutex
	topicCacheTTL time.Duration

	// readers of sealed generations a repartition retired, by partition directory
	retiredReaders   map[string]*retiredReader
	retiredReadersMu sync.Mutex

	ctx      context.Context
	cancel   context.CancelFunc
	stopOnce sync.Once
	// cancelled shutdownFlushBudget into Stop, ending every flush still retrying
	flushCtx    context.Context
	flushCancel context.CancelFunc
}

func NewMessageBroker(option *MessageQueueBrokerOption, grpcDialOption grpc.DialOption) (mqBroker *MessageQueueBroker, err error) {

	pubBalancer := pub_balancer.NewPubBalancer()
	subCoordinator := sub_coordinator.NewSubCoordinator()
	ctx, cancel := context.WithCancel(context.Background())
	flushCtx, flushCancel := context.WithCancel(context.Background())

	mqBroker = &MessageQueueBroker{
		ctx:               ctx,
		cancel:            cancel,
		flushCtx:          flushCtx,
		flushCancel:       flushCancel,
		option:            option,
		grpcDialOption:    grpcDialOption,
		MasterClient:      wdclient.NewMasterClient(grpcDialOption, option.FilerGroup, cluster.BrokerType, option.BrokerAddress(), option.DataCenter, option.Rack, *pb.NewServiceDiscoveryFromMap(option.Masters)),
		filers:            make(map[pb.ServerAddress]struct{}),
		localTopicManager: topic.NewLocalTopicManager(),
		PubBalancer:       pubBalancer,
		SubCoordinator:    subCoordinator,
		offsetManager:     nil, // Will be initialized below
		topicCache:        make(map[string]*topicCacheEntry),
		topicCacheTTL:     30 * time.Second, // Unified cache for existence + config (eliminates 60% CPU overhead)
	}
	// Create FilerClientAccessor that adapts broker's single filer to the new multi-filer interface
	fca := &filer_client.FilerClientAccessor{
		GetGrpcDialOption: mqBroker.GetGrpcDialOption,
		TokenSource:       security.FilerAdminToken,
		GetFilers: func() []pb.ServerAddress {
			filer := mqBroker.GetFiler()
			if filer != "" {
				return []pb.ServerAddress{filer}
			}
			return []pb.ServerAddress{}
		},
	}
	mqBroker.fca = fca
	mqBroker.tableFilers = mqBroker.newTopicTableFilers()
	mqBroker.topicTables = icebergcatalog.NewServer(mqBroker.tableFilers, nil)
	subCoordinator.FilerClientAccessor = fca

	mqBroker.MasterClient.SetOnPeerUpdateFn(mqBroker.OnBrokerUpdate)
	// Subscribe before connecting: the master sends the full ring only on connect.
	mqBroker.MasterClient.SetOnLockRingUpdateFn(func(update *master_pb.LockRingUpdate) {
		servers := make([]pb.ServerAddress, 0, len(update.Servers))
		for _, s := range update.Servers {
			servers = append(servers, pb.ServerAddress(s))
		}
		mqBroker.balancerRing.set(servers, update.Version)
	})
	mqBroker.MasterClient.SetOnMasterChangeFn(func(previous, current pb.ServerAddress) {
		mqBroker.balancerRing.reset()
	})
	pubBalancer.OnPartitionChange = mqBroker.SubCoordinator.OnPartitionChange
	mqBroker.generationsPending = make(chan struct{}, 1)

	go mqBroker.MasterClient.KeepConnectedToMaster(ctx)

	// Initialize offset manager using the filer accessor
	// The filer accessor will automatically use the current filer address as it gets discovered
	// No hardcoded namespace/topic - offset storage now derives paths from actual topic information
	mqBroker.offsetManager = NewBrokerOffsetManagerWithFilerAccessor(fca)

	// Start idle partition cleanup task
	// Cleans up partitions with no publishers/subscribers after 5 minutes of idle time
	// Checks every 1 minute to avoid memory bloat from short-lived topics
	mqBroker.localTopicManager.StartIdlePartitionCleanup(
		ctx,
		1*time.Minute, // Check interval
		5*time.Minute, // Idle timeout - clean up after 5 minutes of no activity
	)
	glog.V(0).Info("Started idle partition cleanup task (check: 1m, timeout: 5m)")

	go mqBroker.joinBalancer()
	go mqBroker.loopPurgeRetention()
	go mqBroker.loopRepairAssignments()

	return mqBroker, nil
}

// joinBalancer waits for a filer, then runs for balancer and keeps this
// broker connected to whichever broker holds the role.
func (b *MessageQueueBroker) joinBalancer() {
	existingNodes, listErr := cluster.ListExistingPeerUpdates(b.ctx, b.MasterClient.GetMaster(b.ctx), b.grpcDialOption, b.option.FilerGroup, cluster.FilerType)
	if listErr != nil {
		glog.Warningf("broker failed to list existing peers: %v", listErr)
	}
	for _, newNode := range existingNodes {
		b.OnBrokerUpdate(newNode, time.Now())
	}

	filer := b.GetFiler()
	for filer == "" {
		select {
		case <-b.ctx.Done():
			return
		case <-time.After(237 * time.Millisecond):
		}
		filer = b.GetFiler()
	}
	self := b.option.BrokerAddress()
	glog.V(0).Infof("broker %s found filer %s", self, filer)

	newBrokerBalancerCh := make(chan string, 1)
	lockClient := cluster.NewLockClient(b.grpcDialOption, filer)
	lockClient.TokenSource = security.FilerAdminToken
	b.balancerRing.attach(lockClient)
	lock := lockClient.StartLongLivedLock(pub_balancer.LockBrokerBalancer, string(self), func(newLockOwner string) {
		glog.V(0).Infof("broker %s found balancer %s", self, newLockOwner)
		select {
		case newBrokerBalancerCh <- newLockOwner:
		case <-b.ctx.Done():
		}
	}, lock_manager.LiveLockTTL)
	b.lockAsBalancer.Store(lock)
	if b.ctx.Err() != nil {
		// Stop may have run before the lock was published
		if lock := b.lockAsBalancer.Swap(nil); lock != nil {
			lock.Stop()
		}
		return
	}
	b.KeepConnectedToBrokerBalancer(newBrokerBalancerCh)
}

// Stop releases the balancer role and flushes every partition this broker holds.
func (b *MessageQueueBroker) Stop() {
	b.stopOnce.Do(func() {
		b.cancel()
		time.AfterFunc(shutdownFlushBudget, b.flushCancel)
		if lock := b.lockAsBalancer.Swap(nil); lock != nil {
			if err := lock.Stop(); err != nil {
				glog.Warningf("release broker balancer lock: %v", err)
			}
		}
		b.localTopicManager.Shutdown()
	})
}

func (b *MessageQueueBroker) OnBrokerUpdate(update *master_pb.ClusterNodeUpdate, startFrom time.Time) {
	if update.NodeType != cluster.FilerType {
		return
	}

	address := pb.ServerAddress(update.Address)
	b.filersLock.Lock()
	defer b.filersLock.Unlock()
	delete(b.filerCiphers, address)
	b.filerUpdates++
	if update.IsAdd {
		b.filers[address] = struct{}{}
		if b.currentFiler == "" {
			b.currentFiler = address
			glog.V(0).Infof("broker discovered filer %s", address)
		}
	} else {
		delete(b.filers, address)
		if b.currentFiler == address {
			for filer := range b.filers {
				b.currentFiler = filer
				glog.V(0).Infof("broker switched to filer %s", filer)
				break
			}
		}
	}

}

func (b *MessageQueueBroker) GetGrpcDialOption() grpc.DialOption {
	return b.grpcDialOption
}

func (b *MessageQueueBroker) GetFiler() pb.ServerAddress {
	b.filersLock.RLock()
	defer b.filersLock.RUnlock()
	return b.currentFiler
}

func (b *MessageQueueBroker) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcFilerClient(streamingMode, 0, b.GetFiler(), b.grpcDialOption, security.FilerAdminToken, fn)

}

func (b *MessageQueueBroker) AdjustedUrl(location *filer_pb.Location) string {

	return location.Url

}

func (b *MessageQueueBroker) GetDataCenter() string {

	return ""

}

// chunkLocator finds log chunks in the volume map the master keeps this broker
// current on, as a filer does, and asks the filer without a master client.
func (b *MessageQueueBroker) chunkLocator() filer.LogChunkLocator {
	if b.MasterClient == nil {
		return filer.NewFilerChunkLocator(b)
	}
	return b.MasterClient
}

func (b *MessageQueueBroker) withBrokerClient(streamingMode bool, server pb.ServerAddress, fn func(client mq_pb.SeaweedMessagingClient) error) error {

	return pb.WithBrokerGrpcClient(streamingMode, server.String(), b.grpcDialOption, func(client mq_pb.SeaweedMessagingClient) error {
		return fn(client)
	})

}
