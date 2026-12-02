package broker

import (
	"context"
	"errors"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
)

// topicTableFiles reads a topic table's files through the filers its catalog uses.
type topicTableFiles struct{ b *MessageQueueBroker }

func (f topicTableFiles) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return f.b.tableFilers.WithFilerClient(streamingMode, fn)
}
func (f topicTableFiles) AdjustedUrl(location *filer_pb.Location) string {
	return f.b.AdjustedUrl(location)
}
func (f topicTableFiles) GetDataCenter() string { return f.b.GetDataCenter() }

// readTopicConf is t's conf as the cache, unless fresh, or else topic.conf
// holds it. Reads and partition loads run under accessLock, which the
// balancer can wait on while it holds the conf lock, so this never takes the
// conf lock.
func (b *MessageQueueBroker) readTopicConf(ctx context.Context, t topic.Topic, fresh bool) (*mq_pb.ConfigureTopicResponse, error) {
	b.topicCacheMu.RLock()
	entry, found := b.topicCache[t.String()]
	b.topicCacheMu.RUnlock()
	if found && !fresh && time.Now().Before(entry.expiresAt) {
		if entry.conf == nil {
			return nil, filer_pb.ErrNotFound
		}
		return entry.conf, nil
	}
	if b.fca == nil {
		return nil, errors.New("no filer")
	}
	var conf *mq_pb.ConfigureTopicResponse
	var readErr error
	// the accessor's own error drops ErrNotFound, which tells a gone topic apart
	if err := b.fca.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		conf, _, readErr = t.ReadConfFileWithMetadata(ctx, client)
		if errors.Is(readErr, filer_pb.ErrNotFound) {
			return nil
		}
		return readErr
	}); err != nil {
		return nil, err
	}
	return conf, readErr
}

// topicTableView is the view of t's table checked no longer than maxAge
// ago, nil when t has none; a zero maxAge reads topic.conf afresh too.
func (b *MessageQueueBroker) topicTableView(ctx context.Context, t topic.Topic, maxAge time.Duration) (*topictable.View, error) {
	conf, err := b.readTopicConf(ctx, t, maxAge == 0)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if conf.Table == nil {
		return nil, nil
	}
	if b.topicTables == nil {
		return nil, errors.New("no table catalog")
	}
	b.tableViewsOnce.Do(func() {
		b.tableViews = topictable.NewTables(b.topicTables, topicTableFiles{b})
	})
	return b.tableViews.View(ctx, t, conf.Table, maxAge)
}

// partitionTable hands partition p's reads below its table's high-water mark
// to t's table, looked up on every read so a table attached later is seen.
func (b *MessageQueueBroker) partitionTable(t topic.Topic, p topic.Partition) logstore.PartitionTable {
	name := topictable.PartitionName(t, p)
	return func() (logstore.TableReader, error) {
		view, err := b.topicTableView(context.Background(), t, topictable.ViewRefresh)
		if err != nil || view == nil {
			return nil, err
		}
		return view.Partition(name), nil
	}
}
