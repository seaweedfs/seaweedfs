package broker

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// retentionPurgeInterval is how often a leader purges its partitions' files past retention.
const retentionPurgeInterval = 5 * time.Minute

// loopPurgeRetention purges the partitions this broker leads past their topic's retention.
func (b *MessageQueueBroker) loopPurgeRetention() {
	ticker := time.NewTicker(retentionPurgeInterval)
	defer ticker.Stop()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-ticker.C:
			b.purgeTopicsPastRetention(b.ctx)
			b.purgeTableCoveredLogs(b.ctx)
			if b.isLockOwner() {
				b.loadPartitionsPastRetention(b.ctx)
				b.sealOrphanedPartitions(b.ctx)
			}
		}
	}
}

// loadPartitionsPastRetention hands each partition holding files past its topic's
// retention to its leader, whose load purges them under its fence, since the
// periodic purge only visits partitions that happen to be loaded.
func (b *MessageQueueBroker) loadPartitionsPastRetention(ctx context.Context) {
	// what could not be listed is tried again on the next pass
	topics, err := b.listStoredTopics(ctx)
	if err != nil {
		glog.Warningf("list topics to purge: %v", err)
	}
	for _, t := range topics {
		conf, err := b.getTopicConfFromCache(ctx, t)
		if err != nil {
			continue
		}
		retention := topicRetention(conf)
		if retention <= 0 {
			continue
		}
		var expired []*mq_pb.BrokerPartitionAssignment
		for _, assignment := range conf.BrokerPartitionAssignments {
			if assignment.LeaderBroker == "" {
				continue
			}
			groups, _, err := b.expiredLogFiles(ctx, t, topic.FromPbPartition(assignment.Partition), time.Now().Add(-retention))
			if err != nil {
				glog.Warningf("list %s %v past retention: %v", t, assignment.Partition, err)
				continue
			}
			if len(groups) > 0 {
				expired = append(expired, proto.Clone(assignment).(*mq_pb.BrokerPartitionAssignment))
			}
		}
		if len(expired) > 0 {
			// a leader that stops answering must not hold up the other topics or the next pass
			assignCtx, cancel := context.WithTimeout(ctx, generationPassTimeout)
			b.assignTopicPartitionsToBrokers(assignCtx, t.ToPbTopic(), expired, true)
			cancel()
		}
		b.purgeRetiredPartitions(ctx, t, conf, time.Now().Add(-retention))
	}
}

// purgeRetiredPartitions purges the sealed ranges a repartition retired, which
// have no leader to load them. As for a live partition the newest file stays,
// so the range keeps its high-water mark and a read below its log start is out
// of range.
func (b *MessageQueueBroker) purgeRetiredPartitions(ctx context.Context, t topic.Topic, conf *mq_pb.ConfigureTopicResponse, cutoff time.Time) {
	// a filer that stops answering must not hold up the other topics or the next pass
	ctx, cancel := context.WithTimeout(ctx, generationPassTimeout)
	defer cancel()
	retired, err := b.listRetiredPartitions(ctx, t, conf)
	if err != nil {
		glog.Warningf("list retired partitions of %s to purge: %v", t, err)
		return
	}
	for _, r := range retired {
		partition := topic.FromPbPartition(r.Partition)
		if err := b.purgeRetiredPartition(ctx, t, partition, cutoff); err != nil {
			glog.Warningf("purge retired %s %s past retention: %v", t, partition, err)
		}
	}
}

func (b *MessageQueueBroker) purgeRetiredPartition(ctx context.Context, t topic.Topic, partition topic.Partition, cutoff time.Time) error {
	fencePath := topic.PartitionFencePath(t, partition)
	fence, _, _, err := filer_pb.GetEntry(ctx, b, util.FullPath(fencePath))
	if err != nil {
		return err
	}
	if fence == nil || !fenceSealed(fence) {
		return nil
	}
	groups, _, err := b.expiredLogFiles(ctx, t, partition, cutoff)
	if err != nil || len(groups) == 0 {
		return err
	}
	guard, err := b.guardTableDeletes(ctx, t, partition)
	if err != nil {
		return err
	}
	defer guard.release()
	partitionDir := topic.PartitionDir(t, partition)
	for _, group := range groups {
		if covered, err := guard.covers(group.last, group.tabled); err != nil || !covered {
			return err
		}
		mutations := make([]*filer_pb.ObjectMutation, 0, len(group.names))
		for _, name := range group.names {
			mutations = append(mutations, &filer_pb.ObjectMutation{
				Type:         filer_pb.ObjectMutation_DELETE,
				Directory:    partitionDir,
				Name:         name,
				IsDeleteData: true,
			})
		}
		// the sealed fence must stay as read, so nothing reopened the range meanwhile
		if err := b.fencedTransaction(ctx, fencePath, currentFenceCondition(fence), uuid.NewString(), mutations...); err != nil {
			return fmt.Errorf("delete %s/%v: %w", partitionDir, group.names, err)
		}
		glog.V(1).Infof("purged retired %s/%v past retention", partitionDir, group.names)
	}
	b.retiredReadersMu.Lock()
	delete(b.retiredReaders, partitionDir)
	b.retiredReadersMu.Unlock()
	return nil
}

func (b *MessageQueueBroker) purgeTopicsPastRetention(ctx context.Context) {
	for _, t := range b.localTopicManager.ListTopicsInMemory() {
		conf, err := b.getTopicConfFromCache(ctx, t)
		if err != nil {
			continue
		}
		if topicRetention(conf) <= 0 {
			continue
		}
		for _, assignment := range conf.BrokerPartitionAssignments {
			b.purgePastRetention(ctx, t, conf, b.localTopicManager.GetLocalPartition(t, topic.FromPbPartition(assignment.Partition)))
		}
	}
}

// purgeLoadedPartition purges a partition its leader has just loaded, so a topic
// too cold to stay loaded until the next purge still loses its expired files.
func (b *MessageQueueBroker) purgeLoadedPartition(t topic.Topic, p *topic.LocalPartition) {
	ctx := context.Background()
	if b.ctx != nil {
		ctx = b.ctx
	}
	if err := b.deleteTableCoveredLogs(ctx, t, p, time.Now()); err != nil {
		glog.Warningf("delete %s %s log files its table holds: %v", t, p.Partition, err)
	}
	conf, err := b.getTopicConfFromCache(ctx, t)
	if err != nil {
		return
	}
	b.purgePastRetention(ctx, t, conf, p)
}

// purgeTableCoveredLogs deletes, in every partition this broker leads, the
// log files its topic's table holds, which a writer that crashed after its
// commit left behind.
func (b *MessageQueueBroker) purgeTableCoveredLogs(ctx context.Context) {
	for _, t := range b.localTopicManager.ListTopicsInMemory() {
		conf, err := b.getTopicConfFromCache(ctx, t)
		if err != nil || conf.Table == nil {
			continue
		}
		for _, assignment := range conf.BrokerPartitionAssignments {
			p := b.localTopicManager.GetLocalPartition(t, topic.FromPbPartition(assignment.Partition))
			if p == nil {
				continue
			}
			if err := b.deleteTableCoveredLogs(ctx, t, p, time.Now()); err != nil {
				glog.Warningf("delete %s %s log files its table holds: %v", t, p.Partition, err)
			}
		}
	}
}

// deleteTableCoveredLogs deletes p's log files below the offsets of its
// table's snapshot LogDeleteGrace older than now, each under p's fence like a
// purge and under guardTableDeletes.
func (b *MessageQueueBroker) deleteTableCoveredLogs(ctx context.Context, t topic.Topic, p *topic.LocalPartition, now time.Time) error {
	fence := p.Fence
	if fence == nil || fence.IsLost() {
		return nil
	}
	view, err := b.topicTableView(ctx, t, 0)
	if err != nil || view == nil {
		return err
	}
	mark, err := view.DeletableMark(topictable.PartitionName(t, p.Partition), now)
	if err != nil || mark <= 0 {
		return err
	}
	var covered []*filer_pb.Entry
	if err := b.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		covered, err = topictable.CoveredLogFiles(ctx, client, t, p.Partition, mark)
		return err
	}); err != nil || len(covered) == 0 {
		return err
	}
	guard, err := b.guardTableDeletesAt(ctx, t, p.Partition, now)
	if err != nil {
		return err
	}
	defer guard.release()
	partitionDir := topic.PartitionDir(t, p.Partition)
	for _, file := range covered {
		_, last, ok := logstore.LogFileOffsets(file)
		if !ok {
			return nil
		}
		if held, err := guard.covers(last, true); err != nil || !held {
			return err
		}
		mutation := &filer_pb.ObjectMutation{Type: filer_pb.ObjectMutation_DELETE, Directory: partitionDir, Name: file.Name, IsDeleteData: true}
		if err := b.fencedTransaction(ctx, fence.Path, fenceTokenCondition(fence.Token()), uuid.NewString(), mutation); err != nil {
			if errors.Is(err, errFenceLost) {
				fence.MarkLost()
			}
			return fmt.Errorf("delete %s/%s: %w", partitionDir, file.Name, err)
		}
		glog.V(1).Infof("deleted %s/%s below its table's offset", partitionDir, file.Name)
	}
	return nil
}

// deletableNow is the clock a delete measures LogDeleteGrace by.
var deletableNow = time.Now

// tableDeletes guards deleting a table-backed topic's log files: it holds the
// table writer's lock, so the topic cannot leave the table meanwhile, and
// before each delete reads topic.conf and the table afresh, as a rollback can
// lower the offset the table holds a partition below. nil, for a topic
// without a table, guards nothing.
type tableDeletes struct {
	unlock func()
	mark   func() (int64, error)
}

// guardTableDeletes is tableDeletes for partition of t by deletableNow.
func (b *MessageQueueBroker) guardTableDeletes(ctx context.Context, t topic.Topic, partition topic.Partition) (*tableDeletes, error) {
	return b.guardTableDeletesAt(ctx, t, partition, deletableNow())
}

// guardTableDeletesAt is guardTableDeletes measuring the grace from now.
func (b *MessageQueueBroker) guardTableDeletesAt(ctx context.Context, t topic.Topic, partition topic.Partition, now time.Time) (*tableDeletes, error) {
	view, err := b.topicTableView(ctx, t, 0)
	if err != nil || view == nil {
		return nil, err
	}
	held, unlock, err := b.lockTopicTable(ctx, t)
	if err != nil {
		return nil, err
	}
	name := topictable.PartitionName(t, partition)
	return &tableDeletes{unlock: unlock, mark: func() (int64, error) {
		if !held() {
			return 0, fmt.Errorf("lost lock %s", topictable.LockKey(t))
		}
		view, err := b.topicTableView(ctx, t, 0)
		if err != nil || view == nil {
			// a topic that left its table holds nothing below a mark
			return 0, err
		}
		return view.DeletableMark(name, now)
	}}, nil
}

// covers reports whether the table holds every offset up to last now. With
// no table now, files chosen by its rules are kept and others are not its.
func (g *tableDeletes) covers(last int64, tabled bool) (bool, error) {
	if g == nil {
		return !tabled, nil
	}
	mark, err := g.mark()
	return err == nil && last < mark, err
}

func (g *tableDeletes) release() {
	if g != nil {
		g.unlock()
	}
}

// purgePastRetention purges p, a partition this broker leads, past its topic's retention.
func (b *MessageQueueBroker) purgePastRetention(ctx context.Context, t topic.Topic, conf *mq_pb.ConfigureTopicResponse, p *topic.LocalPartition) {
	retention := topicRetention(conf)
	if retention <= 0 || p == nil || p.Fence == nil {
		return
	}
	if err := b.purgeExpiredLogFiles(ctx, t, p, time.Now().Add(-retention)); err != nil {
		glog.Warningf("purge %s %s past retention %v: %v", t, p.Partition, retention, err)
	}
}

// topicRetention is how long the topic keeps its messages; 0 keeps them forever.
func topicRetention(conf *mq_pb.ConfigureTopicResponse) time.Duration {
	if r := conf.GetRetention(); r.GetEnabled() && r.GetRetentionSeconds() > 0 {
		return time.Duration(r.GetRetentionSeconds()) * time.Second
	}
	return 0
}

// purgeExpiredLogFiles deletes the oldest run of files whose newest message is older
// than cutoff, keeping the file with the highest offset, which later loads continue
// from. Each delete requires the fence, so a deposed leader deletes nothing.
func (b *MessageQueueBroker) purgeExpiredLogFiles(ctx context.Context, t topic.Topic, p *topic.LocalPartition, cutoff time.Time) error {
	fence := p.Fence
	if fence == nil || fence.IsLost() {
		return fmt.Errorf("%s %s: %w", t, p.Partition, errFenceLost)
	}
	groups, earliestOffset, err := b.expiredLogFiles(ctx, t, p.Partition, cutoff)
	if err != nil || len(groups) == 0 {
		return err
	}
	if earliestOffset, _, err = b.tieredOffsetBounds(ctx, t, p.Partition, earliestOffset, 0); err != nil {
		return err
	}

	guard, err := b.guardTableDeletes(ctx, t, p.Partition)
	if err != nil {
		return err
	}
	defer guard.release()

	// raised first, so no read is answered from a file purged under it
	p.LogBuffer.SetLogStartOffset(earliestOffset)

	partitionDir := topic.PartitionDir(t, p.Partition)
	for _, group := range groups {
		if covered, err := guard.covers(group.last, group.tabled); err != nil || !covered {
			return err
		}
		mutations := make([]*filer_pb.ObjectMutation, 0, len(group.names))
		for _, name := range group.names {
			mutations = append(mutations, &filer_pb.ObjectMutation{
				Type:         filer_pb.ObjectMutation_DELETE,
				Directory:    partitionDir,
				Name:         name,
				IsDeleteData: true,
			})
		}
		if err := b.fencedTransaction(ctx, fence.Path, fenceTokenCondition(fence.Token()), uuid.NewString(), mutations...); err != nil {
			if errors.Is(err, errFenceLost) {
				fence.MarkLost()
			}
			return fmt.Errorf("delete %s/%v: %w", partitionDir, group.names, err)
		}
		glog.V(1).Infof("purged %s/%v past retention", partitionDir, group.names)
	}
	return nil
}

// expiredLogFiles lists the groups of the partition's files a purge at cutoff deletes,
// each deleted together, and the earliest offset the files left behind hold.
// expiredGroup is files a purge deletes together, and the last offset they hold.
type expiredGroup struct {
	names []string
	last  int64
	// chosen by the table's rules too, so a topic that left the table since keeps it
	tabled bool
}

func (b *MessageQueueBroker) expiredLogFiles(ctx context.Context, t topic.Topic, partition topic.Partition, cutoff time.Time) (out []expiredGroup, earliestOffset int64, err error) {
	var groups [][]string
	partitionDir := topic.PartitionDir(t, partition)

	var files []*filer_pb.Entry
	err = b.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		return filer_pb.SeaweedList(ctx, client, partitionDir, "", func(entry *filer_pb.Entry, isLast bool) error {
			if !entry.IsDirectory {
				files = append(files, entry)
			}
			return nil
		}, "", false, math.MaxInt32)
	})
	if err != nil {
		return nil, 0, err
	}
	sort.Slice(files, func(i, j int) bool { return files[i].Name < files[j].Name })

	newest := ""
	newestOffset := int64(-1)
	present := make(map[string]bool, len(files))
	var data []*filer_pb.Entry
	for _, entry := range files {
		if !isPartitionDataFile(entry.Name) {
			continue
		}
		present[entry.Name] = true
		data = append(data, entry)
		if offset := extendedInt64(entry.Extended, mq.ExtendedAttrOffsetMax, -1); offset >= newestOffset {
			newest, newestOffset = entry.Name, offset
		}
	}

	// names need not sort in offset order, so walk the files by their first offset
	firstOffset := make(map[string]int64, len(data))
	for _, entry := range data {
		firstOffset[entry.Name] = extendedInt64(entry.Extended, mq.ExtendedAttrOffsetMin, -1)
	}
	for _, entry := range data {
		if firstOffset[entry.Name] >= 0 {
			continue
		}
		// a parquet file that records no range starts where its first source does
		for _, source := range parquetSources(entry) {
			if offset, found := firstOffset[source]; found && offset >= 0 && (firstOffset[entry.Name] < 0 || offset < firstOffset[entry.Name]) {
				firstOffset[entry.Name] = offset
			}
		}
	}
	for _, entry := range data {
		if firstOffset[entry.Name] < 0 {
			// without its offsets the oldest run cannot be told apart, so keep everything
			glog.V(1).Infof("not purging %s: %s records no offsets", partitionDir, entry.Name)
			return nil, 0, nil
		}
	}
	sort.SliceStable(data, func(i, j int) bool { return firstOffset[data[i].Name] < firstOffset[data[j].Name] })

	byName := make(map[string]*filer_pb.Entry, len(data))
	for _, entry := range data {
		byName[entry.Name] = entry
	}
	expired := func(name string) bool { return newestMessageTime(byName[name]).Before(cutoff) }

	purged := make(map[string]bool)
	for _, entry := range data {
		if purged[entry.Name] {
			continue
		}
		if entry.Name == newest || !expired(entry.Name) {
			break
		}
		group := []string{entry.Name}
		for _, source := range parquetSources(entry) {
			if present[source] && !purged[source] && source != newest && !slices.Contains(group, source) {
				group = append(group, source)
			}
		}
		// timestamps are not ordered across reloads, so each source must be past retention too
		if slices.ContainsFunc(group, func(name string) bool { return !expired(name) }) {
			break
		}
		for _, name := range group {
			purged[name] = true
		}
		groups = append(groups, group)
	}

	// a parquet file's sources can straddle a retained file, so a group goes only
	// when all it covers lies below the first offset left behind
	lastOffset := func(name string) int64 {
		if offset := extendedInt64(byName[name].Extended, mq.ExtendedAttrOffsetMax, -1); offset >= 0 {
			return offset
		}
		// a gone or unranged source leaves the parquet file's end unknown
		last := int64(-1)
		for _, source := range parquetSources(byName[name]) {
			sourceLast := int64(-1)
			if present[source] {
				sourceLast = extendedInt64(byName[source].Extended, mq.ExtendedAttrOffsetMax, -1)
			}
			if sourceLast < 0 {
				return math.MaxInt64
			}
			last = max(last, sourceLast)
		}
		if last < 0 {
			return math.MaxInt64
		}
		return last
	}
	// a table-backed topic's logs hold what its table may not yet: only what the table holds expires here
	view, err := b.topicTableView(ctx, t, 0)
	if err != nil {
		return nil, 0, err
	}
	if view != nil {
		mark, err := view.DeletableMark(topictable.PartitionName(t, partition), deletableNow())
		if err != nil {
			return nil, 0, err
		}
		if kept := slices.IndexFunc(groups, func(group []string) bool {
			return slices.ContainsFunc(group, func(name string) bool { return lastOffset(name) >= mark })
		}); kept >= 0 {
			for _, group := range groups[kept:] {
				for _, name := range group {
					delete(purged, name)
				}
			}
			groups = groups[:kept]
		}
	}
	for {
		firstRetained := int64(math.MaxInt64)
		for _, entry := range data {
			if !purged[entry.Name] {
				firstRetained = min(firstRetained, firstOffset[entry.Name])
			}
		}
		kept := slices.IndexFunc(groups, func(group []string) bool {
			return slices.ContainsFunc(group, func(name string) bool { return lastOffset(name) >= firstRetained })
		})
		if kept < 0 {
			break
		}
		for _, group := range groups[kept:] {
			for _, name := range group {
				delete(purged, name)
			}
		}
		groups = groups[:kept]
	}
	if len(groups) == 0 {
		return nil, 0, nil
	}

	var retained mq.OffsetRange
	for _, entry := range files {
		if !purged[entry.Name] {
			retained.Add(entry)
		}
	}
	earliestOffset, _ = retained.Bounds()
	for _, group := range groups {
		last := int64(-1)
		for _, name := range group {
			last = max(last, lastOffset(name))
		}
		out = append(out, expiredGroup{names: group, last: last, tabled: view != nil})
	}
	return out, earliestOffset, nil
}

// isPartitionDataFile reports a flushed log file or a parquet file compacted from them.
func isPartitionDataFile(name string) bool {
	_, err := topic.ParseLogFileTime(strings.TrimSuffix(name, ".parquet"))
	return err == nil
}

// parquetSources lists the log files a compacted parquet file was made from.
func parquetSources(entry *filer_pb.Entry) (sources []string) {
	if json.Unmarshal(entry.Extended[mq.ExtendedAttrSources], &sources) != nil {
		return nil
	}
	return sources
}

// newestMessageTime bounds a file's newest message from above: a parquet file
// records it, and a log file is written after its last message arrives.
func newestMessageTime(entry *filer_pb.Entry) time.Time {
	if tsNs := extendedInt64(entry.Extended, mq.ExtendedAttrTimestampMax, 0); tsNs > 0 {
		return time.Unix(0, tsNs)
	}
	// Mtime is truncated to the second the write landed in
	return time.Unix(entry.GetAttributes().GetMtime()+1, 0)
}

func extendedInt64(extended map[string][]byte, key string, missing int64) int64 {
	if v := extended[key]; len(v) == 8 {
		return int64(binary.BigEndian.Uint64(v))
	}
	return missing
}
