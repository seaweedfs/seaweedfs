package iceberg

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/mq/logstore"
	"github.com/seaweedfs/seaweedfs/weed/mq/topic"
	"github.com/seaweedfs/seaweedfs/weed/mq/topictable"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/mq_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/util/log_buffer"
)

var (
	// topicTableFileBytes bounds the rows one data file holds.
	topicTableFileBytes int64 = 128 << 20
	// topicTableRunBytes bounds what one run writes, so a long history is
	// committed in steps that each finish well within the job's timeout.
	topicTableRunBytes int64 = 4 << 30
)

// errTopicTableDetached stops a copy whose topic no longer names its table.
var errTopicTableDetached = errors.New("topic no longer names the table")

// errTopicTableMarkedLeft is a table carrying the mark a broker puts on a
// table its topic leaves.
var errTopicTableMarkedLeft = fmt.Errorf("table is marked left: %w", errTopicTableDetached)

// topicTableOf reads t's topic.conf, whose table must be want by name when
// want is set.
func topicTableOf(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, want *mq_pb.TopicTable) (*mq_pb.ConfigureTopicResponse, error) {
	conf, _, err := t.ReadConfFileWithMetadata(ctx, client)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, fmt.Errorf("topic %s is gone: %w", t, errTopicTableDetached)
	}
	if err != nil {
		return nil, err
	}
	if conf.Table == nil || (want != nil && !topictable.SameTable(conf.Table, want)) {
		return nil, fmt.Errorf("topic %s table is %v: %w", t, conf.Table, errTopicTableDetached)
	}
	return conf, nil
}

// checkTopicTableOwner holds while meta is the table topic t recorded as tt:
// it names t, and is the table whose UUID topic.conf recorded, not one that
// replaced it at that name.
func checkTopicTableOwner(meta table.Metadata, t topic.Topic, tt *mq_pb.TopicTable) error {
	if owner := meta.Properties()[topictable.TopicProperty]; owner != topictable.TopicPropertyValue(t) {
		return fmt.Errorf("table's %s is %q, not topic %s: %w", topictable.TopicProperty, owner, t, errTopicTableDetached)
	}
	if loaded := meta.TableUUID().String(); tt.TableUuid != "" && loaded != tt.TableUuid {
		return fmt.Errorf("table %s.%s is now table %s, not %s: %w", tt.Namespace, tt.Name, loaded, tt.TableUuid, errTopicTableDetached)
	}
	return nil
}

type topicTableRange struct{ start, end int64 }

type topicTableResult struct {
	files, rows int64
	offsets     map[string]int64
	committed   bool
	message     string
}

// copyTopicTable appends t's sealed data not yet in its table, exactly once
// per offset. The caller holds the topic's lock, and held reports whether it
// still does; the commit's CAS on the table is what keeps a writer whose lock
// lapsed from adding an offset twice. want is the table the job was proposed
// for; nil takes whatever topic.conf names.
func (h *Handler) copyTopicTable(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, want *mq_pb.TopicTable, held func() bool) (*topicTableResult, error) {
	conf, err := topicTableOf(ctx, client, t, want)
	if err != nil {
		return nil, err
	}
	tt := conf.Table
	bucket, err := s3tables.ParseBucketNameFromARN(tt.TableBucketArn)
	if err != nil {
		return nil, err
	}
	tablePath := path.Join(tt.Namespace, tt.Name)
	state, err := loadCurrentMetadata(ctx, client, bucket, tablePath)
	if err != nil {
		return nil, err
	}
	meta := state.Metadata
	if err := checkTopicTableOwner(meta, t, tt); err != nil {
		return nil, err
	}
	h.sight(bucket, tablePath, meta)
	committed, err := topictable.CommittedOffsets(meta)
	if err != nil {
		return nil, err
	}
	partitions, err := topictable.Partitions(ctx, singleFilerClient{client}, t)
	if err != nil {
		return nil, fmt.Errorf("list partitions of %s: %w", t, err)
	}
	// what an earlier run committed goes whether or not this one commits, unless its update may still land late
	outcomeUnknown := false
	defer func() {
		if !outcomeUnknown {
			h.deleteCoveredLogs(ctx, client, t, tt, bucket, tablePath, partitions, held, appendClock())
		}
	}()

	w := &topicTableWriter{
		h: h, client: client, t: t, bucket: bucket, dataPath: state.DataPath,
		schema: meta.CurrentSchema(), spec: meta.PartitionSpec(), sortOrderID: meta.DefaultSortOrder(),
		schemaless: conf.MessageRecordType == nil,
	}
	out := w.appender()
	done := false
	defer func() {
		if !done {
			out.remove(out.files)
		}
	}()
	planned := map[string]topicTableRange{}
	for _, p := range partitions {
		if out.full() {
			break
		}
		sealed, err := topictable.ReadSealed(ctx, client, t, p)
		if err != nil {
			return nil, err
		}
		start := committed[sealed.Name]
		if sealed.End <= start {
			continue
		}
		_, end, err := w.copyPartition(ctx, sealed, start)
		if err != nil {
			return nil, fmt.Errorf("copy %s from offset %d: %w", sealed.Name, start, err)
		}
		planned[sealed.Name] = topicTableRange{start: start, end: end}
	}
	if len(planned) == 0 {
		done = true
		return &topicTableResult{offsets: committed, message: "nothing sealed past the table's offsets"}, nil
	}

	result, err := w.commit(ctx, tablePath, state.MetadataFileName, planned, func(current table.Metadata) error {
		if held != nil && !held() {
			return fmt.Errorf("lost lock %s", topictable.LockKey(t))
		}
		if _, err := topicTableOf(ctx, client, t, tt); err != nil {
			return err
		}
		return checkTopicTableOwner(current, t, tt)
	})
	done = true
	outcomeUnknown = errors.Is(err, errCommitOutcomeUnknown)
	if errors.Is(err, errTopicTableMarkedLeft) {
		err = checkTopicTableMark(ctx, client, t, tt, err)
	}
	if err == nil && result.committed {
		holdPastLateSnapshot(out.stamped, appendClock())
	}
	return result, err
}

// checkTopicTableMark is markErr, the run refused by its table's left mark,
// as a failure rather than a stop while topic.conf still names the table:
// the configure that marked it has not saved topic.conf, or failed before
// it did and left the mark behind.
func checkTopicTableMark(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, tt *mq_pb.TopicTable, markErr error) error {
	conf, err := topicTableOf(ctx, client, t, tt)
	if errors.Is(err, errTopicTableDetached) || (err == nil && conf.Table.TableUuid != tt.TableUuid) {
		return markErr
	}
	if err != nil {
		return fmt.Errorf("%v, and topic.conf could not be read again: %v", markErr, err)
	}
	return fmt.Errorf("table %s.%s is marked left, yet topic %s still names it: a configure leaving it is under way or failed before saving topic.conf; if this persists, configure the topic off the table and back onto it", tt.Namespace, tt.Name, t)
}

// holdPastLateSnapshot keeps the topic's lock, which every log delete takes,
// until readers' cached views hold a snapshot stamped at stamped and visible
// by visible, when its LogDeleteGrace would otherwise end before that. A
// cancelled run holds on too: its lock is released as it returns.
func holdPastLateSnapshot(stamped, visible time.Time) {
	seen := visible.Add(topictable.ViewRefresh)
	if stamped.Add(topictable.LogDeleteGrace).Before(seen) {
		appendSleep(seen.Sub(appendClock()))
	}
}

// topicTableSightingsIdle is how long a handler keeps the sightings of a
// table it does not load again. One loaded after that starts its grace over,
// which only delays its log deletes.
var topicTableSightingsIdle = time.Hour

// sight records the snapshots of meta, the table at tablePath in bucket, this
// handler has not loaded before as loaded now, and returns when it first
// loaded each. Another table may have the same UUID.
func (h *Handler) sight(bucket, tablePath string, meta table.Metadata) topictable.Sightings {
	now := appendClock()
	h.sightingsMu.Lock()
	defer h.sightingsMu.Unlock()
	if h.sightings == nil {
		h.sightings = map[string]tableSightings{}
	}
	for key, held := range h.sightings {
		if now.Sub(held.loaded) > topicTableSightingsIdle {
			delete(h.sightings, key)
		}
	}
	key := path.Join(bucket, tablePath, meta.TableUUID().String())
	seen := h.sightings[key].seen.Sight(meta, now)
	h.sightings[key] = tableSightings{seen: seen, loaded: now}
	return seen
}

type tableSightings struct {
	seen   topictable.Sightings
	loaded time.Time
}

// deleteCoveredLogs deletes the log files of t's partitions that a snapshot
// committed and first loaded by this handler at least
// topictable.LogDeleteGrace before now holds wholly, of the table as it is
// then, and only while this run still holds the topic's lock and topic.conf
// still names the table as tt; all three are checked again before each file.
// A failure is only logged: a later run, or the partition's leader, retries.
func (h *Handler) deleteCoveredLogs(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, tt *mq_pb.TopicTable, bucket, tablePath string, partitions []topic.Partition, held func() bool, now time.Time) {
	deletable := func() (map[string]int64, error) {
		if held != nil && !held() {
			return nil, fmt.Errorf("lost lock %s", topictable.LockKey(t))
		}
		if _, err := topicTableOf(ctx, client, t, tt); err != nil {
			return nil, err
		}
		state, err := loadCurrentMetadata(ctx, client, bucket, tablePath)
		if err != nil {
			return nil, err
		}
		if err := checkTopicTableOwner(state.Metadata, t, tt); err != nil {
			return nil, err
		}
		return topictable.DeletableOffsets(state.Metadata, h.sight(bucket, tablePath, state.Metadata), now)
	}
	marks, err := deletable()
	if err != nil {
		glog.V(1).Infof("mq topic table %s: keep its logs: %v", t, err)
		return
	}
	for _, p := range partitions {
		name := topictable.PartitionName(t, p)
		deleted, err := topictable.DeleteCoveredLogFiles(ctx, client, t, p, marks[name], func() (int64, error) {
			marks, err := deletable()
			return marks[name], err
		})
		if len(deleted) > 0 {
			glog.V(1).Infof("mq topic table %s: deleted %d log files of %s its table holds", t, len(deleted), p)
		}
		if err != nil {
			glog.V(1).Infof("mq topic table %s: keep the rest of its logs: %v", t, err)
			return
		}
	}
}

type topicTableWriter struct {
	h           *Handler
	client      filer_pb.SeaweedFilerClient
	t           topic.Topic
	bucket      string
	dataPath    string
	schema      *iceberg.Schema
	spec        iceberg.PartitionSpec
	sortOrderID int
	schemaless  bool
	*tableAppendWriter
}

// appender is the writer of the topic's table, made on first use.
func (w *topicTableWriter) appender() *tableAppendWriter {
	if w.tableAppendWriter == nil {
		w.tableAppendWriter = &tableAppendWriter{
			h: w.h, client: w.client, bucket: w.bucket, dataPath: w.dataPath,
			schema: w.schema, spec: w.spec, sortOrderID: w.sortOrderID,
			runBytes: topicTableRunBytes, manifestPrefix: "mq",
			// the broker marks a table its topic leaves, after its check that the table is empty
			fence: s3tables.ExtendedKeyTopicDetached,
		}
	}
	return w.tableAppendWriter
}

// copyPartition writes the rows of sealed's offsets from start as data files,
// each one partition value and one contiguous offset range, in offset order.
// It stops early once the run has written topicTableRunBytes, and returns the
// first offset its files do not cover.
func (w *topicTableWriter) copyPartition(ctx context.Context, sealed *topictable.Sealed, start int64) (int64, int64, error) {
	rows, err := topictable.NewRows(w.schema, w.schemaless)
	if err != nil {
		return 0, 0, err
	}
	defer rows.Release()

	var minOffset, maxOffset int64
	files := &tableFileRows[*filer_pb.LogEntry]{
		w: w.appender(), rows: rows, group: sealed.Name, dir: path.Join("data", sealed.Name), fileBytes: topicTableFileBytes,
		partition: func(entry *filer_pb.LogEntry) (map[int]any, string, error) {
			return topicTablePartition(&w.spec, w.schema, sealed.Name, entry)
		},
		append: func(entry *filer_pb.LogEntry) error {
			if rows.Len() == 0 {
				minOffset = entry.Offset
			}
			if err := rows.Append(sealed.Name, entry); err != nil {
				return err
			}
			maxOffset = entry.Offset
			return nil
		},
		name: func() string { return fmt.Sprintf("%d-%d-%s.parquet", minOffset, maxOffset, uuid.NewString()) },
	}

	next, end := start, sealed.End
	// the copy reads the logs themselves, never what the table already holds
	read := logstore.GenMergedReadFunc(singleFilerClient{w.client}, filer.NewFilerChunkLocator(singleFilerClient{w.client}), w.t, sealed.Partition, nil)
	_, _, err = read(log_buffer.NewMessagePositionFromOffset(start), 0, func(entry *filer_pb.LogEntry) (bool, error) {
		if entry.Offset >= sealed.End {
			return true, nil
		}
		// a follower taking over re-flushes offsets its leader already landed
		if entry.Offset < next {
			return false, nil
		}
		next = entry.Offset + 1
		// the marker's offset stays below the map's, a gap that held no message
		if logstore.IsControlEntry(entry) {
			return false, nil
		}
		added, err := files.add(ctx, entry)
		if err != nil {
			return false, err
		}
		if !added {
			end = entry.Offset
			return true, nil
		}
		return false, nil
	})
	if err != nil {
		return files.count, 0, err
	}
	if err := files.flush(ctx); err != nil {
		return files.count, 0, err
	}
	return files.count, end, nil
}

// topicTablePartition is the partition value of entry's row under spec, and
// a key that differs whenever the value does: a data file holds one value.
func topicTablePartition(spec *iceberg.PartitionSpec, schema *iceberg.Schema, partitionName string, entry *filer_pb.LogEntry) (map[int]any, string, error) {
	values := map[int]any{}
	var key strings.Builder
	for _, field := range spec.Fields() {
		source, ok := schema.FindFieldByID(field.FirstSourceID())
		if !ok {
			return nil, "", fmt.Errorf("partition field %s has no source column", field.Name)
		}
		var literal iceberg.Literal
		switch source.Name {
		case topictable.PartitionColumn:
			literal = iceberg.NewLiteral(partitionName)
		case topictable.OffsetColumn:
			literal = iceberg.NewLiteral(entry.Offset)
		case topictable.TsNsColumn:
			literal = iceberg.NewLiteral(entry.TsNs)
		case topictable.TsColumn:
			literal = iceberg.NewLiteral(iceberg.Timestamp(topictable.TsMicros(entry.TsNs)))
		default:
			return nil, "", fmt.Errorf("partition field %s is on %s, not a system column", field.Name, source.Name)
		}
		out := field.Transform.Apply(iceberg.Optional[iceberg.Literal]{Val: literal, Valid: true})
		if !out.Valid {
			return nil, "", fmt.Errorf("partition field %s: %s does not apply to %s", field.Name, field.Transform, source.Name)
		}
		values[field.FieldID] = out.Val.Any()
		fmt.Fprintf(&key, "%d=%v;", field.FieldID, out.Val)
	}
	return values, key.String(), nil
}

// commit appends the written files with the advanced offset map. Every
// attempt re-reads the map the table now holds: a partition another writer
// moved since this run planned is left as that writer left it, and this
// run's files for it are removed rather than adding its offsets twice.
func (w *topicTableWriter) commit(ctx context.Context, tablePath, metadataFileName string, planned map[string]topicTableRange, check func(table.Metadata) error) (*topicTableResult, error) {
	result := &topicTableResult{}
	committed, kept, err := w.appender().commit(ctx, tablePath, metadataFileName, check, func(current table.Metadata) (*tableAppend, error) {
		offsets, err := topictable.CommittedOffsets(current)
		if err != nil {
			return nil, err
		}
		next := maps.Clone(offsets)
		for name, r := range planned {
			if offsets[name] == r.start {
				next[name] = r.end
			}
		}
		result.offsets = next
		if maps.Equal(next, offsets) {
			return nil, nil
		}
		return &tableAppend{
			keep:       func(file tableAppendFile) bool { return offsets[file.group] == planned[file.group].start },
			properties: map[string]string{topictable.OffsetsProperty: topictable.EncodeOffsets(next)},
		}, nil
	})
	if err != nil {
		return nil, err
	}
	result.committed = committed
	result.files = int64(len(kept))
	for _, file := range kept {
		result.rows += file.dataFile.Count()
	}
	if !committed {
		result.message = "another writer already copied these offsets"
	}
	return result, nil
}
