package iceberg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"path"
	"strings"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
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

type topicTableFile struct {
	partition string
	dir, name string
	dataFile  iceberg.DataFile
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
	committed, err := topictable.CommittedOffsets(meta)
	if err != nil {
		return nil, err
	}
	partitions, err := topictable.Partitions(ctx, singleFilerClient{client}, t)
	if err != nil {
		return nil, fmt.Errorf("list partitions of %s: %w", t, err)
	}
	// what an earlier run committed goes whether or not this one commits
	defer func() { deleteCoveredLogs(ctx, client, t, tt, bucket, tablePath, partitions, held, time.Now()) }()

	w := &topicTableWriter{
		h: h, client: client, t: t, bucket: bucket, dataPath: state.DataPath,
		schema: meta.CurrentSchema(), spec: meta.PartitionSpec(), sortOrderID: meta.DefaultSortOrder(),
		schemaless: conf.MessageRecordType == nil,
	}
	done := false
	defer func() {
		if !done {
			w.remove(w.files)
		}
	}()
	planned := map[string]topicTableRange{}
	for _, p := range partitions {
		if w.written >= topicTableRunBytes {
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
	return result, err
}

// deleteCoveredLogs deletes the log files of t's partitions that a snapshot
// at least topictable.LogDeleteGrace older than now holds wholly, of the
// table as it is then, and only while this run still holds the topic's lock
// and topic.conf still names the table as tt; all three are checked again
// before each file. A failure is only logged: the next run, or the
// partition's leader, retries.
func deleteCoveredLogs(ctx context.Context, client filer_pb.SeaweedFilerClient, t topic.Topic, tt *mq_pb.TopicTable, bucket, tablePath string, partitions []topic.Partition, held func() bool, now time.Time) {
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
		return topictable.DeletableOffsets(state.Metadata, now)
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
	files       []topicTableFile
	written     int64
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

	var fileKey string
	var filePartition map[int]any
	var minOffset, maxOffset, total int64
	flush := func() error {
		if rows.Len() == 0 {
			return nil
		}
		count := int64(rows.Len())
		data, err := rows.WriteParquet()
		if err != nil {
			return err
		}
		dir := path.Join(s3tables.TablesPath, w.bucket, w.dataPath, "data", sealed.Name)
		name := fmt.Sprintf("%d-%d-%s.parquet", minOffset, maxOffset, uuid.NewString())
		if err := saveFilerFile(ctx, w.client, dir, name, data); err != nil {
			return err
		}
		file := topicTableFile{partition: sealed.Name, dir: dir, name: name}
		w.files = append(w.files, file)
		w.written += int64(len(data))
		builder, err := iceberg.NewDataFileBuilder(w.spec, iceberg.EntryContentData,
			absoluteIcebergPath(w.bucket, w.dataPath, "data", sealed.Name, name), iceberg.ParquetFile,
			filePartition, nil, nil, count, int64(len(data)))
		if err != nil {
			return err
		}
		stats, err := collectColumnStats(data, w.schema)
		if err != nil {
			return fmt.Errorf("column statistics of %s: %w", name, err)
		}
		stats.applyTo(builder)
		builder.SortOrderID(w.sortOrderID)
		w.files[len(w.files)-1].dataFile = builder.Build()
		total += count
		return nil
	}

	next, end := start, sealed.End
	// the copy reads the logs themselves, never what the table already holds
	read := logstore.GenMergedReadFunc(singleFilerClient{w.client}, w.t, sealed.Partition, nil)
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
		if logstore.IsControlMarker(entry) {
			return false, nil
		}
		partition, key, err := topicTablePartition(&w.spec, w.schema, sealed.Name, entry)
		if err != nil {
			return false, err
		}
		if rows.Len() > 0 && (key != fileKey || rows.Size() >= topicTableFileBytes) {
			if err := flush(); err != nil {
				return false, err
			}
			if w.written >= topicTableRunBytes {
				end = entry.Offset
				return true, nil
			}
		}
		if rows.Len() == 0 {
			fileKey, filePartition, minOffset = key, partition, entry.Offset
		}
		if err := rows.Append(sealed.Name, entry); err != nil {
			return false, err
		}
		maxOffset = entry.Offset
		return false, nil
	})
	if err != nil {
		return total, 0, err
	}
	if err := flush(); err != nil {
		return total, 0, err
	}
	return total, end, nil
}

// topicTablePartition is the partition value of entry's row under spec, and
// a key that differs whenever the value does: a data file holds one value.
func topicTablePartition(spec *iceberg.PartitionSpec, schema *iceberg.Schema, partitionName string, entry *filer_pb.LogEntry) (map[int]any, string, error) {
	values := map[int]any{}
	var key strings.Builder
	for _, field := range spec.Fields() {
		source, ok := schema.FindFieldByID(field.SourceID())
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
	metaDir := path.Join(s3tables.TablesPath, w.bucket, w.dataPath, "metadata")
	var attemptArtifacts []string
	removeAttempt := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, name := range attemptArtifacts {
			if err := deleteFilerFile(cleanupCtx, w.client, metaDir, name); err != nil {
				glog.Warningf("mq topic table: remove %s/%s: %v", metaDir, name, err)
			}
		}
		attemptArtifacts = nil
	}

	result := &topicTableResult{}
	var kept, dropped []topicTableFile
	var attemptSnapshotID int64
	err := w.h.commitWithRetry(ctx, w.client, w.bucket, tablePath, metadataFileName, Config{}, func(current table.Metadata, builder *table.MetadataBuilder) error {
		removeAttempt()
		result.committed, kept, dropped, attemptSnapshotID = false, nil, nil, 0
		if err := check(current); err != nil {
			return err
		}
		offsets, err := topictable.CommittedOffsets(current)
		if err != nil {
			return err
		}
		next := maps.Clone(offsets)
		for name, r := range planned {
			if offsets[name] == r.start {
				next[name] = r.end
			}
		}
		for _, file := range w.files {
			if r := planned[file.partition]; offsets[file.partition] == r.start {
				kept = append(kept, file)
			} else {
				dropped = append(dropped, file)
			}
		}
		result.offsets = next
		if maps.Equal(next, offsets) {
			return nil
		}

		parent := current.CurrentSnapshot()
		var parentID *int64
		var manifests []iceberg.ManifestFile
		if parent != nil {
			parentID = &parent.SnapshotID
			if parent.ManifestList != "" {
				data, err := loadFileByIcebergPath(ctx, w.client, w.bucket, w.dataPath, parent.ManifestList)
				if err != nil {
					return fmt.Errorf("read manifest list: %w", err)
				}
				if manifests, err = s3tables.ReadManifestList(data); err != nil {
					return fmt.Errorf("parse manifest list: %w", err)
				}
			}
		}
		snapshotID := newTopicTableSnapshotID(current)
		attemptSnapshotID = snapshotID
		version := current.Version()
		suffix := compactRandomSuffix()
		var summary snapshotSummary
		if len(kept) > 0 {
			entries := make([]iceberg.ManifestEntry, 0, len(kept))
			for _, file := range kept {
				summary.addFile(file.dataFile)
				entries = append(entries, iceberg.NewManifestEntry(iceberg.EntryStatusADDED, &snapshotID, nil, nil, file.dataFile))
			}
			var buf bytes.Buffer
			name := fmt.Sprintf("mq-%d-%s-m0.avro", snapshotID, suffix)
			manifest, err := iceberg.WriteManifest(absoluteIcebergPath(w.bucket, w.dataPath, "metadata", name), &buf, version, w.spec, w.schema, snapshotID, entries)
			if err != nil {
				return fmt.Errorf("write manifest: %w", err)
			}
			if err := saveFilerFile(ctx, w.client, metaDir, name, buf.Bytes()); err != nil {
				return err
			}
			attemptArtifacts = append(attemptArtifacts, name)
			manifests = append([]iceberg.ManifestFile{manifest}, manifests...)
		}
		sequenceNumber := current.LastSequenceNumber() + 1
		firstRowID := rowLineageFirstRowID(current)
		var buf bytes.Buffer
		addedRows, err := writeManifestList(version, &buf, snapshotID, parentID, &sequenceNumber, firstRowID, manifests)
		if err != nil {
			return fmt.Errorf("write manifest list: %w", err)
		}
		listName := fmt.Sprintf("snap-%d-%s.avro", snapshotID, suffix)
		if err := saveFilerFile(ctx, w.client, metaDir, listName, buf.Bytes()); err != nil {
			return err
		}
		attemptArtifacts = append(attemptArtifacts, listName)

		schemaID := w.schema.ID
		snapshot := &table.Snapshot{
			SnapshotID:       snapshotID,
			ParentSnapshotID: parentID,
			SequenceNumber:   sequenceNumber,
			TimestampMs:      time.Now().UnixMilli(),
			ManifestList:     absoluteIcebergPath(w.bucket, w.dataPath, "metadata", listName),
			Summary: summary.build(table.OpAppend, parent, map[string]string{
				topictable.OffsetsProperty: topictable.EncodeOffsets(next),
			}),
			SchemaID: &schemaID,
		}
		setRowLineage(snapshot, version, firstRowID, addedRows)
		if err := builder.AddSnapshot(snapshot); err != nil {
			return err
		}
		if err := builder.SetSnapshotRef(table.MainBranch, snapshotID, table.BranchRef); err != nil {
			return err
		}
		// writing the manifests took time a lease can lapse in; this is the last look before the table update
		if err := check(current); err != nil {
			return err
		}
		result.committed = true
		return nil
	})
	if errors.Is(err, errCommitOutcomeUnknown) && result.committed {
		// the update may have landed with its reply lost, and then the table references these files
		landed, checkErr := w.snapshotInLineage(tablePath, attemptSnapshotID)
		if checkErr != nil || !landed {
			// unknown or not yet visible: a late update could still land, so orphan removal decides
			glog.Warningf("mq topic table: commit of snapshot %d to %s/%s has an unknown outcome (%v, recheck %v); its files are left for orphan removal", attemptSnapshotID, w.bucket, tablePath, err, checkErr)
			return nil, err
		}
		err = nil
	}
	if err != nil {
		removeAttempt()
		w.remove(w.files)
		return nil, err
	}
	w.remove(dropped)
	result.files = int64(len(kept))
	for _, file := range kept {
		result.rows += file.dataFile.Count()
	}
	if !result.committed {
		result.message = "another writer already copied these offsets"
	}
	return result, nil
}

// snapshotInLineage reads the table again and reports whether snapshotID is
// the current snapshot or one of its ancestors.
func (w *topicTableWriter) snapshotInLineage(tablePath string, snapshotID int64) (bool, error) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	state, err := loadCurrentMetadata(ctx, w.client, w.bucket, tablePath)
	if err != nil {
		return false, err
	}
	for snapshot := state.Metadata.CurrentSnapshot(); snapshot != nil; {
		if snapshot.SnapshotID == snapshotID {
			return true, nil
		}
		if snapshot.ParentSnapshotID == nil {
			break
		}
		snapshot = state.Metadata.SnapshotByID(*snapshot.ParentSnapshotID)
	}
	return false, nil
}

func (w *topicTableWriter) remove(files []topicTableFile) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, file := range files {
		if err := deleteFilerFile(cleanupCtx, w.client, file.dir, file.name); err != nil {
			glog.Warningf("mq topic table: remove %s/%s: %v", file.dir, file.name, err)
		}
	}
}

func newTopicTableSnapshotID(meta table.Metadata) int64 {
	for {
		if id := rand.Int64(); id > 0 && meta.SnapshotByID(id) == nil {
			return id
		}
	}
}
