package iceberg

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"path"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// tableRows buffers the rows of one data file as Arrow columns carrying
// Iceberg field IDs; topictable.Rows is one.
type tableRows interface {
	Len() int
	Size() int64
	// WriteParquet writes the rows held and, on success, holds none after.
	WriteParquet() ([]byte, error)
}

// tableAppendFile is a data file a tableAppendWriter saved for one group of
// its source, such as an MQ partition.
type tableAppendFile struct {
	group     string
	dir, name string
	dataFile  iceberg.DataFile
}

// tableAppend is what one commit attempt appends: the files keep selects,
// every file when keep is nil, with properties added to the snapshot summary.
// catalog, when set, changes the catalog entry in the write that publishes
// the snapshot.
type tableAppend struct {
	keep       func(tableAppendFile) bool
	properties map[string]string
	catalog    func(entry *filer_pb.Entry) error
}

// appendClock stamps an append's snapshot.
var appendClock = time.Now

// appendSleep waits d.
var appendSleep = time.Sleep

// tableAppendWriter writes a source's rows as data files of a table and
// appends them to it in one snapshot.
type tableAppendWriter struct {
	h           *Handler
	client      filer_pb.SeaweedFilerClient
	bucket      string
	dataPath    string
	schema      *iceberg.Schema
	spec        iceberg.PartitionSpec
	sortOrderID int
	// runBytes, when positive, bounds what one run writes
	runBytes int64
	// publishWithin, when positive, bounds how old the snapshot's timestamp
	// is at its table update; an older attempt starts over
	publishWithin time.Duration
	// stamped is the timestamp of the snapshot a commit published
	stamped time.Time
	// held is the table lock the commit is written under, when the caller
	// holds it
	held s3tables.TableLock
	// requireNoTtl fails every write to a path that resolves to a TTL
	requireNoTtl   bool
	manifestPrefix string
	files          []tableAppendFile
	written        int64
}

// save writes every file an append commits durably, so a crash after the
// commit cannot lose one the snapshot references.
func (w *tableAppendWriter) save() saveOptions {
	return saveOptions{durable: true, requireNoTtl: w.requireNoTtl}
}

func (w *tableAppendWriter) full() bool {
	return w.runBytes > 0 && w.written >= w.runBytes
}

// writeDataFile saves rows as the data file dir/name, dir relative to the
// table's data path, holding the partition value partition.
func (w *tableAppendWriter) writeDataFile(ctx context.Context, group, dir, name string, partition map[int]any, rows tableRows) (int64, error) {
	count := int64(rows.Len())
	data, err := rows.WriteParquet()
	if err != nil {
		return 0, err
	}
	filerDir := path.Join(s3tables.TablesPath, w.bucket, w.dataPath, dir)
	if err := saveFilerFileWith(ctx, w.client, filerDir, name, data, w.save()); err != nil {
		return 0, err
	}
	w.files = append(w.files, tableAppendFile{group: group, dir: filerDir, name: name})
	w.written += int64(len(data))
	builder, err := iceberg.NewDataFileBuilder(w.spec, iceberg.EntryContentData,
		absoluteIcebergPath(w.bucket, w.dataPath, dir, name), iceberg.ParquetFile,
		partition, nil, nil, count, int64(len(data)))
	if err != nil {
		return 0, err
	}
	stats, err := collectColumnStats(data, w.schema)
	if err != nil {
		return 0, fmt.Errorf("column statistics of %s: %w", name, err)
	}
	stats.applyTo(builder)
	builder.SortOrderID(w.sortOrderID)
	w.files[len(w.files)-1].dataFile = builder.Build()
	return count, nil
}

// tableFileRows cuts one group's rows, in source order, into data files of
// one partition value each, a file ending once it holds fileBytes.
type tableFileRows[R any] struct {
	w          *tableAppendWriter
	rows       tableRows
	group, dir string
	fileBytes  int64
	// partition is the partition value of a row, and a key that differs
	// whenever the value does
	partition func(R) (map[int]any, string, error)
	append    func(R) error
	// name names the file of the rows held when it is written
	name func() string

	key    string
	values map[int]any
	count  int64
}

// add appends row. When row is of another partition value than the rows
// held, or they fill a file, it writes them first, and then appends nothing
// and returns false if that filled the run.
func (f *tableFileRows[R]) add(ctx context.Context, row R) (bool, error) {
	values, key, err := f.partition(row)
	if err != nil {
		return false, err
	}
	if f.rows.Len() > 0 && (key != f.key || f.rows.Size() >= f.fileBytes) {
		if err := f.flush(ctx); err != nil {
			return false, err
		}
		if f.w.full() {
			return false, nil
		}
	}
	if f.rows.Len() == 0 {
		f.key, f.values = key, values
	}
	return true, f.append(row)
}

// flush writes the rows held as a data file.
func (f *tableFileRows[R]) flush(ctx context.Context) error {
	if f.rows.Len() == 0 {
		return nil
	}
	n, err := f.w.writeDataFile(ctx, f.group, f.dir, f.name(), f.values, f.rows)
	f.count += n
	return err
}

// commit appends the written files to the table in one snapshot. Every
// attempt runs check and then plan against the table as it is then, and
// check again once the metadata file is saved, right before the table
// update; an error from either stops the commit, and a snapshot older than
// publishWithin by then starts the attempt over. A nil plan commits nothing.
// The files a committed plan leaves out are removed, and every file when the
// commit fails.
func (w *tableAppendWriter) commit(ctx context.Context, tablePath, metadataFileName string, check func(table.Metadata) error, plan func(table.Metadata) (*tableAppend, error)) (bool, []tableAppendFile, error) {
	metaDir := path.Join(s3tables.TablesPath, w.bucket, w.dataPath, "metadata")
	var attemptArtifacts []string
	removeAttempt := func() {
		cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		for _, name := range attemptArtifacts {
			if err := deleteFilerFile(cleanupCtx, w.client, metaDir, name); err != nil {
				glog.Warningf("iceberg append: remove %s/%s: %v", metaDir, name, err)
			}
		}
		attemptArtifacts = nil
	}

	var committed bool
	var kept, dropped []tableAppendFile
	var attemptSnapshotID int64
	var attemptBase table.Metadata
	var stamped time.Time
	var catalog func(*filer_pb.Entry) error
	opts := commitOptions{save: w.save(), held: w.held, catalog: func(entry *filer_pb.Entry) error {
		if catalog == nil {
			return nil
		}
		return catalog(entry)
	}, beforeUpdate: func() error {
		// saving the manifests and metadata took time a lease can lapse in; this is the last look before the table update
		if err := check(attemptBase); err != nil {
			return err
		}
		if age := appendClock().Sub(stamped); w.publishWithin > 0 && age > w.publishWithin {
			return fmt.Errorf("snapshot %d is %v old before its table update: %w", attemptSnapshotID, age, errCommitStale)
		}
		committed = true
		return nil
	}}
	err := w.h.commitWithOptions(ctx, w.client, w.bucket, tablePath, metadataFileName, Config{}, opts, func(current table.Metadata, builder *table.MetadataBuilder) error {
		removeAttempt()
		committed, kept, dropped, attemptSnapshotID, attemptBase, catalog = false, nil, nil, 0, current, nil
		if err := check(current); err != nil {
			return err
		}
		appended, err := plan(current)
		if err != nil {
			return err
		}
		if appended == nil {
			dropped = w.files
			return nil
		}
		catalog = appended.catalog
		for _, file := range w.files {
			if appended.keep == nil || appended.keep(file) {
				kept = append(kept, file)
			} else {
				dropped = append(dropped, file)
			}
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
		snapshotID := newAppendSnapshotID(current)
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
			name := fmt.Sprintf("%s-%d-%s-m0.avro", w.manifestPrefix, snapshotID, suffix)
			manifest, err := iceberg.WriteManifest(absoluteIcebergPath(w.bucket, w.dataPath, "metadata", name), &buf, version, w.spec, w.schema, snapshotID, entries)
			if err != nil {
				return fmt.Errorf("write manifest: %w", err)
			}
			if err := saveFilerFileWith(ctx, w.client, metaDir, name, buf.Bytes(), w.save()); err != nil {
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
		if err := saveFilerFileWith(ctx, w.client, metaDir, listName, buf.Bytes(), w.save()); err != nil {
			return err
		}
		attemptArtifacts = append(attemptArtifacts, listName)

		schemaID := w.schema.ID
		stamped = appendClock()
		snapshot := &table.Snapshot{
			SnapshotID:       snapshotID,
			ParentSnapshotID: parentID,
			SequenceNumber:   sequenceNumber,
			TimestampMs:      stamped.UnixMilli(),
			ManifestList:     absoluteIcebergPath(w.bucket, w.dataPath, "metadata", listName),
			Summary:          summary.build(table.OpAppend, parent, appended.properties),
			SchemaID:         &schemaID,
		}
		setRowLineage(snapshot, version, firstRowID, addedRows)
		if err := builder.AddSnapshot(snapshot); err != nil {
			return err
		}
		return builder.SetSnapshotRef(table.MainBranch, snapshotID, table.BranchRef)
	})
	if errors.Is(err, errCommitOutcomeUnknown) && committed {
		// the update may have landed with its reply lost, and then the table references these files
		landed, checkErr := w.snapshotInLineage(tablePath, attemptSnapshotID)
		if checkErr != nil || !landed {
			// unknown or not yet visible: a late update could still land, so orphan removal decides
			glog.Warningf("iceberg append: commit of snapshot %d to %s/%s has an unknown outcome (%v, recheck %v); its files are left for orphan removal", attemptSnapshotID, w.bucket, tablePath, err, checkErr)
			return false, nil, err
		}
		err = nil
	}
	if err != nil {
		removeAttempt()
		w.remove(w.files)
		return false, nil, err
	}
	w.remove(dropped)
	if committed {
		w.stamped = stamped
	}
	return committed, kept, nil
}

// snapshotInLineage reads the table again and reports whether snapshotID is
// the current snapshot or one of its ancestors.
func (w *tableAppendWriter) snapshotInLineage(tablePath string, snapshotID int64) (bool, error) {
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

func (w *tableAppendWriter) remove(files []tableAppendFile) {
	cleanupCtx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, file := range files {
		if err := deleteFilerFile(cleanupCtx, w.client, file.dir, file.name); err != nil {
			glog.Warningf("iceberg append: remove %s/%s: %v", file.dir, file.name, err)
		}
	}
}

func newAppendSnapshotID(meta table.Metadata) int64 {
	for {
		if id := rand.Int64(); id > 0 && meta.SnapshotByID(id) == nil {
			return id
		}
	}
}
