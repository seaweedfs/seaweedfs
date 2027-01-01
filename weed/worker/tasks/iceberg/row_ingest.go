package iceberg

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"strings"
	"time"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/parquet"
	"github.com/apache/arrow-go/v18/parquet/compress"
	"github.com/apache/arrow-go/v18/parquet/pqarrow"
	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
)

var (
	// rowIngestRunBytes bounds the batch bytes one commit takes.
	rowIngestRunBytes int64 = 512 << 20
	// rowIngestFileBytes bounds the batch bytes one data file holds.
	rowIngestFileBytes int64 = 128 << 20
	// rowIngestWorkerWait is how long a run waits for another worker of the
	// same table before it backs off.
	rowIngestWorkerWait = 10 * time.Second
	// rowIngestTableLockWait bounds the wait for the table lock, which
	// gateways hold for one channel write and maintenance for one commit.
	rowIngestTableLockWait = time.Minute
	// rowIngestFence decides, on the catalog entry a commit publishes to,
	// whether the table's fence lets the row worker commit: while open, and
	// while closing, which waits for it to commit what was admitted before
	// the close. A releasing fence has published an external change the
	// rows were not validated against, and it reopens admission next.
	rowIngestFence = func(state s3tables.IngestState) error {
		if state.Fence.State == s3tables.FenceReleasing {
			return fmt.Errorf("%w: releasing at epoch %d", errRowIngestFenceReleasing, state.Fence.Epoch)
		}
		return nil
	}
)

const (
	// rowIngestSequencesProperty records the batch sequences a snapshot
	// appends, first-last, and rowIngestIncarnationProperty their channel.
	rowIngestSequencesProperty   = "seaweedfs.row-ingest.sequences"
	rowIngestIncarnationProperty = "seaweedfs.row-ingest.incarnation"

	rowIngestLockTTL = 30 * time.Second
)

var (
	errRowIngestNotEnabled = errors.New("row ingestion is not enabled for the table")
	errRowIngestBusy       = errors.New("another worker is committing the table's rows")
	// errRowIngestSchemaChanged stops a commit at a batch admitted under
	// another schema or partition spec than the table's current ones.
	errRowIngestSchemaChanged  = errors.New("pending rows were admitted under another schema or partition spec")
	errRowIngestWatermarkMoved = errors.New("the committed watermark moved")
	errRowIngestFenceReleasing = errors.New("the table's fence is releasing an external change")
)

// rowIngestLockName is the lock one worker of a table's channel holds for a
// run. It is not the table lock, which a run takes only for its commit, so
// admissions go on while the run writes Parquet.
func rowIngestLockName(t rowchannel.Table) string {
	return "s3tables.rowingest." + t.TableUUID + "." + t.Incarnation
}

type rowIngestResult struct {
	committed   bool
	first, last uint64
	rows, files int64
	watermark   s3tables.Watermark
	// more is set when batches remain past what the run committed
	more    bool
	message string
}

// rowIngest commits the batches admitted to tables' channels.
type rowIngest struct {
	h      *Handler
	client filer_pb.SeaweedFilerClient
	in     *rowchannel.Ingester
	locks  *cluster.LockClient
	owner  string
}

func newRowIngest(h *Handler, client filer_pb.SeaweedFilerClient, owner string) *rowIngest {
	return &rowIngest{h: h, client: client, in: rowchannel.NewIngester(singleFilerClient{client}), locks: rowchannel.NewLockClient(client), owner: owner}
}

// readRowIngestRecord reads the catalog entry at catalogPath of a table with
// ingestion enabled.
func readRowIngestRecord(ctx context.Context, client filer_pb.SeaweedFilerClient, catalogPath string) (*rowchannel.Record, error) {
	dir, name := path.Split(catalogPath)
	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: strings.TrimSuffix(dir, "/"), Name: name})
	if err != nil {
		return nil, fmt.Errorf("look up table %s: %w", catalogPath, err)
	}
	record, err := rowchannel.ReadRecord(resp.Entry)
	if err != nil {
		return nil, err
	}
	if !record.Enabled(resp.Entry) {
		return nil, fmt.Errorf("%s: %w", catalogPath, errRowIngestNotEnabled)
	}
	return record, nil
}

// run commits the batches past the table's watermark, as many whole batches
// of the table's current schema and spec as one run takes, in one snapshot
// that advances the watermark in the same catalog write. It first reconciles
// the channel and trims what the watermark covers, and trims again after
// the commit. want, when set, is the channel the run is for.
func (r *rowIngest) run(ctx context.Context, bucket, tablePath string, want *rowchannel.Table) (*rowIngestResult, error) {
	catalogPath := path.Join(s3tables.TablesPath, bucket, tablePath)
	record, err := readRowIngestRecord(ctx, r.client, catalogPath)
	if err != nil {
		return nil, err
	}
	t := record.Table()
	if want != nil && (want.TableUUID != t.TableUUID || want.Incarnation != t.Incarnation) {
		return nil, fmt.Errorf("%s is now table %s.%s: %w", catalogPath, t.TableUUID, t.Incarnation, errRowIngestNotEnabled)
	}
	worker, err := r.locks.NewBlockingLongLivedLockContext(ctx, rowIngestLockName(t), r.owner, rowIngestLockTTL, rowIngestWorkerWait)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", errRowIngestBusy, err)
	}
	defer worker.Stop()

	var cleanup []error
	if record.Ingest.Fence.State != s3tables.FenceOpen {
		// finish a handshake its holder left: releasing at once, closing
		// past its deadline
		if _, err := s3tables.RecoverFence(ctx, r.client, catalogPath); err != nil {
			cleanup = append(cleanup, fmt.Errorf("recover fence: %w", err))
		}
	}
	if err := r.in.Reconcile(ctx, t); err != nil {
		cleanup = append(cleanup, fmt.Errorf("reconcile channel: %w", err))
	}
	// read again under the worker lock: a run that ended meanwhile moved it
	if record, err = readRowIngestRecord(ctx, r.client, catalogPath); err != nil {
		return nil, err
	}
	if current := record.Table(); current.TableUUID != t.TableUUID || current.Incarnation != t.Incarnation {
		return nil, fmt.Errorf("%s is now table %s.%s: %w", catalogPath, current.TableUUID, current.Incarnation, errRowIngestNotEnabled)
	}
	watermark := record.Ingest.Watermark
	result := &rowIngestResult{watermark: watermark}
	// a run that died between its commit and its trim left these
	if err := r.in.Trim(ctx, t, watermark.Sequence); err != nil {
		cleanup = append(cleanup, fmt.Errorf("trim through %d: %w", watermark.Sequence, err))
	}
	refs, channel, err := r.in.Refs(ctx, t, watermark.Sequence)
	if err != nil {
		return result, errors.Join(append(cleanup, err)...)
	}
	if channel.State == rowchannel.StateDeleting {
		// its table's delete discards the rows
		result.message = "the table is being deleted"
		return result, errors.Join(cleanup...)
	}
	if len(refs) == 0 {
		result.message = "nothing pending"
		return result, errors.Join(cleanup...)
	}

	state, err := loadCurrentMetadata(ctx, r.client, bucket, tablePath)
	if err != nil {
		return result, errors.Join(append(cleanup, err)...)
	}
	meta := state.Metadata
	if !s3tables.SameTableUUID(meta.TableUUID().String(), t.TableUUID) {
		return result, fmt.Errorf("%s holds table %s, its channel table %s", catalogPath, meta.TableUUID(), t.TableUUID)
	}
	schema, spec := meta.CurrentSchema(), meta.PartitionSpec()
	run, err := rowIngestRun(refs, schema.ID, spec.ID())
	if err != nil {
		return result, errors.Join(append(cleanup, err)...)
	}
	w := &tableAppendWriter{
		h: r.h, client: r.client, bucket: bucket, dataPath: state.DataPath,
		schema: schema, spec: spec, sortOrderID: meta.DefaultSortOrder(),
		manifestPrefix: "rows", requireNoTtl: true,
	}
	if run, err = r.write(ctx, t, w, run); err != nil {
		w.remove(w.files)
		return result, errors.Join(append(cleanup, err)...)
	}
	result.more = len(run) < len(refs)
	next := watermark
	next.Sequence = run[len(run)-1].Sequence
	for _, ref := range run {
		next.Rows += ref.Rows
		next.Bytes += ref.Bytes
	}
	kept, err := r.commit(ctx, t, w, tablePath, state.MetadataFileName, worker, watermark, next, run[0].Sequence)
	if errors.Is(err, errRowIngestWatermarkMoved) {
		// another worker committed from this watermark; it trims too
		result.message = err.Error()
		return result, errors.Join(cleanup...)
	}
	if err != nil {
		return result, errors.Join(append(cleanup, err)...)
	}
	result.committed, result.watermark = true, next
	result.first, result.last = run[0].Sequence, next.Sequence
	result.rows = int64(next.Rows - watermark.Rows)
	result.files = int64(len(kept))
	if err := r.in.Trim(ctx, t, next.Sequence); err != nil {
		cleanup = append(cleanup, fmt.Errorf("trim through %d: %w", next.Sequence, err))
	}
	return result, errors.Join(cleanup...)
}

// rowIngestRun is the batches of refs one run commits: whole batches of
// the table's schema and spec, at least one, up to rowIngestRunBytes.
func rowIngestRun(refs []rowchannel.BatchRef, schemaID, specID int) ([]rowchannel.BatchRef, error) {
	var run []rowchannel.BatchRef
	var size uint64
	for _, ref := range refs {
		if ref.SchemaID != schemaID || ref.SpecID != specID {
			if len(run) == 0 {
				return nil, fmt.Errorf("%w: batch %d was admitted under schema %d and spec %d, the table is at schema %d and spec %d",
					errRowIngestSchemaChanged, ref.Sequence, ref.SchemaID, ref.SpecID, schemaID, specID)
			}
			break
		}
		if len(run) > 0 && size+ref.Bytes > uint64(rowIngestRunBytes) {
			break
		}
		run = append(run, ref)
		size += ref.Bytes
	}
	return run, nil
}

// write reads the batches of run and writes their rows as data files, one
// partition value each, in sequence order within a partition. It returns the
// batches written: those before the first of another schema or spec.
func (r *rowIngest) write(ctx context.Context, t rowchannel.Table, w *tableAppendWriter, run []rowchannel.BatchRef) ([]rowchannel.BatchRef, error) {
	partitioner, err := rowingest.NewPartitioner(w.schema, w.spec)
	if err != nil {
		return nil, err
	}
	validator, err := rowingest.NewValidator(w.schema)
	if err != nil {
		return nil, err
	}
	columns := validator.ArrowSchema().Fields()
	groups := map[string]*tableFileRows[rowSlice]{}
	var order []string
	defer func() {
		for _, g := range groups {
			g.rows.(*rowSlices).release()
		}
	}()
	name := fmt.Sprintf("%d-%d", run[0].Sequence, run[len(run)-1].Sequence)
	for i, ref := range run {
		header, rec, err := r.in.ReadBatch(ctx, t, ref)
		if err != nil {
			return nil, err
		}
		if err = checkPinned(header, ref, w.schema, w.spec); err == nil && !sameColumns(columns, rec.Schema().Fields()) {
			err = fmt.Errorf("%w: the rows of batch %d have other columns than schema %d", errRowIngestSchemaChanged, ref.Sequence, header.SchemaID)
		}
		if err != nil && i > 0 && errors.Is(err, errRowIngestSchemaChanged) {
			rec.Release()
			run = run[:i]
			break
		}
		if err == nil {
			err = r.split(ctx, w, partitioner, ref, rec, groups, &order, name)
		}
		rec.Release()
		if err != nil {
			return nil, err
		}
	}
	for _, key := range order {
		if err := groups[key].flush(ctx); err != nil {
			return nil, err
		}
	}
	return run, nil
}

// split adds a batch's rows to the group of their partition value, a
// contiguous slice at a time.
func (r *rowIngest) split(ctx context.Context, w *tableAppendWriter, partitioner *rowingest.Partitioner, ref rowchannel.BatchRef, rec arrow.RecordBatch, groups map[string]*tableFileRows[rowSlice], order *[]string, name string) error {
	b := &rowingest.Batch{Record: rec, Rows: int(rec.NumRows())}
	if err := partitioner.Assign(b); err != nil {
		return fmt.Errorf("partition batch %d: %w", ref.Sequence, err)
	}
	for start := 0; start < b.Rows; {
		end := start + 1
		for end < b.Rows && b.RowPartition[end] == b.RowPartition[start] {
			end++
		}
		partition := b.Partitions[b.RowPartition[start]]
		key := partitionKey(partition.Values)
		g, ok := groups[key]
		if !ok {
			dir := "data"
			if !w.spec.IsUnpartitioned() {
				dir = path.Join(dir, partition.Path)
			}
			values, rows := partition.Values, &rowSlices{schema: rec.Schema()}
			g = &tableFileRows[rowSlice]{
				w: w, rows: rows, group: key, dir: dir, fileBytes: rowIngestFileBytes,
				partition: func(rowSlice) (map[int]any, string, error) { return values, key, nil },
				append:    func(s rowSlice) error { rows.add(s); return nil },
				name:      func() string { return fmt.Sprintf("%s-%s.parquet", name, uuid.NewString()) },
			}
			groups[key] = g
			*order = append(*order, key)
		}
		slice := rowSlice{rec: rec.NewSlice(int64(start), int64(end)), size: int64(ref.Bytes) * int64(end-start) / int64(b.Rows)}
		if _, err := g.add(ctx, slice); err != nil {
			slice.rec.Release()
			return err
		}
		start = end
	}
	return nil
}

// checkPinned verifies that a batch decodes with the schema and spec the
// table has now: the ones its header pins and its reference names.
func checkPinned(header *rowchannel.BatchHeader, ref rowchannel.BatchRef, schema *iceberg.Schema, spec iceberg.PartitionSpec) error {
	if header.SchemaID != ref.SchemaID || header.SpecID != ref.SpecID {
		return fmt.Errorf("batch %d pins schema %d and spec %d, its reference %d and %d", ref.Sequence, header.SchemaID, header.SpecID, ref.SchemaID, ref.SpecID)
	}
	var pinnedSchema iceberg.Schema
	if err := json.Unmarshal(header.Schema, &pinnedSchema); err != nil {
		return fmt.Errorf("batch %d schema: %w", ref.Sequence, err)
	}
	var pinnedSpec iceberg.PartitionSpec
	if err := json.Unmarshal(header.Spec, &pinnedSpec); err != nil {
		return fmt.Errorf("batch %d partition spec: %w", ref.Sequence, err)
	}
	if pinnedSchema.ID != schema.ID || !pinnedSchema.Equals(schema) || !pinnedSpec.Equals(spec) {
		return fmt.Errorf("%w: batch %d pins a schema %d or spec %d that differs from the table's", errRowIngestSchemaChanged, ref.Sequence, header.SchemaID, header.SpecID)
	}
	return nil
}

// sameColumns reports whether a batch with the columns got holds rows of a
// table with the columns want: the same field IDs and types in the same
// order, and none nullable that the table requires.
func sameColumns(want, got []arrow.Field) bool {
	return slices.EqualFunc(want, got, func(w, g arrow.Field) bool {
		wantID, _ := w.Metadata.GetValue(table.ArrowParquetFieldIDKey)
		gotID, _ := g.Metadata.GetValue(table.ArrowParquetFieldIDKey)
		if wantID != gotID || g.Nullable && !w.Nullable {
			return false
		}
		nested, ok := w.Type.(arrow.NestedType)
		if !ok {
			return arrow.TypeEqual(w.Type, g.Type)
		}
		other, ok := g.Type.(arrow.NestedType)
		return ok && nested.ID() == other.ID() && sameColumns(nested.Fields(), other.Fields())
	})
}

// commit appends w's files in one snapshot whose catalog write moves the
// watermark from watermark to next, under the table lock. It returns the
// files the snapshot holds.
func (r *rowIngest) commit(ctx context.Context, t rowchannel.Table, w *tableAppendWriter, tablePath, metadataFileName string, worker *cluster.LiveLock, watermark, next s3tables.Watermark, first uint64) ([]tableAppendFile, error) {
	lock, err := r.locks.NewBlockingLongLivedLockContext(ctx, t.LockName(), r.owner, 0, rowIngestTableLockWait)
	if err != nil {
		w.remove(w.files)
		return nil, fmt.Errorf("take table lock %s: %w", t.LockName(), err)
	}
	defer lock.Stop()
	w.held = lock
	// A rename claims the table only once its rows are committed, so rows
	// pending under its claim came after it stopped, and running it again
	// waits for them.
	w.pastClaim = renameClaim
	schemaID, specID := w.schema.ID, w.spec.ID()
	properties := map[string]string{
		rowIngestSequencesProperty:   fmt.Sprintf("%d-%d", first, next.Sequence),
		rowIngestIncarnationProperty: t.Incarnation,
	}
	_, kept, err := w.commit(ctx, tablePath, metadataFileName, func(current table.Metadata) error {
		if !worker.IsLocked() || !lock.IsLocked() {
			return fmt.Errorf("%w: %s", errTableLockLost, t.LockName())
		}
		if current.CurrentSchema().ID != schemaID || current.DefaultPartitionSpec() != specID {
			return fmt.Errorf("%w: the table moved to schema %d and spec %d", errRowIngestSchemaChanged, current.CurrentSchema().ID, current.DefaultPartitionSpec())
		}
		return nil
	}, func(table.Metadata) (*tableAppend, error) {
		return &tableAppend{properties: properties, catalog: func(entry *filer_pb.Entry) error {
			return advanceWatermark(entry, t, watermark, next)
		}}, nil
	})
	if err != nil {
		glog.V(1).Infof("row ingest %s: commit through %d: %v", t.Root(), next.Sequence, err)
	}
	return kept, err
}

// advanceWatermark moves the table's committed watermark from expected to
// next, on the catalog entry the snapshot is published by.
func advanceWatermark(entry *filer_pb.Entry, t rowchannel.Table, expected, next s3tables.Watermark) error {
	record, err := rowchannel.ReadRecord(entry)
	if err != nil {
		return err
	}
	if !record.Enabled(entry) || record.Ingest.TableUUID != t.TableUUID || record.Ingest.Incarnation != t.Incarnation {
		return fmt.Errorf("table %s.%s: %w", t.TableUUID, t.Incarnation, errRowIngestNotEnabled)
	}
	if record.Ingest.Watermark != expected {
		return fmt.Errorf("%w: from %d to %d", errRowIngestWatermarkMoved, expected.Sequence, record.Ingest.Watermark.Sequence)
	}
	if err := rowIngestFence(record.Ingest); err != nil {
		return err
	}
	state := record.Ingest
	state.Watermark = next
	data, err := state.Encode()
	if err != nil {
		return err
	}
	entry.Extended[s3tables.ExtendedKeyIngest] = data
	return nil
}

// rowSlice is a contiguous run of one batch's rows of one partition value.
type rowSlice struct {
	rec  arrow.RecordBatch
	size int64
}

// rowSlices buffers the slices of one data file.
type rowSlices struct {
	schema *arrow.Schema
	recs   []arrow.RecordBatch
	rows   int
	size   int64
}

func (s *rowSlices) add(slice rowSlice) {
	s.recs = append(s.recs, slice.rec)
	s.rows += int(slice.rec.NumRows())
	s.size += slice.size
}

func (s *rowSlices) Len() int    { return s.rows }
func (s *rowSlices) Size() int64 { return s.size }

func (s *rowSlices) WriteParquet() ([]byte, error) {
	defer s.release()
	var buf bytes.Buffer
	writer, err := pqarrow.NewFileWriter(s.schema, &buf,
		parquet.NewWriterProperties(parquet.WithCompression(compress.Codecs.Zstd), parquet.WithStats(true)),
		pqarrow.DefaultWriterProps())
	if err != nil {
		return nil, err
	}
	for _, rec := range s.recs {
		if err := writer.WriteBuffered(rec); err != nil {
			writer.Close()
			return nil, err
		}
	}
	if err := writer.Close(); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (s *rowSlices) release() {
	for _, rec := range s.recs {
		rec.Release()
	}
	s.recs, s.rows, s.size = nil, 0, 0
}
