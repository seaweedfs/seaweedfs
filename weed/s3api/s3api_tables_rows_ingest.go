package s3api

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"net/http"
	"path"
	"strings"

	"github.com/apache/iceberg-go/table"
	lru "github.com/hashicorp/golang-lru/v2"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
)

// rowsMetadataMaxBytes bounds an Iceberg metadata file read for a put.
const rowsMetadataMaxBytes = 64 << 20

const rowsChannelActive = "active"

// tableRowIngester admits rows into the channel of a table that has row
// ingestion enabled. A put on any other table is refused, and it has no
// channel.
type tableRowIngester struct {
	s3a       *S3ApiServer
	validator *rowingest.Cache
	channels  *rowchannel.Ingester
	metadata  *lru.Cache[rowchannel.Table, *rowsMetadata]
}

// rowsMetadata is parsed table metadata, kept while its source is unchanged.
type rowsMetadata struct {
	sum      [sha256.Size]byte
	metadata table.Metadata
}

func newTableRowIngester(s3a *S3ApiServer) *tableRowIngester {
	metadata, _ := lru.New[rowchannel.Table, *rowsMetadata](256)
	return &tableRowIngester{
		s3a:       s3a,
		validator: rowingest.NewCache(0),
		channels:  rowchannel.NewIngester(s3a),
		metadata:  metadata,
	}
}

func rowsNotEnabled() error {
	return badRowsRequest("row ingestion is not enabled for this table")
}

func rowsChannelMissing() error {
	return &rowsError{status: http.StatusNotFound, code: s3tables.ErrCodeNotFoundException, message: "channel does not exist"}
}

func (ri *tableRowIngester) PutRows(r *http.Request, it *s3tables.IngestTable, _ string, format string, payload []byte) (int64, error) {
	ctx := r.Context()
	record, err := rowchannel.ReadRecord(it.Entry)
	if err != nil || !record.Enabled(it.Entry) {
		return 0, rowsNotEnabled()
	}
	t := record.Table()
	state, _, err := ri.channels.Read(ctx, t)
	if err != nil {
		return 0, admissionError(err)
	}
	// The schema validated against is the catalog's at the channel's epoch:
	// a catalog read before a closing handshake that has since reopened the
	// channel may hold a schema the change replaced.
	if fence := record.Ingest.Fence; state.State != rowchannel.StateOpen || fence.State != s3tables.FenceOpen || fence.Epoch != state.Epoch {
		return 0, admissionError(rowchannel.ErrClosed)
	}
	// no commit lands on a table a delete claimed, so its rows would never publish
	if s3tables.IsDeleteClaim(it.Entry.Extended[s3tables.ExtendedKeyDeleting]) {
		return 0, admissionError(rowchannel.ErrClosed)
	}
	bucket, _, _, err := s3tables.ParseTableFromARN(it.ARN)
	if err != nil {
		return 0, err
	}
	current, err := ri.tableMetadata(ctx, bucket, record)
	if err != nil {
		return 0, err
	}
	metadata := current.metadata
	if v := metadata.FormatVersion(); v != 2 {
		return 0, badRowsRequest("row ingestion supports Iceberg v2 tables; this table is v%d", v)
	}
	target := rowingest.Table{Incarnation: t.Incarnation, MetadataSum: current.sum, Schema: metadata.CurrentSchema(), Spec: metadata.PartitionSpec()}
	if _, err := ri.validator.Validator(target); err != nil {
		return 0, badRowsRequest("the table schema is not supported for row ingestion: %v", err)
	}
	if _, err := ri.validator.Partitioner(target); err != nil {
		return 0, badRowsRequest("the table partition spec is not supported for row ingestion: %v", err)
	}
	batch, err := ri.validator.Decode(target, rowingest.Format(format), payload)
	if err != nil {
		var rowErr *rowingest.Error
		if errors.As(err, &rowErr) {
			return 0, badRowsRequest("%s", rowErr.Error())
		}
		return 0, err
	}
	defer batch.Release()
	if _, err := ri.channels.Admit(ctx, t, state.Generation, rowchannel.Batch{
		Schema:       target.Schema,
		Spec:         target.Spec,
		Record:       batch.Record,
		PayloadBytes: batch.Bytes,
	}); err != nil {
		return 0, admissionError(err)
	}
	return int64(batch.Rows), nil
}

// GetChannel reports the channel head against the committed watermark: the
// catalog entry is read first, then the channel. A head behind the
// watermark was read across a commit, so both are read again.
func (ri *tableRowIngester) GetChannel(r *http.Request, it *s3tables.IngestTable, _ string) (*s3tables.GetChannelResponse, error) {
	ctx := r.Context()
	entry := it.Entry
	for attempt := 0; ; attempt++ {
		record, err := rowchannel.ReadRecord(entry)
		if err != nil || !record.Enabled(entry) {
			return nil, rowsChannelMissing()
		}
		state, _, err := ri.channels.Read(ctx, record.Table())
		if errors.Is(err, rowchannel.ErrNotEnabled) {
			return nil, rowsChannelMissing()
		}
		if err != nil {
			return nil, err
		}
		if !state.Admitted() || state.State == rowchannel.StateDeleting {
			return nil, rowsChannelMissing()
		}
		watermark := record.Ingest.Watermark
		if state.Head.Sequence >= watermark.Sequence && state.Head.Rows >= watermark.Rows {
			return &s3tables.GetChannelResponse{State: rowsChannelActive, ApproximateNumberOfBufferedRows: int64(state.Head.Rows - watermark.Rows)}, nil
		}
		if attempt == 2 {
			return &s3tables.GetChannelResponse{State: rowsChannelActive}, nil
		}
		if entry, err = ri.lookupTable(ctx, it.ARN); err != nil {
			if errors.Is(err, filer_pb.ErrNotFound) {
				return nil, rowsChannelMissing()
			}
			return nil, err
		}
	}
}

func (ri *tableRowIngester) lookupTable(ctx context.Context, arn string) (*filer_pb.Entry, error) {
	bucket, namespace, name, err := s3tables.ParseTableFromARN(arn)
	if err != nil {
		return nil, err
	}
	var entry *filer_pb.Entry
	err = ri.s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: s3tables.GetNamespacePath(bucket, namespace),
			Name:      name,
		})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	return entry, err
}

// admissionError answers a failed admission: a full channel is throttled,
// one not admitting asks for a retry, anything else is a server fault. A
// channel closed by a closing handshake answers 503 ServiceUnavailable,
// the one retryable error the PutRows model lists; it has no
// InvalidStateException or ConflictException.
func admissionError(err error) error {
	switch {
	case errors.Is(err, rowchannel.ErrNotEnabled):
		return rowsNotEnabled()
	case errors.Is(err, rowchannel.ErrThrottled):
		return &rowsError{status: http.StatusTooManyRequests, code: s3tables.ErrCodeTooManyRequestsException, message: rowchannel.ErrThrottled.Error()}
	case errors.Is(err, rowchannel.ErrClosed), errors.Is(err, rowchannel.ErrRevoked):
		return &rowsError{status: http.StatusServiceUnavailable, code: s3tables.ErrCodeServiceUnavailableException, message: "the channel is not admitting rows; retry later"}
	}
	return err
}

// tableMetadata returns the table's current Iceberg metadata: the copy its
// record keeps, else the file its metadata location names in its bucket.
func (ri *tableRowIngester) tableMetadata(ctx context.Context, bucket string, record *rowchannel.Record) (*rowsMetadata, error) {
	source := []byte(record.FullMetadata)
	if len(source) == 0 || string(source) == "null" {
		var err error
		if source, err = ri.readMetadataFile(ctx, bucket, record.MetadataLocation); err != nil {
			return nil, err
		}
	}
	key := record.Table()
	sum := sha256.Sum256(source)
	if cached, ok := ri.metadata.Get(key); ok && cached.sum == sum {
		return cached, nil
	}
	metadata, err := s3tables.ParseTableMetadata(source)
	if err != nil {
		return nil, fmt.Errorf("parse table metadata: %w", err)
	}
	parsed := &rowsMetadata{sum: sum, metadata: metadata}
	ri.metadata.Add(key, parsed)
	return parsed, nil
}

func (ri *tableRowIngester) readMetadataFile(ctx context.Context, bucket, location string) ([]byte, error) {
	key, ok := strings.CutPrefix(location, "s3://"+bucket+"/")
	if !ok || key == "" {
		return nil, badRowsRequest("the table has no Iceberg metadata")
	}
	fullPath := path.Join(s3tables.GetTableBucketPath(bucket), key)
	var entry *filer_pb.Entry
	err := ri.s3a.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: path.Dir(fullPath), Name: path.Base(fullPath)})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("read table metadata %s: %w", location, err)
	}
	if size := filer.FileSize(entry); size > rowsMetadataMaxBytes {
		return nil, fmt.Errorf("table metadata %s is %d bytes", location, size)
	}
	content := entry.Content
	if len(content) == 0 {
		reader := filer.NewChunkStreamReaderFromLookup(ctx, filer.LookupFn(ri.s3a), entry.GetChunks())
		defer reader.Close()
		if content, err = io.ReadAll(reader); err != nil {
			return nil, err
		}
	}
	return s3_sse.MaybeDecryptContent(ctx, content, entry)
}
