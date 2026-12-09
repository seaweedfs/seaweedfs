package rowchannel

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"

	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/ipc"
	"github.com/apache/arrow-go/v18/arrow/memory"
	"github.com/apache/iceberg-go"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// BatchHeaderKey holds a batch file's BatchHeader.
const BatchHeaderKey = s3_constants.ExtS3TablesPrefix + "batch"

// batchFormatVersion is how a batch file is encoded: an Arrow IPC stream of
// one record batch whose fields carry the Iceberg field IDs.
const batchFormatVersion = 1

const batchMime = "application/vnd.apache.arrow.stream"

// Batch is a validated payload to admit.
type Batch struct {
	Schema *iceberg.Schema
	Spec   iceberg.PartitionSpec
	Record arrow.RecordBatch
	// PayloadBytes is the size of the decoded payload.
	PayloadBytes int64
}

// BatchHeader pins how a batch file decodes: the table, the schema and
// partition spec it was validated against, and the stored bytes.
type BatchHeader struct {
	Version      int             `json:"version"`
	TableUUID    string          `json:"tableUuid"`
	Incarnation  string          `json:"incarnation"`
	BatchID      string          `json:"batchId"`
	SchemaID     int             `json:"schemaId"`
	SpecID       int             `json:"specId"`
	Schema       json.RawMessage `json:"schema"`
	Spec         json.RawMessage `json:"spec"`
	Rows         uint64          `json:"rows"`
	Bytes        uint64          `json:"bytes"`
	PayloadBytes int64           `json:"payloadBytes"`
	SHA256       string          `json:"sha256"`
}

// encodeBatch returns b's file bytes and header.
func encodeBatch(t Table, batchID string, b Batch) ([]byte, *BatchHeader, error) {
	var buf bytes.Buffer
	w := ipc.NewWriter(&buf, ipc.WithSchema(b.Record.Schema()), ipc.WithAllocator(memory.DefaultAllocator))
	if err := w.Write(b.Record); err != nil {
		w.Close()
		return nil, nil, fmt.Errorf("encode batch: %w", err)
	}
	if err := w.Close(); err != nil {
		return nil, nil, fmt.Errorf("encode batch: %w", err)
	}
	schema, err := json.Marshal(b.Schema)
	if err != nil {
		return nil, nil, fmt.Errorf("encode schema: %w", err)
	}
	spec, err := json.Marshal(b.Spec)
	if err != nil {
		return nil, nil, fmt.Errorf("encode partition spec: %w", err)
	}
	sum := sha256.Sum256(buf.Bytes())
	return buf.Bytes(), &BatchHeader{
		Version:      batchFormatVersion,
		TableUUID:    t.TableUUID,
		Incarnation:  t.Incarnation,
		BatchID:      batchID,
		SchemaID:     b.Schema.ID,
		SpecID:       b.Spec.ID(),
		Schema:       schema,
		Spec:         spec,
		Rows:         uint64(b.Record.NumRows()),
		Bytes:        uint64(buf.Len()),
		PayloadBytes: b.PayloadBytes,
		SHA256:       hex.EncodeToString(sum[:]),
	}, nil
}

// ReadBatch returns a published batch's header and record batch, checked
// against its reference. The caller releases the record.
func (in *Ingester) ReadBatch(ctx context.Context, t Table, ref BatchRef) (*BatchHeader, arrow.RecordBatch, error) {
	entry, data, err := in.readFile(ctx, t.batchesDir(), ref.BatchID)
	if err != nil {
		return nil, nil, err
	}
	var header BatchHeader
	if err := json.Unmarshal(entry.Extended[BatchHeaderKey], &header); err != nil {
		return nil, nil, fmt.Errorf("batch %s header: %w", ref.BatchID, err)
	}
	sum := sha256.Sum256(data)
	switch {
	case header.Version != batchFormatVersion:
		return nil, nil, fmt.Errorf("batch %s: format version %d", ref.BatchID, header.Version)
	case header.TableUUID != t.TableUUID || header.Incarnation != t.Incarnation || header.BatchID != ref.BatchID:
		return nil, nil, fmt.Errorf("batch %s belongs to %s.%s", ref.BatchID, header.TableUUID, header.Incarnation)
	case header.SHA256 != hex.EncodeToString(sum[:]) || header.Bytes != uint64(len(data)) || header.Bytes != ref.Bytes:
		return nil, nil, fmt.Errorf("batch %s: content does not match its checksum", ref.BatchID)
	case header.Rows != ref.Rows:
		return nil, nil, fmt.Errorf("batch %s: %d rows, its reference says %d", ref.BatchID, header.Rows, ref.Rows)
	case header.SchemaID != ref.SchemaID || header.SpecID != ref.SpecID:
		return nil, nil, fmt.Errorf("batch %s: schema %d spec %d, its reference says schema %d spec %d", ref.BatchID, header.SchemaID, header.SpecID, ref.SchemaID, ref.SpecID)
	}
	reader, err := ipc.NewReader(bytes.NewReader(data), ipc.WithAllocator(memory.DefaultAllocator))
	if err != nil {
		return nil, nil, fmt.Errorf("batch %s: %w", ref.BatchID, err)
	}
	defer reader.Release()
	if !reader.Next() {
		if err := reader.Err(); err != nil {
			return nil, nil, fmt.Errorf("batch %s: %w", ref.BatchID, err)
		}
		return nil, nil, fmt.Errorf("batch %s holds no record batch", ref.BatchID)
	}
	record := reader.RecordBatch()
	record.Retain()
	if uint64(record.NumRows()) != header.Rows {
		record.Release()
		return nil, nil, fmt.Errorf("batch %s: %d rows decoded, %d expected", ref.BatchID, record.NumRows(), header.Rows)
	}
	return &header, record, nil
}

func randomID() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		panic(fmt.Sprintf("crypto/rand: %v", err))
	}
	return hex.EncodeToString(b)
}
