package s3api

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

const rowsIngestTablePath = "/buckets/" + rowsTestBucket + "/ns/ingest"

var rowsIngestTableARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket + "/table/ns/ingest"

// createIngestTable adds the Iceberg v2 table ns/ingest, with columns id
// (required long) and name (optional string), to the test bucket.
func createIngestTable(t *testing.T, client filer_pb.SeaweedFilerClient, name string) {
	t.Helper()
	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
	meta, err := table.NewMetadata(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://"+rowsTestBucket+"/ns/"+name, iceberg.Properties{"format-version": "2"})
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	bucketARN := "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket
	if err := manager.Execute(context.Background(), s3tables.NewManagerClient(client), "CreateTable", &s3tables.CreateTableRequest{
		TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: name, Format: s3tables.FormatIceberg,
		Metadata: &s3tables.TableMetadata{FullMetadata: full},
	}, nil, "owner"); err != nil {
		t.Fatalf("create table %s: %v", name, err)
	}
}

func rowsAvroPayload(t *testing.T, rows ...map[string]any) []byte {
	t.Helper()
	const schema = `{"type":"record","name":"r","fields":[{"name":"id","type":"long"},{"name":"name","type":["null","string"]}]}`
	s, err := avro.Parse(schema)
	if err != nil {
		t.Fatal(err)
	}
	var buf bytes.Buffer
	w, err := ocf.NewWriter(&buf, s, ocf.WithSchema(schema))
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range rows {
		if err := w.Encode(row); err != nil {
			t.Fatal(err)
		}
	}
	if err := w.Close(); err != nil {
		t.Fatal(err)
	}
	return buf.Bytes()
}

func acceptedRows(t *testing.T, got rowsResponse) int64 {
	t.Helper()
	if got.status != http.StatusOK {
		t.Fatalf("PutRows: %d %s", got.status, got.body)
	}
	var put s3tables.PutRowsResponse
	if err := json.Unmarshal(got.body, &put); err != nil {
		t.Fatal(err)
	}
	return put.AcceptedRows
}

func bufferedRows(t *testing.T, got rowsResponse) int64 {
	t.Helper()
	if got.status != http.StatusOK {
		t.Fatalf("GetChannel: %d %s", got.status, got.body)
	}
	var channel s3tables.GetChannelResponse
	if err := json.Unmarshal(got.body, &channel); err != nil {
		t.Fatal(err)
	}
	if channel.State != "active" || channel.ErrorCode != "" {
		t.Fatalf("GetChannel %s", got.body)
	}
	return channel.ApproximateNumberOfBufferedRows
}

// A table with ingestion enabled admits JSON and Avro puts into its channel:
// the reply counts the whole batch, the batch and its reference survive in
// the channel, and GetChannel reports the rows not yet committed.
func TestRowsIngestEnabledTable(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	volume := fs.ServeVolumes(t)
	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	createIngestTable(t, fs.Client, "ingest")
	query := rowsQuery(rowsIngestTableARN)
	ctx := context.Background()

	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":1}\n"))),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not enabled")
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", query)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	tbl, err := rowchannel.Enable(ctx, fs.Client, rowsIngestTablePath, rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatalf("enable: %v", err)
	}
	// The channel is visible only once a batch is admitted.
	requireRowsResponse(t, serveRows(router, newSignedGetChannel(t, "full", query)),
		http.StatusNotFound, s3tables.ErrCodeNotFoundException, "channel does not exist")

	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":1,\"name\":\"a\"}\n{\"id\":2}\n")))); got != 2 {
		t.Fatalf("acceptedRows %d", got)
	}
	avroPayload := rowsAvroPayload(t, map[string]any{"id": int64(3), "name": "c"}, map[string]any{"id": int64(4), "name": nil}, map[string]any{"id": int64(5), "name": "e"})
	r := httptest.NewRequest(http.MethodPost, "http://localhost:8333/tables/rows?"+query, bytes.NewReader(avroPayload))
	r.Header.Set(rowsPayloadFormatHeader, rowsPayloadFormatAvro)
	r.Header.Set(s3_constants.AmzChecksumCRC32, rowsChecksum(ChecksumAlgorithmCRC32, avroPayload))
	signRowsRequest(t, r, "full", bytes.NewReader(avroPayload))
	if got := acceptedRows(t, serveRows(router, r)); got != 3 {
		t.Fatalf("Avro acceptedRows %d", got)
	}
	if got := bufferedRows(t, serveRows(router, newSignedGetChannel(t, "full", query))); got != 5 {
		t.Fatalf("buffered rows %d, want 5", got)
	}

	// A bad final row rejects the whole put; nothing is admitted.
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":6}\n{\"name\":\"no id\"}\n"))),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "row 2")

	in := rowchannel.NewIngester(s3a)
	refs, state, err := in.Refs(ctx, tbl, 0)
	if err != nil {
		t.Fatal(err)
	}
	if state.Head.Sequence != 2 || state.Head.Rows != 5 || len(refs) != 2 || refs[0].Rows != 2 || refs[1].Rows != 3 {
		t.Fatalf("head %+v refs %+v", state.Head, refs)
	}
	_, rec, err := in.ReadBatch(ctx, tbl, refs[1])
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	if rec.NumRows() != 3 || rec.Schema().Field(1).Name != "name" {
		t.Fatalf("Avro batch %v", rec)
	}
	for _, u := range volume.Uploads() {
		if !u.Fsync {
			t.Fatalf("batch chunk %s uploaded without fsync", u.FileID)
		}
	}

	// A commit through sequence 1 leaves the second batch buffered.
	if err := s3tables.MutateCatalogEntry(ctx, fs.Client, rowsIngestTablePath, nil, func(e *filer_pb.Entry) error {
		record, err := rowchannel.ReadRecord(e)
		if err != nil {
			return err
		}
		state := record.Ingest
		state.Watermark = s3tables.Watermark{Sequence: 1, Rows: 2, Bytes: refs[0].Bytes}
		data, err := state.Encode()
		e.Extended[s3tables.ExtendedKeyIngest] = data
		return err
	}); err != nil {
		t.Fatal(err)
	}
	if got := bufferedRows(t, serveRows(router, newSignedGetChannel(t, "full", query))); got != 3 {
		t.Fatalf("buffered rows after a commit %d, want 3", got)
	}
}

// A full ring that cannot be paged throttles puts with
// TooManyRequestsException.
func TestRowsIngestFullRingThrottles(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	fs.ServeVolumes(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	createIngestTable(t, fs.Client, "ingest")
	tbl, err := rowchannel.Enable(context.Background(), fs.Client, rowsIngestTablePath, rowchannel.EnableOptions{Replication: "000", Limits: rowchannel.Limits{RingCapacity: 1}})
	if err != nil {
		t.Fatal(err)
	}
	pages := tbl.Root() + "/pages"
	fs.OnCreate(func(req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if strings.HasPrefix(req.Directory, pages) {
			return &filer_pb.CreateEntryResponse{Error: "pages unavailable", ErrorCode: filer_pb.FilerError_READ_ONLY}, nil
		}
		return nil, nil
	})
	query := rowsQuery(rowsIngestTableARN)
	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":1}\n")))); got != 1 {
		t.Fatalf("acceptedRows %d", got)
	}
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":2}\n"))),
		http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException, "full")

	fs.OnCreate(nil)
	// The next throttled put pages the ring, and the one after it is admitted.
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":2}\n"))),
		http.StatusTooManyRequests, s3tables.ErrCodeTooManyRequestsException, "full")
	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":2}\n")))); got != 1 {
		t.Fatalf("acceptedRows %d", got)
	}
}

// A chunked metadata read ends with the put that asked for it, though the
// volume server never answers.
func TestRowsMetadataReadEndsWithRequest(t *testing.T) {
	s3a, _, fs := newRowsTestServerOnFiler(t)
	stalled := make(chan struct{})
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-stalled:
		}
	}))
	t.Cleanup(volume.Close)
	t.Cleanup(func() { close(stalled) })
	fs.VolumeURL = strings.TrimPrefix(volume.URL, "http://")
	dir := s3tables.GetTableBucketPath(rowsTestBucket) + "/ns/events/metadata"
	if _, err := fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{
		Name:       "v1.metadata.json",
		Chunks:     []*filer_pb.FileChunk{{FileId: "7,01234567", Size: 2}},
		Attributes: &filer_pb.FuseAttributes{FileSize: 2},
	}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := newTableRowIngester(s3a).readMetadataFile(ctx, rowsTestBucket, "s3://"+rowsTestBucket+"/ns/events/metadata/v1.metadata.json")
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil {
			t.Fatal("read a metadata file the volume server never served")
		}
	case <-time.After(10 * time.Second):
		t.Fatal("metadata read still running after its request ended")
	}
}
