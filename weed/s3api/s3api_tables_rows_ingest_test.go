package s3api

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowchannel"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/rowingest"
	"github.com/twmb/avro"
	"github.com/twmb/avro/ocf"
)

const rowsIngestTablePath = "/buckets/" + rowsTestBucket + "/ns/ingest"

var rowsIngestTableARN = "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket + "/table/ns/ingest"

// createIngestTable adds the Iceberg v2 table ns/ingest, with columns id
// (required long) and name (optional string), to the test bucket.
func createIngestTable(t *testing.T, client filer_pb.SeaweedFilerClient, name string) {
	t.Helper()
	createRowsTable(t, client, name, uuid.New(), iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	))
}

func createRowsTable(t *testing.T, client filer_pb.SeaweedFilerClient, name string, tableUUID uuid.UUID, schema *iceberg.Schema) {
	t.Helper()
	meta, err := table.NewMetadataWithUUID(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://"+rowsTestBucket+"/ns/"+name, iceberg.Properties{"format-version": "2"}, tableUUID)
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

// evolveIngestTable adds the optional string column extra to ns/ingest
// through UpdateTable, which runs the closing handshake. commit stands in
// for the row-ingest worker while the handshake waits.
func evolveIngestTable(t *testing.T, client filer_pb.SeaweedFilerClient, commit func()) error {
	t.Helper()
	ctx := context.Background()
	entry, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/" + rowsTestBucket + "/ns", Name: "ingest"})
	if err != nil {
		t.Fatal(err)
	}
	record, err := rowchannel.ReadRecord(entry.Entry)
	if err != nil {
		t.Fatal(err)
	}
	base, err := table.ParseMetadataBytes(record.FullMetadata)
	if err != nil {
		t.Fatal(err)
	}
	builder, err := table.MetadataBuilderFromBase(base, "")
	if err != nil {
		t.Fatal(err)
	}
	evolved := iceberg.NewSchema(1, append(base.CurrentSchema().Fields(),
		iceberg.NestedField{ID: 3, Name: "extra", Type: iceberg.PrimitiveTypes.String})...)
	if err := builder.AddSchema(evolved); err != nil {
		t.Fatal(err)
	}
	if err := builder.SetCurrentSchemaID(1); err != nil {
		t.Fatal(err)
	}
	meta, err := builder.Build()
	if err != nil {
		t.Fatal(err)
	}
	return updateIngestTable(t, client, meta, commit)
}

// updateIngestTable replaces the Iceberg metadata of ns/ingest through
// UpdateTable.
func updateIngestTable(t *testing.T, client filer_pb.SeaweedFilerClient, meta table.Metadata, commit func()) error {
	t.Helper()
	ctx := context.Background()
	entry, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/" + rowsTestBucket + "/ns", Name: "ingest"})
	if err != nil {
		t.Fatal(err)
	}
	full, err := json.Marshal(meta)
	if err != nil {
		t.Fatal(err)
	}
	var stored struct {
		VersionToken string `json:"versionToken"`
	}
	if err := json.Unmarshal(entry.Entry.Extended[s3tables.ExtendedKeyMetadata], &stored); err != nil {
		t.Fatal(err)
	}
	if commit != nil {
		go commit()
	}
	manager := s3tables.NewManager()
	manager.SetTrusted(true)
	return manager.Execute(ctx, s3tables.NewManagerClient(client), "UpdateTable", &s3tables.UpdateTableRequest{
		TableBucketARN: "arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket,
		Namespace:      []string{"ns"}, Name: "ingest",
		VersionToken: stored.VersionToken,
		Metadata:     &s3tables.TableMetadata{FullMetadata: full},
	}, nil, "owner")
}

// commitIngestRows moves the watermark of ns/ingest to the channel's head,
// as the row-ingest worker's commit does.
func commitIngestRows(t *testing.T, fs filer_pb.SeaweedFilerClient, in *rowchannel.Ingester, tbl rowchannel.Table) {
	t.Helper()
	state, _, err := in.Read(context.Background(), tbl)
	if err != nil {
		t.Error(err)
		return
	}
	err = s3tables.MutateCatalogEntry(context.Background(), fs, rowsIngestTablePath, nil, func(e *filer_pb.Entry) error {
		record, err := rowchannel.ReadRecord(e)
		if err != nil {
			return err
		}
		ingest := record.Ingest
		ingest.Watermark = s3tables.Watermark{Sequence: state.Head.Sequence, Rows: state.Head.Rows, Bytes: state.Head.Bytes}
		data, err := ingest.Encode()
		e.Extended[s3tables.ExtendedKeyIngest] = data
		return err
	})
	if err != nil {
		t.Error(err)
	}
}

// A schema change on an ingesting table lands only after the rows admitted
// under the old schema are committed; puts then validate against the new
// schema, and a put that read the catalog before the change but the channel
// after it is turned away with 503 instead of admitting rows of a replaced
// schema.
func TestRowsIngestSchemaChangeHandshake(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	fs.ServeVolumes(t)
	addRowsIdentity(s3a, "full", append(append([]Action{}, rowsTestPutActions...), s3_constants.S3TABLES_ACTION_GET_CHANNEL)...)
	createIngestTable(t, fs.Client, "ingest")
	ctx := context.Background()
	tbl, err := rowchannel.Enable(ctx, fs.Client, rowsIngestTablePath, rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatal(err)
	}
	query := rowsQuery(rowsIngestTableARN)
	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":1}\n")))); got != 1 {
		t.Fatalf("acceptedRows %d", got)
	}
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":2,\"extra\":\"x\"}\n"))),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "not in the table schema")
	stale, err := filer_pb.LookupEntry(ctx, fs.Client, &filer_pb.LookupDirectoryEntryRequest{Directory: "/buckets/" + rowsTestBucket + "/ns", Name: "ingest"})
	if err != nil {
		t.Fatal(err)
	}

	in := rowchannel.NewIngester(s3a)
	saved := s3tables.IngestDrainWait
	s3tables.IngestDrainWait = 300 * time.Millisecond
	err = evolveIngestTable(t, fs.Client, nil)
	s3tables.IngestDrainWait = saved
	if err == nil || !strings.Contains(err.Error(), "not committed") {
		t.Fatalf("schema change with a row pending: %v", err)
	}
	if err := evolveIngestTable(t, fs.Client, func() {
		time.Sleep(200 * time.Millisecond)
		commitIngestRows(t, fs.Client, in, tbl)
	}); err != nil {
		t.Fatalf("schema change: %v", err)
	}
	refs, _, err := in.Refs(ctx, tbl, 0)
	if err != nil || len(refs) != 1 || refs[0].SchemaID != 0 {
		t.Fatalf("refs %+v: %v", refs, err)
	}

	// The put validated against the catalog read before the change.
	r := newSignedPutRows(t, "full", query, []byte("{\"id\":3}\n"))
	_, err = newTableRowIngester(s3a).PutRows(r, &s3tables.IngestTable{ARN: rowsIngestTableARN, Entry: stale.Entry}, "", rowsPayloadFormatJSON, []byte("{\"id\":3}\n"))
	var rowsErr *rowsError
	if !errors.As(err, &rowsErr) || rowsErr.status != http.StatusServiceUnavailable || rowsErr.code != s3tables.ErrCodeServiceUnavailableException {
		t.Fatalf("put on a catalog read before the change: %v", err)
	}

	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":2,\"extra\":\"x\"}\n")))); got != 1 {
		t.Fatalf("acceptedRows %d", got)
	}
	refs, _, err = in.Refs(ctx, tbl, 1)
	if err != nil || len(refs) != 1 || refs[0].SchemaID != 1 {
		t.Fatalf("refs after the change %+v: %v", refs, err)
	}
	if got := bufferedRows(t, serveRows(router, newSignedGetChannel(t, "full", query))); got != 1 {
		t.Fatalf("buffered rows %d", got)
	}
}

// requireLastBatch verifies that the last batch admitted to tbl holds the
// columns of schema under their field IDs.
func requireLastBatch(t *testing.T, in *rowchannel.Ingester, tbl rowchannel.Table, schema *iceberg.Schema) {
	t.Helper()
	refs, _, err := in.Refs(context.Background(), tbl, 0)
	if err != nil || len(refs) == 0 {
		t.Fatalf("refs %+v: %v", refs, err)
	}
	_, rec, err := in.ReadBatch(context.Background(), tbl, refs[len(refs)-1])
	if err != nil {
		t.Fatal(err)
	}
	defer rec.Release()
	v, err := rowingest.NewValidator(schema)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Schema().Equal(v.ArrowSchema()) {
		t.Fatalf("batch of %s holds\n%s\nwant\n%s", tbl.Root(), rec.Schema(), v.ArrowSchema())
	}
}

// Table UUIDs and schema IDs come from clients, so two tables may share
// them. A put decodes with the schema of the table it names.
func TestRowsIngestTablesSharingAUUID(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	fs.ServeVolumes(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	id := uuid.New()
	schemas := map[string]*iceberg.Schema{
		"ingest": iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "city", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 2, Name: "country", Type: iceberg.PrimitiveTypes.String}),
		"other": iceberg.NewSchema(0,
			iceberg.NestedField{ID: 1, Name: "country", Type: iceberg.PrimitiveTypes.String},
			iceberg.NestedField{ID: 2, Name: "city", Type: iceberg.PrimitiveTypes.String}),
	}
	in := rowchannel.NewIngester(s3a)
	for _, name := range []string{"other", "ingest"} {
		createRowsTable(t, fs.Client, name, id, schemas[name])
		tbl, err := rowchannel.Enable(context.Background(), fs.Client, "/buckets/"+rowsTestBucket+"/ns/"+name, rowchannel.EnableOptions{Replication: "000"})
		if err != nil {
			t.Fatal(err)
		}
		if tbl.TableUUID != id.String() {
			t.Fatalf("channel of table %s, want %s", tbl.TableUUID, id)
		}
		query := rowsQuery("arn:aws:s3tables:us-east-1:000000000000:bucket/" + rowsTestBucket + "/table/ns/" + name)
		if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"city\":\"a\",\"country\":\"b\"}\n")))); got != 1 {
			t.Fatalf("acceptedRows %d", got)
		}
		requireLastBatch(t, in, tbl, schemas[name])
	}
}

// An update may give a schema ID other columns; the next put decodes with them.
func TestRowsIngestSchemaIDWithOtherColumns(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	fs.ServeVolumes(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	createIngestTable(t, fs.Client, "ingest")
	tbl, err := rowchannel.Enable(context.Background(), fs.Client, rowsIngestTablePath, rowchannel.EnableOptions{Replication: "000"})
	if err != nil {
		t.Fatal(err)
	}
	query := rowsQuery(rowsIngestTableARN)
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("not a row\n"))),
		http.StatusBadRequest, s3tables.ErrCodeBadRequestException, "")

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.String, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String})
	meta, err := table.NewMetadataWithUUID(schema, iceberg.UnpartitionedSpec, table.UnsortedSortOrder, "s3://"+rowsTestBucket+"/ns/ingest", iceberg.Properties{"format-version": "2"}, uuid.MustParse(tbl.TableUUID))
	if err != nil {
		t.Fatal(err)
	}
	if err := updateIngestTable(t, fs.Client, meta, nil); err != nil {
		t.Fatal(err)
	}
	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":\"7\",\"name\":\"x\"}\n")))); got != 1 {
		t.Fatalf("acceptedRows %d", got)
	}
	requireLastBatch(t, rowchannel.NewIngester(s3a), tbl, schema)
}

// A delete that stopped after claiming the table leaves its record claimed,
// and the channel may reopen once its fence is recovered. No commit lands on
// that record, so a put is turned away with 503 rather than admitting rows
// that the retried delete discards.
func TestRowsIngestRefusesATableADeleteClaimed(t *testing.T) {
	s3a, router, fs := newRowsTestServerOnFiler(t)
	fs.ServeVolumes(t)
	addRowsIdentity(s3a, "full", rowsTestPutActions...)
	createIngestTable(t, fs.Client, "ingest")
	ctx := context.Background()
	if _, err := rowchannel.Enable(ctx, fs.Client, rowsIngestTablePath, rowchannel.EnableOptions{Replication: "000"}); err != nil {
		t.Fatal(err)
	}
	setClaim := func(claim string) {
		t.Helper()
		if err := s3tables.MutateCatalogEntry(ctx, fs.Client, rowsIngestTablePath, nil, func(e *filer_pb.Entry) error {
			if claim == "" {
				delete(e.Extended, s3tables.ExtendedKeyDeleting)
			} else {
				e.Extended[s3tables.ExtendedKeyDeleting] = []byte(claim)
			}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	query := rowsQuery(rowsIngestTableARN)

	setClaim("delete")
	requireRowsResponse(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":1}\n"))),
		http.StatusServiceUnavailable, s3tables.ErrCodeServiceUnavailableException, "retry later")

	// a stopped rename waits for the rows it meets when run again
	setClaim("rename")
	if got := acceptedRows(t, serveRows(router, newSignedPutRows(t, "full", query, []byte("{\"id\":1}\n")))); got != 1 {
		t.Fatalf("acceptedRows under a rename claim %d", got)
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
