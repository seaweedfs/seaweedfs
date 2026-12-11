package iceberg

import (
	"errors"
	"strings"
	"testing"

	"github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// A caller inside the cluster creates a table through the same path a REST
// create takes and loads it back.
func TestCreateTableInProcess(t *testing.T) {
	filer := s3tablestest.Start(t)
	server := NewServer(s3tables.NewManagerClient(filer.Client), nil)
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, "whouse")
	if err != nil {
		t.Fatal(err)
	}
	mgrClient := s3tables.NewManagerClient(filer.Client)
	if err := admin.Execute(t.Context(), mgrClient, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "whouse", Format: s3tables.FormatIceberg}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.Execute(t.Context(), mgrClient, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}}, nil, ""); err != nil {
		t.Fatal(err)
	}

	schema := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "day", Type: iceberg.PrimitiveTypes.TimestampTz, Required: true},
	)
	spec := iceberg.NewPartitionSpec(iceberg.PartitionField{SourceIDs: []int{2}, FieldID: 1000, Name: "day", Transform: iceberg.DayTransform{}})
	order, err := table.NewSortOrder(1, []table.SortField{{SourceIDs: []int{1}, Transform: iceberg.IdentityTransform{}, Direction: table.SortASC, NullOrder: table.NullsFirst}})
	if err != nil {
		t.Fatal(err)
	}
	req := CreateTableRequest{
		Name:          "events",
		Schema:        schema,
		PartitionSpec: &iceberg.UnboundPartitionSpec{PartitionSpec: spec},
		WriteOrder:    &table.UnboundSortOrder{SortOrder: order},
		Properties:    iceberg.Properties{"owner.tag": "x"},
	}

	location, created, err := server.CreateTable(t.Context(), "whouse", []string{"ns"}, req, "")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(location, "s3://whouse/ns/events-") || !strings.HasSuffix(location, "/metadata/v1.metadata.json") {
		t.Fatalf("metadata location %s", location)
	}

	loadedLocation, loaded, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, "events", "")
	if err != nil {
		t.Fatal(err)
	}
	if loadedLocation != location || loaded.TableUUID() != created.TableUUID() {
		t.Fatalf("loaded %s %s, created %s %s", loadedLocation, loaded.TableUUID(), location, created.TableUUID())
	}
	loadedSpec := loaded.PartitionSpec()
	if loaded.Properties()["owner.tag"] != "x" || loadedSpec.NumFields() != 1 || loaded.SortOrder().Len() != 1 {
		t.Fatalf("loaded properties %v spec %v order %v", loaded.Properties(), loadedSpec, loaded.SortOrder())
	}

	var reqErr *icebergRequestError
	if _, _, err := server.CreateTable(t.Context(), "whouse", []string{"ns"}, req, ""); !errors.As(err, &reqErr) || reqErr.errType != "AlreadyExistsException" {
		t.Fatalf("second create: %v", err)
	}
	var tableErr *s3tables.S3TablesError
	if _, _, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, "missing", ""); !errors.As(err, &tableErr) || tableErr.Type != s3tables.ErrCodeNoSuchTable {
		t.Fatalf("load of a missing table: %v", err)
	}
	if _, _, err := server.CreateTable(t.Context(), "whouse", []string{"nope"}, req, ""); !errors.As(err, &reqErr) || reqErr.errType != "NoSuchNamespaceException" {
		t.Fatalf("create in a missing namespace: %v", err)
	}
	stage := req
	stage.StageCreate = true
	if _, _, err := server.CreateTable(t.Context(), "whouse", []string{"ns"}, stage, ""); err == nil {
		t.Fatal("stage-create registered a table")
	}
}

// A table created through the S3 Tables API with a schema loads with that
// schema and keeps its UUID from one load to the next.
func TestS3TablesCreatedTableLoadsItsSchema(t *testing.T) {
	filer := s3tablestest.Start(t)
	server := NewServer(s3tables.NewManagerClient(filer.Client), nil)
	admin := s3tables.NewManager()
	admin.SetTrusted(true)
	arn, err := s3tables.BuildBucketARN(s3tables.DefaultRegion, s3tables.DefaultAccountID, "whouse")
	if err != nil {
		t.Fatal(err)
	}
	mgrClient := s3tables.NewManagerClient(filer.Client)
	if err := admin.Execute(t.Context(), mgrClient, "CreateTableBucket", &s3tables.CreateTableBucketRequest{Name: "whouse", Format: s3tables.FormatIceberg}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.Execute(t.Context(), mgrClient, "CreateNamespace", &s3tables.CreateNamespaceRequest{TableBucketARN: arn, Namespace: []string{"ns"}}, nil, ""); err != nil {
		t.Fatal(err)
	}
	if err := admin.Execute(t.Context(), mgrClient, "CreateTable", &s3tables.CreateTableRequest{
		TableBucketARN: arn,
		Namespace:      []string{"ns"},
		Name:           "typed",
		Format:         s3tables.FormatIceberg,
		Metadata: &s3tables.TableMetadata{Iceberg: &s3tables.IcebergMetadata{Schema: s3tables.IcebergSchema{Fields: []s3tables.IcebergSchemaField{
			{Name: "id", Type: "long", Required: true},
			{Name: "name", Type: "string"},
		}}}},
	}, nil, ""); err != nil {
		t.Fatal(err)
	}

	_, first, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, "typed", "")
	if err != nil {
		t.Fatal(err)
	}
	want := iceberg.NewSchema(0,
		iceberg.NestedField{ID: 1, Name: "id", Type: iceberg.PrimitiveTypes.Int64, Required: true},
		iceberg.NestedField{ID: 2, Name: "name", Type: iceberg.PrimitiveTypes.String},
	)
	if !first.CurrentSchema().Equals(want) || first.LastColumnID() != 2 {
		t.Fatalf("loaded schema %v last column id %d, want %v", first.CurrentSchema(), first.LastColumnID(), want)
	}
	_, second, err := server.LoadTable(t.Context(), "whouse", []string{"ns"}, "typed", "")
	if err != nil {
		t.Fatal(err)
	}
	if second.TableUUID() != first.TableUUID() {
		t.Fatalf("table uuid changed between loads: %s then %s", first.TableUUID(), second.TableUUID())
	}
}
