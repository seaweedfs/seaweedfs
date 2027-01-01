package s3tables

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"path"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

func renameLocation(rel string) string {
	return "s3://" + renameTestBucket + "/" + rel
}

// A table's files belong to one catalog record. A create, register, update or
// view naming a location at, under or above another record's files is refused,
// and so is one naming the files a renamed table left under its old name.
func TestLocationOwnedByOneRecord(t *testing.T) {
	fs, m := startRenameManager(t)
	bucketARN := mustBucketARN(t)
	requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: bucketARN, Namespace: []string{"ns2"}})
	requireOK(t, m, fs, "CreateTable", &CreateTableRequest{
		TableBucketARN:   bucketARN,
		Namespace:        []string{"ns"},
		Name:             "own",
		Format:           FormatIceberg,
		MetadataLocation: renameLocation("ns/own/metadata/v1.metadata.json"),
	})

	refused := func(t *testing.T, want int, code, operation string, input interface{}) {
		t.Helper()
		status, resp := runHandler(t, m, fs.Client, operation, input)
		assert.Equal(t, want, status, "%s: %+v", operation, resp)
		assert.Equal(t, code, resp.Type)
		assert.NotContains(t, resp.Message, "ns/t")
	}
	checkRefusals := func(t *testing.T) {
		for _, c := range []struct {
			location string
			status   int
			code     string
		}{
			{"ns/t/metadata/v3.metadata.json", http.StatusConflict, ErrCodeConflict},
			{"ns/t/data/part/metadata/v1.metadata.json", http.StatusConflict, ErrCodeConflict},
			// the namespace's own directory, which holds every record's files
			{"ns/metadata/v1.metadata.json", http.StatusBadRequest, ErrCodeInvalidRequest},
		} {
			location := c.location
			refused(t, c.status, c.code, "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "alias", Format: FormatIceberg, MetadataLocation: renameLocation(location)})
			refused(t, c.status, c.code, "RegisterTable", &RegisterTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "alias", MetadataLocation: renameLocation(location)})
			refused(t, c.status, c.code, "CreateView", &CreateViewRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "alias", MetadataLocation: renameLocation(location)})
			// the catalog refuses any update that moves a record's root (ErrLocationMove), before it looks at who holds the new one
			status, resp := runHandler(t, m, fs.Client, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "own", MetadataVersion: 2, MetadataLocation: renameLocation(location)})
			assert.Equal(t, http.StatusBadRequest, status, "UpdateTable: %+v", resp)
			assert.NotContains(t, resp.Message, "ns/t")
		}
		assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "alias"))
	}

	t.Run("live table", checkRefusals)

	requireOK(t, m, fs, "RenameTable", &RenameTableRequest{
		TableBucketARN:  bucketARN,
		SourceNamespace: []string{"ns"},
		SourceName:      "t",
		DestNamespace:   []string{"ns2"},
		DestName:        "t",
	})
	t.Run("renamed table", checkRefusals)

	t.Run("free locations", func(t *testing.T) {
		requireOK(t, m, fs, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "own", MetadataVersion: 2, MetadataLocation: renameLocation("ns/own/metadata/v2.metadata.json")})
		requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t2", Format: FormatIceberg, MetadataLocation: renameLocation("ns/t2/metadata/v1.metadata.json")})
		requireOK(t, m, fs, "RegisterTable", &RegisterTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t3", MetadataLocation: renameLocation("ns/t3/metadata/v1.metadata.json")})
	})
}

// A drop of a record that shares its files with another is refused, so the
// other record keeps them.
func TestDeleteTableKeepsSharedFiles(t *testing.T) {
	fs, m := startRenameManager(t)
	aliasMeta, err := json.Marshal(tableMetadataInternal{
		Name:             "alias",
		Namespace:        "ns",
		Format:           FormatIceberg,
		OwnerAccountID:   DefaultAccountID,
		MetadataVersion:  3,
		MetadataLocation: renameLocation("ns/t/metadata/v3.metadata.json"),
	})
	require.NoError(t, err)
	fs.Put(GetNamespacePath(renameTestBucket, "ns"), "alias", map[string][]byte{
		ExtendedKeyMetadata:  aliasMeta,
		ExtendedKeyEntryType: []byte(EntryTypeTable),
	})

	for _, name := range []string{"alias", "t"} {
		status, resp := runHandler(t, m, fs.Client, "DeleteTable", deleteTableRequest(t, name))
		assert.Equal(t, http.StatusConflict, status, "%s: %+v", name, resp)
	}
	tablePath := GetTablePath(renameTestBucket, "ns", "t")
	assert.NotNil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"))
	assert.NotNil(t, fs.Get(path.Join(tablePath, "metadata"), "v3.metadata.json"))
}

// rootRaceClient lands a rival record over the same root the moment a write
// reaches the record at dir/name, the way a second create that read the root
// free before this record existed publishes its own.
type rootRaceClient struct {
	filer_pb.SeaweedFilerClient
	f        *s3tablestest.MemFiler
	dir      string
	name     string
	location string
	planted  bool
	then     func()
}

func (c *rootRaceClient) plant() {
	if c.planted {
		return
	}
	c.planted = true
	if c.then != nil {
		defer c.then()
	}
	rival, _ := json.Marshal(tableMetadataInternal{Name: "rival", Namespace: "ns", Format: FormatIceberg, MetadataLocation: c.location})
	c.f.Put(c.dir, "rival", map[string][]byte{
		ExtendedKeyMetadata:  rival,
		ExtendedKeyEntryType: []byte(EntryTypeTable),
		ExtendedKeyDeleting:  []byte(createClaim),
	})
}

func (c *rootRaceClient) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.UpdateEntry(ctx, req, opts...)
	if err == nil && req.Directory == c.dir && req.Entry.Name == c.name {
		c.plant()
	}
	return resp, err
}

// listFailClient fails every listing once a write reaches the record at
// dir/name, so the check that follows the write cannot run.
type listFailClient struct {
	filer_pb.SeaweedFilerClient
	dir     string
	name    string
	failing bool
}

func (c *listFailClient) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest, opts ...grpc.CallOption) (*filer_pb.UpdateEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.UpdateEntry(ctx, req, opts...)
	if err == nil && req.Directory == c.dir && req.Entry.Name == c.name {
		c.failing = true
	}
	return resp, err
}

func (c *listFailClient) ListEntries(ctx context.Context, in *filer_pb.ListEntriesRequest, opts ...grpc.CallOption) (grpc.ServerStreamingClient[filer_pb.ListEntriesResponse], error) {
	if c.failing {
		return nil, errors.New("listing unavailable")
	}
	return c.SeaweedFilerClient.ListEntries(ctx, in, opts...)
}

// Two writers that both read a root free each check it again once their record
// is written, so the one that sees the other backs out instead of both landing.
func TestLocationRaceBacksOut(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	location := renameLocation("ns/shared/metadata/v1.metadata.json")

	t.Run("create", func(t *testing.T) {
		fs, m := startRenameManager(t)
		client := &rootRaceClient{SeaweedFilerClient: fs.Client, f: fs, dir: nsPath, name: "mine", location: location}
		status, resp := runHandler(t, m, client, "CreateTable", &CreateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "mine", Format: FormatIceberg, MetadataLocation: location,
		})
		assert.Equal(t, http.StatusConflict, status, "%+v", resp)
		require.True(t, client.planted)
		if entry := fs.Get(nsPath, "mine"); entry != nil {
			assert.NotContains(t, entry.Extended, ExtendedKeyMetadata)
		}
	})

	t.Run("update", func(t *testing.T) {
		fs, m := startRenameManager(t)
		before := fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata]
		client := &rootRaceClient{SeaweedFilerClient: fs.Client, f: fs, dir: nsPath, name: "t", location: location}
		status, resp := runHandler(t, m, client, "UpdateTable", &UpdateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t", MetadataVersion: 4, MetadataLocation: location,
		})
		// the catalog refuses the move before it writes anything (ErrLocationMove)
		assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
		require.False(t, client.planted)
		assert.Equal(t, string(before), string(fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata]))
		assert.NotContains(t, fs.Get(nsPath, "t").Extended, ExtendedKeyMoving)
	})

	// A rival reading the old root while the move is checked still finds it
	// held, so a move that backs out never hands back a root someone took.
	for _, operation := range []string{"UpdateTable", "UpdateView"} {
		t.Run(operation+" keeps its old root while moving", func(t *testing.T) {
			fs, m := startRenameManager(t)
			oldLocation := renameLocation("ns/old/metadata/v1.metadata.json")
			var update interface{}
			if operation == "UpdateTable" {
				requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", Format: FormatIceberg, MetadataLocation: oldLocation})
				update = &UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", MetadataVersion: 2, MetadataLocation: location}
			} else {
				requireOK(t, m, fs, "CreateView", &CreateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", MetadataLocation: oldLocation})
				update = &UpdateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", MetadataVersion: 2, MetadataLocation: location}
			}
			before := fs.Get(nsPath, "a").Extended[ExtendedKeyMetadata]
			client := &rootRaceClient{SeaweedFilerClient: fs.Client, f: fs, dir: nsPath, name: "a", location: location}
			status, resp := runHandler(t, m, client, operation, update)
			// the catalog refuses the move before it writes anything (ErrLocationMove): the old root stays the record's
			assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
			require.False(t, client.planted)
			assert.ErrorIs(t, checkLocationUnclaimed(context.Background(), fs.Client, renameTestBucket, path.Join(nsPath, "b"), CatalogRecordRoot(renameTestBucket, path.Join(nsPath, "b"), FormatIceberg, oldLocation, "")), ErrLocationInUse)
			assert.Equal(t, string(before), string(fs.Get(nsPath, "a").Extended[ExtendedKeyMetadata]))
			assert.NotContains(t, fs.Get(nsPath, "a").Extended, ExtendedKeyMoving)
		})
	}

	// Another update of the record landing while a move is checked cannot
	// leave the record on the root a racing create took.
	for _, other := range []string{"ns/shared/metadata/v2.metadata.json", "ns/old/metadata/v2.metadata.json"} {
		t.Run("update moving under an update to "+other, func(t *testing.T) {
			fs, m := startRenameManager(t)
			requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", Format: FormatIceberg, MetadataLocation: renameLocation("ns/old/metadata/v1.metadata.json")})
			client := &rootRaceClient{SeaweedFilerClient: fs.Client, f: fs, dir: nsPath, name: "a", location: location}
			client.then = func() {
				runHandler(t, m, fs.Client, "UpdateTable", &UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", MetadataVersion: 3, MetadataLocation: renameLocation(other)})
			}
			status, resp := runHandler(t, m, client, "UpdateTable", &UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a", MetadataVersion: 2, MetadataLocation: location})
			// refused before anything is written (ErrLocationMove)
			assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
			require.False(t, client.planted)
			assert.False(t, RootClaimed(mustRoots(t, fs), path.Join(nsPath, "rival"), path.Join(nsPath, "shared")))
			assert.NotContains(t, fs.Get(nsPath, "a").Extended, ExtendedKeyMoving)
		})
	}

	t.Run("update with a failed check", func(t *testing.T) {
		fs, m := startRenameManager(t)
		before := fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata]
		client := &listFailClient{SeaweedFilerClient: fs.Client, dir: nsPath, name: "t"}
		status, resp := runHandler(t, m, client, "UpdateTable", &UpdateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t", MetadataVersion: 4, MetadataLocation: location,
		})
		// refused before anything is written (ErrLocationMove)
		assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
		require.False(t, client.failing)
		assert.Equal(t, string(before), string(fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata]))
		assert.NotContains(t, fs.Get(nsPath, "t").Extended, ExtendedKeyMoving)
	})

	t.Run("rename", func(t *testing.T) {
		fs, m := startRenameManager(t)
		requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "c", Format: FormatIceberg})
		dropWarehouseLocation(t, fs, nsPath, "c")
		client := &rootRaceClient{SeaweedFilerClient: fs.Client, f: fs, dir: nsPath, name: "dest", location: renameLocation("ns/dest/metadata/v1.metadata.json")}
		status, resp := runHandler(t, m, client, "RenameTable", &RenameTableRequest{
			TableBucketARN: mustBucketARN(t), SourceNamespace: []string{"ns"}, SourceName: "c", DestNamespace: []string{"ns"}, DestName: "dest",
		})
		// c has no stored location: the catalog refuses its rename before anything is written
		assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
		require.False(t, client.planted)
		assert.Contains(t, fs.Get(nsPath, "c").Extended, ExtendedKeyMetadata)
		if entry := fs.Get(nsPath, "dest"); entry != nil {
			assert.NotContains(t, entry.Extended, ExtendedKeyMetadata)
		}
	})
}

// A move reserves its new root on the record, so a second move of the record
// waits for it, and an update that keeps the root clears a reservation a
// crashed move left behind.
func TestMoveReservationLeftBehind(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	bucketARN := mustBucketARN(t)
	entry := fs.Get(nsPath, "t")
	leftover, _ := json.Marshal(tableMetadataInternal{Name: "t", Namespace: "ns", MetadataLocation: renameLocation("ns/elsewhere/metadata/v4.metadata.json")})
	entry.Extended[ExtendedKeyMoving] = leftover
	fs.Put(nsPath, "t", entry.Extended)

	refused := renameLocation("ns/moved/metadata/v1.metadata.json")
	assert.True(t, RootClaimed(mustRoots(t, fs), path.Join(nsPath, "other"), path.Join(nsPath, "elsewhere")))
	status, resp := runHandler(t, m, fs.Client, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t", MetadataVersion: 4, MetadataLocation: refused})
	// the catalog refuses every move (ErrLocationMove)
	assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)

	requireOK(t, m, fs, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t", MetadataVersion: 4, MetadataLocation: renameLocation("ns/t/metadata/v4.metadata.json")})
	assert.NotContains(t, fs.Get(nsPath, "t").Extended, ExtendedKeyMoving)
	assert.False(t, RootClaimed(mustRoots(t, fs), path.Join(nsPath, "other"), path.Join(nsPath, "elsewhere")))

	status, resp = runHandler(t, m, fs.Client, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "t", MetadataVersion: 5, MetadataLocation: refused})
	assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
	assert.NotContains(t, fs.Get(nsPath, "t").Extended, ExtendedKeyMoving)
}

// recordRoot returns the directory the record at dir/name keeps its files under.
func recordRoot(t *testing.T, fs *s3tablestest.MemFiler, dir, name string) string {
	t.Helper()
	entry := fs.Get(dir, name)
	require.NotNil(t, entry)
	var metadata tableMetadataInternal
	require.NoError(t, json.Unmarshal(entry.Extended[ExtendedKeyMetadata], &metadata))
	return metadata.root(renameTestBucket, path.Join(dir, name))
}

// dropWarehouseLocation turns the record at dir/name into one written before
// tables got a directory of their own, which keeps its files under its path.
func dropWarehouseLocation(t *testing.T, fs *s3tablestest.MemFiler, dir, name string) {
	t.Helper()
	entry := fs.Get(dir, name)
	require.NotNil(t, entry)
	var metadata tableMetadataInternal
	require.NoError(t, json.Unmarshal(entry.Extended[ExtendedKeyMetadata], &metadata))
	metadata.WarehouseLocation = ""
	data, err := json.Marshal(&metadata)
	require.NoError(t, err)
	entry.Extended[ExtendedKeyMetadata] = data
}

func mustRoots(t *testing.T, fs *s3tablestest.MemFiler) map[string][]string {
	t.Helper()
	roots, err := CatalogRecordRoots(context.Background(), fs.Client, renameTestBucket)
	require.NoError(t, err)
	return roots
}

// A table that keeps its files elsewhere still owns its catalog entry: a view
// recorded at that entry would take it with the view's files on drop.
func TestLocationRefusesAnotherRecordsEntry(t *testing.T) {
	fs, m := startRenameManager(t)
	bucketARN := mustBucketARN(t)
	requireOK(t, m, fs, "CreateTable", &CreateTableRequest{
		TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "a", Format: FormatIceberg,
		MetadataLocation: renameLocation("ns/storage/metadata/v1.metadata.json"),
	})
	status, resp := runHandler(t, m, fs.Client, "CreateView", &CreateViewRequest{
		TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "v", MetadataLocation: renameLocation("ns/a/metadata/v1.metadata.json"),
	})
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
}

// A record taken away by a rename or a delete while a move holds its
// reservation leaves the old name free: the move can no longer clear the
// reservation once the record is gone.
func TestRecordGoneDropsItsMoveReservation(t *testing.T) {
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	reserve := func(t *testing.T, fs *s3tablestest.MemFiler, name string) {
		t.Helper()
		moving, _ := json.Marshal(tableMetadataInternal{Name: name, Namespace: "ns", Format: FormatIceberg, MetadataLocation: renameLocation("ns/target/metadata/v9.metadata.json")})
		fs.Get(nsPath, name).Extended[ExtendedKeyMoving] = moving
	}
	reuse := func(t *testing.T, m *Manager, fs *s3tablestest.MemFiler, name string) {
		t.Helper()
		assert.NotContains(t, fs.Get(nsPath, name).Extended, ExtendedKeyMoving)
		requireOK(t, m, fs, "CreateTable", &CreateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: name, Format: FormatIceberg,
			MetadataLocation: renameLocation("ns/fresh-" + name + "/metadata/v1.metadata.json"),
		})
	}

	t.Run("rename", func(t *testing.T) {
		fs, m := startRenameManager(t)
		requireOK(t, m, fs, "CreateTable", &CreateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "r", Format: FormatIceberg,
			MetadataLocation: renameLocation("ns/r-files/metadata/v1.metadata.json"),
		})
		reserve(t, fs, "r")
		requireOK(t, m, fs, "RenameTable", &RenameTableRequest{
			TableBucketARN: mustBucketARN(t), SourceNamespace: []string{"ns"}, SourceName: "r", DestNamespace: []string{"ns"}, DestName: "u",
		})
		assert.NotContains(t, fs.Get(nsPath, "u").Extended, ExtendedKeyMoving)
		reuse(t, m, fs, "r")
	})

	t.Run("delete", func(t *testing.T) {
		fs, m := startRenameManager(t)
		requireOK(t, m, fs, "CreateTable", &CreateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "d", Format: FormatIceberg,
			MetadataLocation: renameLocation("ns/d-files/metadata/v1.metadata.json"),
		})
		reserve(t, fs, "d")
		requireOK(t, m, fs, "DeleteTable", &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "d"})
		reuse(t, m, fs, "d")
	})
}

// assignedCtx is the context of a catalog call this process makes: the
// Iceberg REST catalog and the Lance namespace pass the locations they were
// assigned (or, for a register, existing files), which a client's CreateTable
// or CreateView may not (WithCatalogAssignedLocation). Tests that are about
// another rule set up their tables through it.
func assignedCtx() context.Context {
	return WithCatalogAssignedLocation(context.Background())
}

// A client's CreateTable or CreateView names no location: the catalog
// assigns one. Naming one is refused with 400 and nothing is created; only
// this process's own callers, which pass the location they were assigned, may.
func TestAClientCreateNamesNoLocation(t *testing.T) {
	fs, m := startRenameManager(t)
	bucketARN := mustBucketARN(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	client := func(op string, req interface{}) error {
		return m.Execute(context.Background(), NewManagerClient(fs.Client), op, req, nil, "")
	}
	for name, c := range map[string]struct {
		op  string
		req interface{}
	}{
		"iceberg table": {"CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "mine", Format: FormatIceberg,
			MetadataLocation: renameLocation("ns/mine/metadata/v1.metadata.json")}},
		"lance table": {"CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "mine2", Format: FormatLance,
			MetadataLocation: renameLocation("ns/mine2")}},
		"view": {"CreateView", &CreateViewRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "mine3",
			MetadataLocation: renameLocation("ns/mine3/metadata/v1.metadata.json")}},
	} {
		var s3Err *S3TablesError
		if assert.ErrorAs(t, client(c.op, c.req), &s3Err, name) {
			assert.Equal(t, ErrCodeInvalidRequest, s3Err.Type, name)
		}
	}
	for _, name := range []string{"mine", "mine2", "mine3"} {
		assert.Nil(t, fs.Get(nsPath, name), name)
	}
	// positive controls: a client create without a location, and the catalog's own call with one
	require.NoError(t, client("CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "plain", Format: FormatIceberg}))
	require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "mine", Format: FormatIceberg,
		MetadataLocation: renameLocation("ns/mine/metadata/v1.metadata.json")}, nil, ""))
}

// A view created without a location keeps its files in a directory of its own:
// an update stays there, a rename takes it along, and a delete removes it. Its
// name path stays free for a table.
func TestAViewWithoutALocationGetsItsOwnDirectory(t *testing.T) {
	fs, m := startRenameManager(t)
	bucketARN := mustBucketARN(t)
	requireOK(t, m, fs, "CreateView", &CreateViewRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "v"})

	got := &GetViewResponse{}
	require.NoError(t, m.Execute(context.Background(), NewManagerClient(fs.Client), "GetView", getViewRequest(t, "v"), got, ""))
	require.Regexp(t, "^"+renameLocation("ns/v-[0-9a-f-]{36}$"), got.WarehouseLocation)

	update := func(location string) (int, S3TablesError) {
		return runHandler(t, m, fs.Client, "UpdateView", &UpdateViewRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "v",
			MetadataLocation: location + "/metadata/v2.metadata.json"})
	}
	status, resp := update(renameLocation("ns/v"))
	assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
	status, resp = update(got.WarehouseLocation)
	require.Equal(t, http.StatusOK, status, "%+v", resp)

	requireOK(t, m, fs, "RenameView", &RenameTableRequest{TableBucketARN: bucketARN, SourceNamespace: []string{"ns"}, SourceName: "v", DestNamespace: []string{"ns"}, DestName: "w"})
	require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "v", Format: FormatIceberg,
		MetadataLocation: renameLocation("ns/v/metadata/v1.metadata.json")}, nil, ""))

	root := warehouseDir(got.WarehouseLocation)
	fs.Put(path.Dir(root), path.Base(root), nil)
	fs.Put(root, "metadata", nil)
	_, err := fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: root + "/metadata", Entry: &filer_pb.Entry{
		Name: "v2.metadata.json", Attributes: &filer_pb.FuseAttributes{Crtime: time.Now().Unix()}}})
	require.NoError(t, err)
	requireOK(t, m, fs, "DeleteView", &DeleteViewRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "w"})
	assert.Nil(t, fs.Get(path.Dir(root), path.Base(root)), "the directory of the deleted view")
	assert.NotNil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "v"), "the table at the view's first name")
}

// A live Iceberg stage-create holds its location like the record it commits
// to: a create over it is refused, while a create of the stage's name at
// another location, and any create once the stage has expired, goes ahead.
func TestALiveStageHoldsItsLocation(t *testing.T) {
	fs, m := startRenameManager(t)
	bucketARN := mustBucketARN(t)
	stage := func(t *testing.T, table, location string, expiresAt time.Time) {
		t.Helper()
		content, err := json.Marshal(map[string]string{"location": renameLocation(location), "expires_at": expiresAt.UTC().Format(time.RFC3339Nano)})
		require.NoError(t, err)
		stagedDir := path.Join(GetTableBucketPath(renameTestBucket), StagedTablesDirName)
		fs.Put(GetTableBucketPath(renameTestBucket), StagedTablesDirName, nil)
		fs.Put(stagedDir, "ns", nil)
		fs.Put(path.Join(stagedDir, "ns"), table, nil)
		dir := path.Join(stagedDir, "ns", table)
		_, err = fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: dir, Entry: &filer_pb.Entry{Name: table + ".json", Content: content}})
		require.NoError(t, err)
	}
	create := func(name string) (int, S3TablesError) {
		return runHandler(t, m, fs.Client, "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: name, Format: FormatLance})
	}

	stage(t, "staged", "ns/lance1/data", time.Now().Add(time.Hour))
	status, resp := create("lance1")
	assert.Equal(t, http.StatusConflict, status, "%+v", resp)
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "lance1"))

	stage(t, "lance2", "ns/lance2/data", time.Now().Add(time.Hour))
	status, resp = create("lance2")
	assert.Equal(t, http.StatusConflict, status, "a stage of the same name: %+v", resp)
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "lance2"))

	stage(t, "lance4", "ns/lance4-x", time.Now().Add(time.Hour))
	status, resp = create("lance4")
	assert.Equal(t, http.StatusOK, status, "a stage of the same name elsewhere: %+v", resp)

	stage(t, "expired", "ns/lance3/data", time.Now().Add(-time.Hour))
	status, resp = create("lance3")
	assert.Equal(t, http.StatusOK, status, "%+v", resp)
}

// putLiveStage writes a live stage-create marker the way the catalog does,
// under the namespace's key as it is spelled on disk.
func putLiveStage(t *testing.T, fs *s3tablestest.MemFiler, namespaceKey, table, location string) {
	t.Helper()
	content, err := json.Marshal(map[string]string{"location": renameLocation(location), "expires_at": time.Now().Add(time.Hour).UTC().Format(time.RFC3339Nano)})
	require.NoError(t, err)
	stagedDir := path.Join(GetTableBucketPath(renameTestBucket), StagedTablesDirName)
	fs.Put(GetTableBucketPath(renameTestBucket), StagedTablesDirName, nil)
	fs.Put(stagedDir, namespaceKey, nil)
	fs.Put(path.Join(stagedDir, namespaceKey), table, nil)
	_, err = fs.Client.CreateEntry(context.Background(), &filer_pb.CreateEntryRequest{Directory: path.Join(stagedDir, namespaceKey, table), Entry: &filer_pb.Entry{Name: "s.json", Content: content}})
	require.NoError(t, err)
}

// A stage holds the location it was given and nothing at the path of its name:
// when that name is the directory another table keeps its files in, the table
// can still be updated and dropped.
func TestAStageNamedAfterAnotherTablesDirectoryHoldsNothingThere(t *testing.T) {
	fs, m := renamedAcrossNamespaces(t)
	putLiveStage(t, fs, "ns", "t", "ns/t-fresh")
	require.True(t, RootClaimed(mustRoots(t, fs), "", path.Join(GetNamespacePath(renameTestBucket, "ns"), "t-fresh")), "the stage is live")

	require.NoError(t, updateTableAt(context.Background(), t, m, fs, "ns2", renameLocation("ns/t/metadata/v4.metadata.json")))
	requireOK(t, m, fs, "DeleteTable", &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}, Name: "t"})
}

// A stage gives its location up only to the staged commit of the record it was
// made for: not to another name, another namespace, or a plain request.
func TestAStagedCommitTakesOnlyItsOwnStagesLocation(t *testing.T) {
	fs, _ := startRenameManager(t)
	putLiveStage(t, fs, "a%1Fb", "u", "a.b/u-fresh")
	root := GetTablePath(renameTestBucket, "a.b", "u-fresh")
	staged := WithTableStagedAt(context.Background(), time.Now())

	assert.NoError(t, checkLocationUnclaimed(staged, fs.Client, renameTestBucket, GetTablePath(renameTestBucket, "a.b", "u"), root))
	assert.ErrorIs(t, checkLocationUnclaimed(staged, fs.Client, renameTestBucket, GetTablePath(renameTestBucket, "a.b", "v"), root), ErrLocationInUse)
	assert.ErrorIs(t, checkLocationUnclaimed(staged, fs.Client, renameTestBucket, GetTablePath(renameTestBucket, "ns", "u"), root), ErrLocationInUse)
	assert.ErrorIs(t, checkLocationUnclaimed(context.Background(), fs.Client, renameTestBucket, GetTablePath(renameTestBucket, "a.b", "u"), root), ErrLocationInUse)
}

// An update may not move a table's root: its older snapshots keep naming files
// under the root it has, which a move would leave to no record. A table then
// registered over that root would load them, and its drop would purge them.
func TestUpdateCannotMoveATablesRoot(t *testing.T) {
	fs, m := startRenameManager(t)
	bucketARN := mustBucketARN(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "u", Format: FormatIceberg,
		MetadataLocation: renameLocation("ns/udir/metadata/v1.metadata.json")})
	udata := path.Join(GetTablePath(renameTestBucket, "ns", "udir"), "data")
	fs.Put(nsPath, "udir", nil)
	fs.Put(GetTablePath(renameTestBucket, "ns", "udir"), "data", nil)
	fs.PutFile(udata, "snap1.parquet", time.Now())
	before := fs.Get(nsPath, "u").Extended[ExtendedKeyMetadata]

	status, resp := runHandler(t, m, fs.Client, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "u",
		MetadataVersion: 2, MetadataLocation: renameLocation("ns/u2/metadata/v2.metadata.json")})
	assert.Equal(t, http.StatusBadRequest, status, "%+v", resp)
	assert.Equal(t, string(before), string(fs.Get(nsPath, "u").Extended[ExtendedKeyMetadata]))

	// the old root stays u's: an alias over it is refused, and u's files stay
	status, resp = runHandler(t, m, fs.Client, "RegisterTable", &RegisterTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "alias",
		MetadataLocation: renameLocation("ns/udir/metadata/v1.metadata.json")})
	if status == http.StatusOK {
		runHandler(t, m, fs.Client, "DeleteTable", &DeleteTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "alias"})
	}
	assert.Equal(t, http.StatusConflict, status, "an alias over u's root: %+v", resp)
	assert.NotNil(t, fs.Get(udata, "snap1.parquet"), "u's earlier snapshot files")

	// positive control: an update under the root u has works
	requireOK(t, m, fs, "UpdateTable", &UpdateTableRequest{TableBucketARN: bucketARN, Namespace: []string{"ns"}, Name: "u",
		MetadataVersion: 2, MetadataLocation: renameLocation("ns/udir/metadata/v2.metadata.json")})
}

// A namespace called metadata is a namespace like any other.
func TestLocationMoveInANamespaceCalledMetadata(t *testing.T) {
	for _, format := range []string{FormatIceberg, FormatLance} {
		t.Run(format, func(t *testing.T) {
			fs, m := startRenameManager(t)
			requireOK(t, m, fs, "CreateNamespace", &CreateNamespaceRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"metadata"}})
			for _, name := range []string{"orders", "own"} {
				location := renameLocation("metadata/" + name)
				if format == FormatIceberg {
					location += "/metadata/v1.metadata.json"
				}
				requireOK(t, m, fs, "CreateTable", &CreateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"metadata"}, Name: name, Format: format, MetadataLocation: location})
			}
			for _, location := range []string{"metadata/orders/v2.metadata.json", "metadata/orders/data/x", "metadata///"} {
				status, resp := runHandler(t, m, fs.Client, "UpdateTable", &UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"metadata"}, Name: "own", MetadataVersion: 2, MetadataLocation: renameLocation(location)})
				assert.Equal(t, http.StatusBadRequest, status, "%s: %+v", location, resp)
			}
			if format == FormatIceberg {
				requireOK(t, m, fs, "UpdateTable", &UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"metadata"}, Name: "own", MetadataVersion: 2, MetadataLocation: renameLocation("metadata/own/metadata/v2.metadata.json")})
			}
		})
	}
}
