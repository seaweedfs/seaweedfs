package s3tables

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// The update check answers for the table at the location the caller read, which
// a rename leaves where it was.
func TestAuthorizeUpdateTableAtALocation(t *testing.T) {
	fs, m := startRenameManager(t)
	seedRenameTable(t, fs, "ns", "t2")
	authorize := func(name, location string) error {
		return m.AuthorizeUpdateTable(context.Background(), NewManagerClient(fs.Client),
			&UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: name}, location, "")
	}
	rename := func(from, to string) {
		require.NoError(t, runRename(t, m, fs, &RenameTableRequest{TableBucketARN: mustBucketARN(t),
			SourceNamespace: []string{"ns"}, SourceName: from, DestNamespace: []string{"ns"}, DestName: to}))
	}
	ns := "s3://" + renameTestBucket + "/ns"

	rename("t", "reports")
	require.NoError(t, authorize("reports", ns+"/t"))
	require.NoError(t, authorize("reports", ns+"/t/"))
	for _, other := range []string{"", ns, ns + "/t2", ns + "/reports", ns + "/t/data"} {
		require.Contains(t, s3TablesErrorText(authorize("reports", other)), ErrCodeConflict, other)
	}

	rename("reports", "parked")
	rename("t2", "reports")
	require.Contains(t, s3TablesErrorText(authorize("reports", ns+"/t")), ErrCodeConflict)
	require.NoError(t, authorize("reports", ns+"/t2"))
	require.NoError(t, authorize("parked", ns+"/t"))
}

// A table created without a location is updated in the directory it was given.
func TestAuthorizeUpdateTableAtAnAssignedLocation(t *testing.T) {
	ctx := context.Background()
	fs, m := startRenameManager(t)
	client := NewManagerClient(fs.Client)
	// the create also says whether it made the table or found it
	for _, created := range []bool{true, false} {
		var resp CreateTableResponse
		require.NoError(t, m.Execute(ctx, client, "CreateTable", &CreateTableRequest{
			TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "fresh", Format: FormatIceberg}, &resp, ""))
		require.Equal(t, created, resp.Created)
	}
	got, err := runGetTable(t, m, fs, "ns", "fresh")
	require.NoError(t, err)
	location := TableLocation(*got, renameTestBucket, []string{"ns"}, "fresh")
	require.NotEqual(t, "s3://"+renameTestBucket+"/ns/fresh", location)
	require.NoError(t, m.AuthorizeUpdateTable(ctx, client,
		&UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "fresh"}, location, ""))
}

func TestAuthorizeUpdateViewAtALocation(t *testing.T) {
	fs, m := renameViewAcrossNamespaces(t)
	authorize := func(location string) error {
		return m.AuthorizeUpdateView(context.Background(), NewManagerClient(fs.Client),
			&UpdateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns2"}, Name: "v"}, location, "")
	}
	require.NoError(t, authorize("s3://"+renameTestBucket+"/ns/v"))
	require.Contains(t, s3TablesErrorText(authorize("s3://"+renameTestBucket+"/ns/other")), ErrCodeConflict)
}

// A record that did not change passes the check with the location its reader
// derives, however the record was written.
func TestUnchangedRecordPassesTheLocationCheck(t *testing.T) {
	ns := "s3://" + renameTestBucket + "/ns"
	for name, tc := range map[string]struct {
		record   tableMetadataInternal
		location string // for a Lance table, the stored location as it is
		view     bool
	}{
		"iceberg":                         {record: tableMetadataInternal{Format: FormatIceberg, MetadataLocation: ns + "/a/metadata/v1.metadata.json"}},
		"iceberg without a format":        {record: tableMetadataInternal{MetadataLocation: ns + "/a/metadata/v1.metadata.json"}},
		"iceberg below metadata":          {record: tableMetadataInternal{Format: FormatIceberg, MetadataLocation: ns + "/metadata/a/metadata/v1.metadata.json"}},
		"iceberg with a double slash":     {record: tableMetadataInternal{Format: FormatIceberg, MetadataLocation: ns + "/a//metadata/v1.metadata.json"}},
		"iceberg with another scheme":     {record: tableMetadataInternal{Format: FormatIceberg, MetadataLocation: "s3a://" + renameTestBucket + "/ns/a/metadata/v1.metadata.json"}},
		"iceberg with a directory":        {record: tableMetadataInternal{Format: FormatIceberg, MetadataLocation: ns + "/a/"}},
		"iceberg in a warehouse":          {record: tableMetadataInternal{Format: FormatIceberg, WarehouseLocation: ns + "/x-1/"}},
		"iceberg without a location":      {record: tableMetadataInternal{Format: FormatIceberg}},
		"lance":                           {record: tableMetadataInternal{Format: FormatLance, MetadataLocation: ns + "/a"}, location: ns + "/a"},
		"lance with a slash":              {record: tableMetadataInternal{Format: FormatLance, MetadataLocation: ns + "/a/"}, location: ns + "/a/"},
		"lance below metadata":            {record: tableMetadataInternal{Format: FormatLance, MetadataLocation: ns + "/group/metadata/a"}, location: ns + "/group/metadata/a"},
		"lance below metadata, no format": {record: tableMetadataInternal{MetadataLocation: ns + "/group/metadata/a"}, location: ns + "/group/metadata/a"},
		"lance without a location":        {record: tableMetadataInternal{Format: FormatLance}, location: ns + "/a"},
		"view":                            {record: tableMetadataInternal{MetadataLocation: ns + "/x-1/metadata/v1.metadata.json"}, view: true},
		"view without a location":         {record: tableMetadataInternal{}, view: true},
	} {
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			fs, m := startRenameManager(t)
			client := NewManagerClient(fs.Client)
			tc.record.Name, tc.record.Namespace, tc.record.OwnerAccountID = "a", "ns", DefaultAccountID
			data, err := json.Marshal(tc.record)
			require.NoError(t, err)
			extended := map[string][]byte{ExtendedKeyMetadata: data}
			if tc.view {
				extended[ExtendedKeyEntryType] = []byte(EntryTypeView)
			}
			fs.Put(GetNamespacePath(renameTestBucket, "ns"), "a", extended)

			location := tc.location
			if location == "" {
				location = TableLocation(GetTableResponse{MetadataLocation: tc.record.MetadataLocation, WarehouseLocation: tc.record.WarehouseLocation},
					renameTestBucket, []string{"ns"}, "a")
			}
			authorize := func(location string) error {
				if tc.view {
					return m.AuthorizeUpdateView(ctx, client, &UpdateViewRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a"}, location, "")
				}
				return m.AuthorizeUpdateTable(ctx, client, &UpdateTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "a"}, location, "")
			}
			require.NoError(t, authorize(location), location)
			require.Contains(t, s3TablesErrorText(authorize(ns+"/other")), ErrCodeConflict)
		})
	}
}
