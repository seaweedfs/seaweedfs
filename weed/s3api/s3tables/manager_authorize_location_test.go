package s3tables

import (
	"context"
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
