package gcssink

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/stretchr/testify/require"
	"google.golang.org/api/option"
)

func TestDeleteEntry(t *testing.T) {
	for _, tc := range []struct {
		name        string
		isDirectory bool
		status      int
		wantErr     bool
	}{
		{name: "existing file", status: http.StatusNoContent},
		{name: "file already gone", status: http.StatusNotFound},
		{name: "directory has no object", isDirectory: true, status: http.StatusNotFound},
		{name: "refused", status: http.StatusForbidden, wantErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var requests []string
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				requests = append(requests, r.Method+" "+r.URL.EscapedPath())
				w.WriteHeader(tc.status)
			}))
			defer server.Close()
			client, err := storage.NewClient(context.Background(), option.WithEndpoint(server.URL+"/storage/v1/"), option.WithoutAuthentication())
			require.NoError(t, err)
			defer client.Close()

			g := &GcsSink{client: client, bucket: "bucket"}
			err = g.DeleteEntry("backup/entry", tc.isDirectory, false, nil)
			if tc.wantErr {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			object := "backup%2Fentry"
			if tc.isDirectory {
				object += "%2F"
			}
			require.Equal(t, []string{"DELETE /storage/v1/b/bucket/o/" + object}, requests)
		})
	}
}
