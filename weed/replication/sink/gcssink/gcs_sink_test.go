package gcssink

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"cloud.google.com/go/storage"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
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

// The store is not asked for a key that it cannot hold.
func TestGcsSinkRefusesTooLongKeys(t *testing.T) {
	key := strings.Repeat("\u00e9", sink.MaxObjectKeyLength/2) + "k"
	s := new(GcsSink)
	if err := s.CreateEntry(key, &filer_pb.Entry{Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, nil); !errors.Is(err, filer_pb.ErrEntryNameTooLong) {
		t.Errorf("CreateEntry = %v, want %v", err, filer_pb.ErrEntryNameTooLong)
	}
	if err := s.DeleteEntry(key, false, true, nil); err != nil {
		t.Errorf("DeleteEntry = %v", err)
	}
}
