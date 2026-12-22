package azuresink

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/Azure/azure-sdk-for-go/sdk/storage/azblob"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/stretchr/testify/require"
)

// The blob holds "AAAAA", uploaded after the source files were last modified,
// as when the backup runs behind or the source preserves modification times.
func TestAzureSinkExistingBlob(t *testing.T) {
	uploadedAt := time.Now().Truncate(time.Second)
	file := func(content string) *filer_pb.Entry {
		return &filer_pb.Entry{
			Name:       "f",
			Content:    []byte(content),
			Attributes: &filer_pb.FuseAttributes{Mtime: uploadedAt.Unix() - 60, FileSize: uint64(len(content))},
		}
	}

	for _, tc := range []struct {
		name  string
		write func(g *AzureSink) error
		want  string
	}{
		{
			name:  "replayed create is kept",
			write: func(g *AzureSink) error { return g.CreateEntry("/f", file("AAAAA"), nil) },
		},
		{
			name: "attribute update is kept",
			write: func(g *AzureSink) error {
				_, err := g.UpdateEntry("/f", file("AAAAA"), "", file("AAAAA"), false, nil)
				return err
			},
		},
		{
			name: "update with new content of the same size",
			write: func(g *AzureSink) error {
				_, err := g.UpdateEntry("/f", file("AAAAA"), "", file("BBBBB"), false, nil)
				return err
			},
			want: "BBBBB",
		},
		{
			name:  "rename onto a file of the same size",
			write: func(g *AzureSink) error { return sink.CreateRenameTarget(g, "/f", "/g", file("BBBBB"), nil) },
			want:  "BBBBB",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			exists, appended := true, ""
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				switch {
				case r.Method == http.MethodHead:
					w.Header().Set("Last-Modified", uploadedAt.UTC().Format(http.TimeFormat))
					w.Header().Set("Content-Length", "5")
					w.Header().Set("ETag", `"v1"`)
				case r.Method == http.MethodDelete:
					exists = false
					w.WriteHeader(http.StatusAccepted)
				case r.URL.Query().Get("comp") == "appendblock":
					body, _ := io.ReadAll(r.Body)
					appended += string(body)
					w.WriteHeader(http.StatusCreated)
				case exists:
					w.Header().Set("x-ms-error-code", "BlobAlreadyExists")
					w.WriteHeader(http.StatusConflict)
				default:
					w.WriteHeader(http.StatusCreated)
				}
			}))
			defer server.Close()
			client, err := azblob.NewClientWithNoCredential(server.URL, nil)
			require.NoError(t, err)

			require.NoError(t, tc.write(&AzureSink{client: client, container: "c"}))
			require.Equal(t, tc.want, appended)
		})
	}
}
