//go:build elastic

package command

import (
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestElasticSearchFollowsRenames(t *testing.T) {
	documents := map[string]bool{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		id := path.Base(r.URL.Path)
		switch {
		case r.Method == http.MethodDelete && !documents[id]:
			w.WriteHeader(http.StatusNotFound)
		case r.Method == http.MethodDelete:
			delete(documents, id)
		case r.Method == http.MethodPut || r.Method == http.MethodPost:
			documents[id] = true
		}
		w.Write([]byte("{}"))
	}))
	defer server.Close()

	send, err := sendToElasticSearchFunc(server.URL, "files", func(dir, name string) bool {
		return strings.HasSuffix(name, ".pdf")
	})
	require.NoError(t, err)

	event := func(oldDir, oldName, newDir, newName string) *filer_pb.SubscribeMetadataResponse {
		entry := func(name string) *filer_pb.Entry {
			if name == "" {
				return nil
			}
			return &filer_pb.Entry{Name: name, Attributes: &filer_pb.FuseAttributes{}}
		}
		return &filer_pb.SubscribeMetadataResponse{Directory: oldDir, EventNotification: &filer_pb.EventNotification{
			OldEntry: entry(oldName), NewEntry: entry(newName), NewParentPath: newDir,
		}}
	}
	indexed := func(filePath string) bool { return documents[util.Md5String([]byte(filePath))] }

	require.NoError(t, send(event("/a", "", "/a", "one.pdf")))
	assert.True(t, indexed("/a/one.pdf"))

	require.NoError(t, send(event("/a", "one.pdf", "/b", "two.pdf")))
	assert.False(t, indexed("/a/one.pdf"), "the old path of a renamed file")
	assert.True(t, indexed("/b/two.pdf"), "the new path of a renamed file")

	require.NoError(t, send(event("/b", "two.pdf", "/b", "two.pdf.part")))
	assert.Empty(t, documents, "a file whose new name is not wanted")

	require.NoError(t, send(event("/b", "two.pdf.part", "/b", "two.pdf")), "a file whose old name was not wanted")
	assert.True(t, indexed("/b/two.pdf"))

	require.NoError(t, send(event("/b", "two.pdf", "", "")))
	assert.Empty(t, documents, "a deleted file")
}
