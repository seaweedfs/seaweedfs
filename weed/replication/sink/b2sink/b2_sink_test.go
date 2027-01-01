package B2Sink

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"path"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/kurin/blazer/b2"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

func TestCreateEntryFinalization(t *testing.T) {
	var uploads atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch path.Base(r.URL.Path) {
		case "b2_authorize_account":
			fmt.Fprintf(w, `{"accountId":"id","authorizationToken":"token","apiUrl":"http://%s"}`, r.Host)
		case "b2_list_buckets":
			io.WriteString(w, `{"buckets":[{"bucketId":"id","bucketName":"backup"}]}`)
		case "b2_get_upload_url":
			fmt.Fprintf(w, `{"uploadUrl":"http://%s/upload","authorizationToken":"token"}`, r.Host)
		case "upload":
			uploads.Add(1)
			w.WriteHeader(http.StatusForbidden)
			io.WriteString(w, `{"status":403,"code":"cap_exceeded","message":"upload denied"}`)
		default:
			t.Errorf("unexpected B2 request %s", r.URL.Path)
			w.WriteHeader(http.StatusBadRequest)
		}
	}))
	defer srv.Close()
	client, err := b2.NewClient(context.Background(), "id", "key", b2.APIBase(srv.URL))
	if err != nil {
		t.Fatal(err)
	}
	sink := &B2Sink{client: client, bucket: "backup"}
	for _, content := range []string{"inline", ""} {
		entry := &filer_pb.Entry{Content: []byte(content)}
		err := sink.CreateEntry("file", entry, nil)
		if err == nil || !strings.Contains(err.Error(), "upload denied") {
			t.Fatalf("content %q: got %v, want the upload error from Close", content, err)
		}
	}
	if got := uploads.Load(); got != 2 {
		t.Fatalf("got %d uploads, want 2", got)
	}

	// A decryption error occurs before any bytes reach the writer.
	entry := &filer_pb.Entry{Content: []byte("inline"), Extended: map[string][]byte{s3_constants.SeaweedFSSSEIV: []byte("iv")}}
	err = sink.CreateEntry("file", entry, nil)
	if err == nil || !strings.Contains(err.Error(), "SSE-C") || uploads.Load() != 2 {
		t.Fatalf("source error: got %v, upload attempts %d", err, uploads.Load())
	}

	entry = &filer_pb.Entry{RemoteEntry: &filer_pb.RemoteEntry{RemoteSize: 4}}
	if err := sink.CreateEntry("file", entry, nil); err != nil || uploads.Load() != 2 {
		t.Fatalf("uncached remote-only file: got %v, upload attempts %d", err, uploads.Load())
	}
}

// The store is not asked for a key that it cannot hold.
func TestB2SinkRefusesTooLongKeys(t *testing.T) {
	key := strings.Repeat("\u00e9", sink.MaxObjectKeyLength/2) + "k"
	s := new(B2Sink)
	if err := s.CreateEntry(key, &filer_pb.Entry{Content: []byte("data"), Attributes: &filer_pb.FuseAttributes{FileSize: 4}}, nil); !errors.Is(err, filer_pb.ErrEntryNameTooLong) {
		t.Errorf("CreateEntry = %v, want %v", err, filer_pb.ErrEntryNameTooLong)
	}
	if err := s.DeleteEntry(key, false, true, nil); err != nil {
		t.Errorf("DeleteEntry = %v", err)
	}
}
