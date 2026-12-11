package chunkstore

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestBlobHTTPAnswerSurvivesLayoutFetch(t *testing.T) {
	for _, row := range []struct {
		status int
		code   string
		exit   int
	}{
		{400, "bad_request", 2}, {401, "not_authorized", 5}, {500, "outcome_unknown", 3}, {503, "outcome_unknown", 3},
	} {
		t.Run(fmt.Sprint(row.status), func(t *testing.T) {
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(row.status) }))
			defer server.Close()
			host := strings.TrimPrefix(server.URL, "http://")
			filer := &fakeFilerGRPC{
				lookupResp: &filerpb.LookupDirectoryEntryResponse{Entry: &filerpb.Entry{Name: "root", Chunks: []*filerpb.FileChunk{{FileId: "7,01abcdef", Size: 1}}}},
				lookupVol:  &filerpb.LookupVolumeResponse{LocationsMap: map[string]*filerpb.Locations{"7": {Locations: []*filerpb.Location{{Url: host}}}}},
			}
			client := startFakeFiler(t, filer)
			catalog, err := NewBCatalog(client, client, "/blocks")
			if err != nil {
				t.Fatal(err)
			}
			store, err := catalog.Store(VolumeRef{Name: "v", ID: layout.VolumeID{1}})
			if err != nil {
				t.Fatal(err)
			}
			_, found, err := store.Fetch(context.Background(), "/blocks/v-01000000/root")
			policy, check := answer.PolicyOf(err, answer.Chunk)
			if err == nil || found || check != nil || policy.Code != row.code || policy.Exit != row.exit {
				t.Fatalf("found=%t err=%v policy=%+v check=%v", found, err, policy, check)
			}
		})
	}
}
