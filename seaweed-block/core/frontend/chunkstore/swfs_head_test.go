package chunkstore

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

func TestSWFSHeadBlobUsesOnlyHEADAndClassifiesAbsence(t *testing.T) {
	for _, tc := range []struct {
		name, length string
		status       int
		missing      bool
		wantError    bool
	}{
		{"exists", "4194304", 200, false, false},
		{"missing", "0", 404, true, true},
		{"unavailable", "0", 503, false, true},
		{"size-unavailable", "", 200, false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			methods := make(chan string, 4)
			vol := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				methods <- r.Method
				if tc.length != "" {
					w.Header().Set("Content-Length", tc.length)
				}
				w.WriteHeader(tc.status)
			}))
			defer vol.Close()
			host := strings.TrimPrefix(vol.URL, "http://")
			f := &fakeFilerGRPC{lookupVol: &filerpb.LookupVolumeResponse{LocationsMap: map[string]*filerpb.Locations{"7": {Locations: []*filerpb.Location{{Url: host}}}}}}
			c := startFakeFiler(t, f)
			size, err := c.HeadBlob(context.Background(), "7,01abcdef")
			if (err != nil) != tc.wantError || errors.Is(err, ErrBlobNotFound) != tc.missing || !tc.wantError && size != 4194304 {
				t.Fatalf("size=%d err=%v", size, err)
			}
			if method := <-methods; method != http.MethodHead {
				t.Fatalf("body request %s", method)
			}
		})
	}
}

func TestSWFSHeadBlobRefreshesCachedMissingLocation(t *testing.T) {
	stale := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer stale.Close()
	live := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodHead {
			t.Errorf("body request %s", r.Method)
		}
		w.Header().Set("Content-Length", "4096")
	}))
	defer live.Close()
	f := &fakeFilerGRPC{lookupVol: &filerpb.LookupVolumeResponse{LocationsMap: map[string]*filerpb.Locations{"7": {Locations: []*filerpb.Location{{Url: strings.TrimPrefix(live.URL, "http://")}}}}}}
	c := startFakeFiler(t, f)
	c.vidCache["7"] = []string{strings.TrimPrefix(stale.URL, "http://")}
	size, err := c.HeadBlob(context.Background(), "7,01abcdef")
	if err != nil || size != 4096 || f.volLookups != 1 {
		t.Fatalf("size=%d err=%v fresh lookups=%d", size, err, f.volLookups)
	}
}

func TestSWFSHeadBlobMixedReplicaFailureDoesNotProveAbsence(t *testing.T) {
	missing := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(404) }))
	defer missing.Close()
	failed := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(503) }))
	defer failed.Close()
	f := &fakeFilerGRPC{lookupVol: &filerpb.LookupVolumeResponse{LocationsMap: map[string]*filerpb.Locations{"7": {Locations: []*filerpb.Location{{Url: strings.TrimPrefix(failed.URL, "http://")}, {Url: strings.TrimPrefix(missing.URL, "http://")}}}}}}
	c := startFakeFiler(t, f)
	_, err := c.HeadBlob(context.Background(), "7,01abcdef")
	if err == nil || errors.Is(err, ErrBlobNotFound) {
		t.Fatalf("mixed operational/404 answer: %v", err)
	}
}
