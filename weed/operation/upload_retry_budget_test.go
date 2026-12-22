package operation

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// overloadedVolume answers the first refusals uploads 503, with Retry-After
// unless it is empty, as a volume server near its memory limit does, then
// stores the rest.
func overloadedVolume(t *testing.T, refusals int32, retryAfter string) (host string, uploads *atomic.Int32) {
	t.Helper()
	uploads = &atomic.Int32{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodDelete { // cleanup of a refused attempt
			w.WriteHeader(http.StatusNotFound)
			return
		}
		if uploads.Add(1) <= refusals {
			if retryAfter != "" {
				w.Header().Set("Retry-After", retryAfter)
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte(`{"error":"memory pressure"}`))
			return
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"name":"test.bin","size":3}`))
	}))
	t.Cleanup(server.Close)
	return strings.TrimPrefix(server.URL, "http://"), uploads
}

// Under a retry budget an upload refused with 503 more often than the old
// attempt count allowed is stored once the volume recovers, each refusal
// getting a fresh assignment.
func TestUploadWithRetryDataWaitsOutOverloadWithinBudget(t *testing.T) {
	oldWait, oldTotal := util.RetryWaitTime, util.RetryTotalTime
	util.RetryWaitTime, util.RetryTotalTime = 20*time.Millisecond, 5*time.Second
	t.Cleanup(func() { util.RetryWaitTime, util.RetryTotalTime = oldWait, oldTotal })

	host, uploads := overloadedVolume(t, 7, "")
	assignments := 0
	fileID, uploadResult, err := newUploader(http.DefaultClient).uploadWithRetryData(func() (string, string, security.EncodedJwt, bool, error) {
		assignments++
		return fmt.Sprintf("%d,0a0b0c0d", assignments), host, "", false, nil
	}, &UploadOption{Filename: "test.bin"}, []byte("abc"))
	if err != nil || uploadResult == nil || uploadResult.Name != "test.bin" {
		t.Fatalf("err %v, result %#v after %d uploads, want the upload stored", err, uploadResult, uploads.Load())
	}
	if fileID != "8,0a0b0c0d" || assignments != 8 || uploads.Load() != 8 {
		t.Fatalf("fid %s after %d assignments and %d uploads, want the 8th", fileID, assignments, uploads.Load())
	}
}

// A refused upload hands the volume server's Retry-After to the retry loop.
func TestUploadRefusalCarriesRetryAfter(t *testing.T) {
	host, _ := overloadedVolume(t, 1, "2")
	_, err := newUploader(http.DefaultClient).UploadData(context.Background(), []byte("abc"), &UploadOption{
		UploadUrl: "http://" + host + "/1,0a0b0c0d",
		Filename:  "test.bin",
	})
	var hinted util.RetryAfterError
	if !IsUploadOverloaded(err) || !errors.As(err, &hinted) || hinted.RetryAfter() != 2*time.Second {
		t.Fatalf("err %v, want a 503 refusal carrying Retry-After 2s", err)
	}
}

// Under a retry budget an upload refusal's Retry-After is the least the
// upload waits, even past -readRetryTime.
func TestUploadWithRetryDataWaitsOutRetryAfter(t *testing.T) {
	oldWait, oldTotal := util.RetryWaitTime, util.RetryTotalTime
	util.RetryWaitTime, util.RetryTotalTime = 20*time.Millisecond, 5*time.Second
	t.Cleanup(func() { util.RetryWaitTime, util.RetryTotalTime = oldWait, oldTotal })

	host, uploads := overloadedVolume(t, 1, "1")
	assignments := 0
	start := time.Now()
	_, uploadResult, err := newUploader(http.DefaultClient).uploadWithRetryData(func() (string, string, security.EncodedJwt, bool, error) {
		assignments++
		return fmt.Sprintf("%d,0a0b0c0d", assignments), host, "", false, nil
	}, &UploadOption{Filename: "test.bin"}, []byte("abc"))
	elapsed := time.Since(start)
	if err != nil || uploadResult == nil || uploads.Load() != 2 {
		t.Fatalf("err %v, result %#v after %d uploads, want the second stored", err, uploadResult, uploads.Load())
	}
	if elapsed < time.Second {
		t.Fatalf("retried after %v, want the 1s Retry-After", elapsed)
	}
}
