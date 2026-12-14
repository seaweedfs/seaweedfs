package volume

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type scheduleNowControl struct {
	fakeChunkControl
	queued bool
	calls  int
}

func TestChunkScheduleNowOptInAndProviderForwarding(t *testing.T) {
	p := &scheduleNowProvider{}
	ctl := NewChunkControl(p, &chunkstore.BCatalog{}, chunkstore.VolumeRef{Name: "v1", ID: layout.VolumeID{1}})
	trigger := ctl.(interface{ ScheduleSnapshotNow(string) bool })
	if !trigger.ScheduleSnapshotNow("v1") || trigger.ScheduleSnapshotNow("other") || p.calls != 1 {
		t.Fatal("control did not forward only its own volume to the configured provider")
	}
	s := chunkServer(t, ctl, false)
	if _, err := s.Start("127.0.0.1:0"); err != nil {
		t.Fatal(err)
	}
	defer s.Close(context.Background())
	w := httptest.NewRecorder()
	req := httptest.NewRequest(http.MethodPost, "/chunk/schedule/now", strings.NewReader(`{"volumeID":"v1"}`))
	req.RemoteAddr = "127.0.0.1:1000"
	s.srv.Handler.ServeHTTP(w, req)
	if w.Code != http.StatusNotFound || p.calls != 1 {
		t.Fatalf("disabled endpoint: %d calls=%d", w.Code, p.calls)
	}
}

type scheduleNowProvider struct {
	fakeChunkProvider
	calls int
}

func (p *scheduleNowProvider) ScheduleSnapshotNow(string) bool { p.calls++; return true }

func (c *scheduleNowControl) ScheduleSnapshotNow(string) bool { c.calls++; return c.queued }

func TestChunkScheduleNowRunsOnlyThroughEnabledLocalControl(t *testing.T) {
	c := &scheduleNowControl{queued: true}
	s := chunkServer(t, c, true)
	w := serve(t, s, http.MethodPost, "/chunk/schedule/now", `{"volumeID":"v1"}`, "")
	if w.Code != http.StatusOK || c.calls != 1 {
		t.Fatalf("due-now: status=%d calls=%d body=%s", w.Code, c.calls, w.Body.String())
	}
	for _, tc := range []struct {
		method, body, remote string
		code                 int
	}{
		{http.MethodGet, `{"volumeID":"v1"}`, "", http.StatusMethodNotAllowed},
		{http.MethodPost, `{"volumeID":"other"}`, "", http.StatusNotFound},
		{http.MethodPost, `{"volumeID":"v1"}`, "192.0.2.1:1000", http.StatusForbidden},
	} {
		if got := serve(t, s, tc.method, "/chunk/schedule/now", tc.body, tc.remote); got.Code != tc.code {
			t.Fatalf("refusal status=%d want=%d", got.Code, tc.code)
		}
	}
	if c.calls != 1 {
		t.Fatal("refused transport reached schedule")
	}
	c.queued = false
	if got := serve(t, s, http.MethodPost, "/chunk/schedule/now", `{"volumeID":"v1"}`, ""); got.Code != http.StatusConflict {
		t.Fatalf("disabled schedule status=%d", got.Code)
	}
}
