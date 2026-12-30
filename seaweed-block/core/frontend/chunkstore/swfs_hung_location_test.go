package chunkstore

import (
	"context"
	"errors"
	"net"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/test/bufconn"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
)

// volumeLookup answers every volume lookup with the same locations.
type volumeLookup struct {
	filerpb.SeaweedFilerClient
	urls []string
}

func (l volumeLookup) LookupVolume(_ context.Context, r *filerpb.LookupVolumeRequest, _ ...grpc.CallOption) (*filerpb.LookupVolumeResponse, error) {
	locations := &filerpb.Locations{}
	for _, u := range l.urls {
		locations.Locations = append(locations.Locations, &filerpb.Location{Url: u})
	}
	return &filerpb.LookupVolumeResponse{LocationsMap: map[string]*filerpb.Locations{r.VolumeIds[0]: locations}}, nil
}

// A needle has several copies: a location that hangs must not use up the
// time in which another one answers. One that is only slow keeps its chance:
// it stays asked while the next one is, and a started answer is waited for.
// Runs the HTTP client on in-memory connections and a fake clock.
func TestSWFS_GetPastALocationThatHangs(t *testing.T) {
	const wait, timeout = blobAnswerWait, 4 * blobAnswerWait
	needle := strings.Repeat("0123456789abcdef", 1024)
	after := func(d time.Duration, r *http.Request, f func()) {
		select {
		case <-time.After(d):
			f()
		case <-r.Context().Done():
		}
	}
	answers := func(w http.ResponseWriter, r *http.Request) { _, _ = w.Write([]byte(needle)) }
	hangs := func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }
	lost := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusNotFound) }
	lostLate := func(w http.ResponseWriter, r *http.Request) { after(3*wait+1, r, func() { lost(w, r) }) }
	fails := func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }
	startsLate := func(w http.ResponseWriter, r *http.Request) {
		after(wait+wait/2, r, func() { answers(w, r) })
	}
	endsLate := func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(needle[:100]))
		w.(http.Flusher).Flush()
		after(3*wait, r, func() { _, _ = w.Write([]byte(needle[100:])) })
	}
	redirects := func(w http.ResponseWriter, r *http.Request) { // to the third location
		http.Redirect(w, r, "http://c:80"+r.URL.Path, http.StatusMovedPermanently)
	}
	absent := func(err error) bool { return errors.Is(err, ErrBlobNotFound) }
	notAbsent := func(err error) bool { return err != nil && !absent(err) }
	tooLate := func(err error) bool { return errors.Is(err, context.DeadlineExceeded) }
	type read struct {
		fid       string
		budget    time.Duration
		locations []http.HandlerFunc // what each location does during this read
		asked     []int64            // how often each is asked
		took      time.Duration
		failed    func(error) bool // nil: the needle arrives
	}
	const fid, other = "7,01abcdef", "8,02abcdef"
	for _, tc := range []struct {
		name  string
		reads []read
	}{
		{"the first hangs", []read{
			{fid, time.Minute, []http.HandlerFunc{hangs, answers}, []int64{1, 1}, wait, nil},
			{fid, time.Minute, []http.HandlerFunc{hangs, answers}, []int64{0, 1}, 0, nil},
			{other, time.Minute, []http.HandlerFunc{hangs, answers}, []int64{0, 1}, 0, nil},
			{fid, time.Minute, []http.HandlerFunc{answers, hangs}, []int64{1, 1}, wait, nil},
			{fid, time.Minute, []http.HandlerFunc{answers, hangs}, []int64{1, 0}, 0, nil},
		}},
		{"two of three hang and the caller cannot wait for both", []read{
			{fid, 2*wait - 1, []http.HandlerFunc{hangs, hangs, answers}, []int64{1, 1, 0}, 2*wait - 1, tooLate},
			{fid, 2*wait - 1, []http.HandlerFunc{hangs, hangs, answers}, []int64{0, 1, 1}, wait, nil},
			{fid, 2*wait - 1, []http.HandlerFunc{hangs, hangs, answers}, []int64{0, 0, 1}, 0, nil},
		}},
		{"the first fails and the second hangs", []read{
			{fid, time.Minute, []http.HandlerFunc{fails, hangs, answers}, []int64{1, 1, 1}, wait, nil},
			{fid, time.Minute, []http.HandlerFunc{fails, hangs, answers}, []int64{1, 0, 1}, 0, nil},
		}},
		{"the first starts late and the other lost the needle", []read{
			{fid, time.Minute, []http.HandlerFunc{startsLate, lost}, []int64{1, 1}, wait + wait/2, nil},
		}},
		{"the first starts late and the other hangs", []read{
			{fid, time.Minute, []http.HandlerFunc{startsLate, hangs}, []int64{1, 1}, wait + wait/2, nil},
		}},
		{"the first ends late", []read{
			{fid, time.Minute, []http.HandlerFunc{endsLate, answers}, []int64{1, 0}, 3 * wait, nil},
		}},
		{"one times out and the other lost the needle", []read{
			{fid, time.Minute, []http.HandlerFunc{hangs, lostLate}, []int64{1, 1}, timeout + 1, tooLate},
			{fid, time.Minute, []http.HandlerFunc{lost, hangs}, []int64{1, 1}, timeout, tooLate},
		}},
		{"the first redirects to one that hangs", []read{
			{fid, time.Minute, []http.HandlerFunc{redirects, answers, hangs}, []int64{1, 1, 1}, wait, nil},
			{fid, time.Minute, []http.HandlerFunc{redirects, answers, hangs}, []int64{0, 1, 0}, 0, nil},
		}},
		{"the first redirects to one that ends late", []read{
			{fid, time.Minute, []http.HandlerFunc{redirects, answers, endsLate}, []int64{1, 0, 1}, 3 * wait, nil},
		}},
		{"the only one starts late", []read{
			{fid, time.Minute, []http.HandlerFunc{startsLate}, []int64{1}, wait + wait/2, nil},
		}},
		{"every one lost the needle", []read{
			{fid, time.Minute, []http.HandlerFunc{lost, lost}, []int64{1, 1}, 0, absent},
		}},
		{"one lost the needle and the other fails", []read{
			{fid, time.Minute, []http.HandlerFunc{lost, fails}, []int64{1, 1}, 0, notAbsent},
			{fid, time.Minute, []http.HandlerFunc{fails, lost}, []int64{1, 1}, 0, notAbsent},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var now *read
				var running atomic.Int64
				asked := make([]atomic.Int64, len(tc.reads[0].locations))
				dial := map[string]func(context.Context) (net.Conn, error){}
				var urls []string
				for i := range asked {
					host := string(rune('a'+i)) + ":80"
					l := bufconn.Listen(64 << 10)
					srv := &http.Server{Handler: http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						asked[i].Add(1)
						running.Add(1)
						defer running.Add(-1)
						now.locations[i](w, r)
					})}
					go func() { _ = srv.Serve(l) }()
					t.Cleanup(func() { _ = srv.Close() })
					urls, dial[host] = append(urls, host), l.DialContext
				}
				tr := &http.Transport{DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) { return dial[addr](ctx) }}
				t.Cleanup(tr.CloseIdleConnections)
				c := &SWFS{fc: volumeLookup{urls: urls}, http: &http.Client{Transport: tr, Timeout: timeout}, vidCache: map[string][]string{}, late: map[string]time.Time{}}
				for n := range tc.reads {
					now = &tc.reads[n]
					ctx, cancel := context.WithTimeout(t.Context(), now.budget)
					defer cancel()
					start := time.Now()
					b, err := c.Get(ctx, now.fid)
					if now.failed == nil && (err != nil || string(b) != needle) || now.failed != nil && !now.failed(err) {
						t.Fatalf("read %d: %d bytes, %v", n+1, len(b), err)
					}
					if took := time.Since(start); took != now.took {
						t.Errorf("read %d took %v, want %v", n+1, took, now.took)
					}
					synctest.Wait()
					if left := running.Load(); left != 0 {
						t.Errorf("read %d left %d requests behind", n+1, left)
					}
					var got []int64
					for i := range asked {
						got = append(got, asked[i].Swap(0))
					}
					if !slices.Equal(got, now.asked) {
						t.Errorf("read %d asked the locations %v times, want %v", n+1, got, now.asked)
					}
				}
			})
		})
	}
}
