package weed_server

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// realUploadFiler is a real filer whose chunks go to the stand-in volume
// server of an uploadFiler.
type realUploadFiler struct {
	*FilerServer
	volumes      *uploadFiler
	noEvent      bool   // creates answer without the entry they stored
	beforeCommit func() // another writer, just before a file with content is stored
	beforeUpload func() // just before a chunk is uploaded
}

func (f *realUploadFiler) AssignVolume(ctx context.Context, req *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	if f.beforeUpload != nil {
		f.beforeUpload()
	}
	return f.volumes.AssignVolume(ctx, req)
}

func (f *realUploadFiler) LookupVolume(ctx context.Context, req *filer_pb.LookupVolumeRequest) (*filer_pb.LookupVolumeResponse, error) {
	return f.volumes.LookupVolume(ctx, req)
}

func (f *realUploadFiler) CreateEntry(ctx context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	if f.beforeCommit != nil && len(req.Entry.Chunks) > 0 {
		f.beforeCommit()
	}
	resp, err := f.FilerServer.CreateEntry(ctx, req)
	if f.noEvent && resp != nil {
		resp.MetadataEvent = nil
	}
	return resp, err
}

func (f *realUploadFiler) UpdateEntry(ctx context.Context, req *filer_pb.UpdateEntryRequest) (*filer_pb.UpdateEntryResponse, error) {
	if f.beforeCommit != nil {
		f.beforeCommit()
	}
	return f.FilerServer.UpdateEntry(ctx, req)
}

func retentionTestDir(extended map[string]string) *filer.Entry {
	entry := &filer.Entry{Attr: filer.Attr{Mode: os.ModeDir | 0755}, Extended: map[string][]byte{}}
	for key, value := range extended {
		entry.Extended[key] = []byte(value)
	}
	return entry
}

func newRetentionTestFS(t *testing.T, entries map[string]*filer.Entry) (*WebDavFileSystem, *realUploadFiler, *renameTestStore, *deleteRecordingVolume) {
	t.Helper()
	seed := map[string]*filer.Entry{
		"/": retentionTestDir(nil), "/home": retentionTestDir(nil), "/buckets": retentionTestDir(nil), "/buckets/plain": retentionTestDir(nil),
		"/buckets/days":  retentionTestDir(map[string]string{s3_constants.ExtObjectLockEnabledKey: s3_constants.ObjectLockEnabled, s3_constants.ExtObjectLockDefaultModeKey: s3_constants.RetentionModeGovernance, s3_constants.ExtObjectLockDefaultDaysKey: "2"}),
		"/buckets/years": retentionTestDir(map[string]string{s3_constants.ExtObjectLockEnabledKey: s3_constants.ObjectLockEnabled, s3_constants.ExtObjectLockDefaultModeKey: s3_constants.RetentionModeCompliance, s3_constants.ExtObjectLockDefaultYearsKey: "1"}),
	}
	for p, entry := range entries {
		seed[p] = entry
	}
	server, store := newTxnTestServer(t, seed)
	fake := &realUploadFiler{FilerServer: server, volumes: newUploadFiler(t)}
	volume := startDeleteRecordingVolume(t, fake.volumes)
	fs := newTestDavFS(t, fake)
	fs.option.BucketsPath = "/buckets"
	fs.option.MaxMB = 1
	return fs, fake, store, volume
}

func inlineTestFile(content string) *filer.Entry {
	return &filer.Entry{Attr: filer.Attr{Mode: 0644, FileSize: uint64(len(content))}, Content: []byte(content)}
}

// What a PUT or a COPY stores in a bucket gets the bucket's default retention,
// and is then refused to the next PUT. A file without content gets none.
func TestWebDavStoresWithDefaultRetention(t *testing.T) {
	days, years := time.Now().AddDate(0, 0, 2), time.Now().AddDate(1, 0, 0)
	for _, tc := range []struct {
		name, path, body string
		existing         bool
		copied           bool
		noEvent          bool
		code             int
		mode             string
		until            time.Time
	}{
		{name: "new file", path: "/buckets/days/f", body: "data", code: http.StatusCreated, mode: s3_constants.RetentionModeGovernance, until: days},
		{name: "new file, older filer", path: "/buckets/days/f", body: "data", noEvent: true, code: http.StatusCreated, mode: s3_constants.RetentionModeGovernance, until: days},
		{name: "overwrite", path: "/buckets/years/f", body: "data", existing: true, code: http.StatusNoContent, mode: s3_constants.RetentionModeCompliance, until: years},
		{name: "copy", path: "/buckets/years/f", copied: true, code: http.StatusCreated, mode: s3_constants.RetentionModeCompliance, until: years},
		{name: "copy over a file", path: "/buckets/years/f", copied: true, existing: true, code: http.StatusNoContent, mode: s3_constants.RetentionModeCompliance, until: years},
		{name: "empty file", path: "/buckets/years/f", code: http.StatusCreated},
		{name: "bucket without a default", path: "/buckets/plain/f", body: "data", code: http.StatusCreated},
		{name: "outside the buckets", path: "/home/f", body: "data", code: http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			entries := map[string]*filer.Entry{"/home/source": inlineTestFile("source")}
			if tc.existing {
				entries[tc.path] = inlineTestFile("old")
			}
			fs, fake, store, _ := newRetentionTestFS(t, entries)
			fake.noEvent = tc.noEvent
			h := davHandler(fs)
			put := func(body string) int {
				rec := httptest.NewRecorder()
				h.ServeHTTP(rec, httptest.NewRequest("PUT", tc.path, strings.NewReader(body)))
				return rec.Code
			}
			var code int
			if tc.copied {
				code = serveDav(h, "COPY", "/home/source", map[string]string{"Destination": tc.path}).Code
			} else {
				code = put(tc.body)
			}
			if code != tc.code {
				t.Fatalf("got %d, want %d", code, tc.code)
			}
			stored, err := store.FindEntry(context.Background(), util.FullPath(tc.path))
			if err != nil {
				t.Fatal(err)
			}
			mode, until := string(stored.Extended[s3_constants.ExtObjectLockModeKey]), string(stored.Extended[s3_constants.ExtRetentionUntilDateKey])
			if mode != tc.mode {
				t.Errorf("mode %q, want %q", mode, tc.mode)
			}
			if tc.mode == "" {
				if until != "" {
					t.Errorf("retained until %q, want no retention", until)
				}
				if code := put("next"); code != http.StatusNoContent {
					t.Errorf("the next PUT got %d, want %d", code, http.StatusNoContent)
				}
				return
			}
			if seconds, err := strconv.ParseInt(until, 10, 64); err != nil || seconds < tc.until.Unix() {
				t.Errorf("retained until %q, want %d or later", until, tc.until.Unix())
			}
			if code := put("next"); code == http.StatusCreated || code == http.StatusNoContent {
				t.Errorf("the next PUT got %d, want a refusal", code)
			}
		})
	}
}

// A new upload cut short in a bucket with a default retention leaves nothing:
// the part would be locked against the retry, or not be locked at all.
func TestWebDavCutShortUnderDefaultRetention(t *testing.T) {
	for _, body := range []string{"", "data", strings.Repeat("x", 1<<20+10)} {
		fs, fake, store, volume := newRetentionTestFS(t, nil)
		rec := httptest.NewRecorder()
		davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/buckets/years/f", &cutBody{data: body, err: io.ErrUnexpectedEOF}))
		if rec.Code < 400 {
			t.Errorf("%d bytes: got %d", len(body), rec.Code)
		}
		if _, err := store.FindEntry(context.Background(), "/buckets/years/f"); !errors.Is(err, filer_pb.ErrNotFound) {
			t.Errorf("%d bytes: lookup = %v, want no file", len(body), err)
		}
		if got := len(volume.fileIds()); got != fake.volumes.assigned {
			t.Errorf("%d bytes: %d of %d chunks deleted", len(body), got, fake.volumes.assigned)
		}
	}
}

// The same when the bucket gets its default while the part is being kept.
func TestWebDavCutShortBeforeDefaultRetention(t *testing.T) {
	fs, fake, store, volume := newRetentionTestFS(t, nil)
	fake.beforeUpload = func() {
		bucket := retentionTestDir(map[string]string{s3_constants.ExtObjectLockEnabledKey: s3_constants.ObjectLockEnabled, s3_constants.ExtObjectLockDefaultModeKey: s3_constants.RetentionModeGovernance, s3_constants.ExtObjectLockDefaultDaysKey: "2"})
		bucket.FullPath = "/buckets/plain"
		if err := store.UpdateEntry(context.Background(), bucket); err != nil {
			t.Error(err)
		}
	}
	rec := httptest.NewRecorder()
	davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/buckets/plain/f", &cutBody{data: "data", err: io.ErrUnexpectedEOF}))
	if rec.Code < 400 {
		t.Errorf("got %d", rec.Code)
	}
	if _, err := store.FindEntry(context.Background(), "/buckets/plain/f"); !errors.Is(err, filer_pb.ErrNotFound) {
		t.Errorf("lookup = %v, want no file", err)
	}
	if got := len(volume.fileIds()); got != 1 || fake.volumes.assigned != 1 {
		t.Errorf("%d of %d chunks deleted, want 1 of 1", got, fake.volumes.assigned)
	}
}

// A file that comes under Object Lock after Close has looked at it is not
// replaced, and the chunks of the upload go.
func TestWebDavPutKeepsFileLockedAtCommit(t *testing.T) {
	for _, noEvent := range []bool{false, true} {
		fs, fake, store, volume := newRetentionTestFS(t, nil)
		fake.noEvent = noEvent
		fake.beforeCommit = func() {
			locked := inlineTestFile("locked")
			locked.Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
			locked.FullPath = "/buckets/plain/f"
			if err := store.UpdateEntry(context.Background(), locked); err != nil {
				t.Error(err)
			}
		}
		rec := httptest.NewRecorder()
		davHandler(fs).ServeHTTP(rec, httptest.NewRequest("PUT", "/buckets/plain/f", strings.NewReader("data")))
		if rec.Code < 400 {
			t.Errorf("no event %v: got %d", noEvent, rec.Code)
		}
		if stored, err := store.FindEntry(context.Background(), "/buckets/plain/f"); err != nil || string(stored.Content) != "locked" {
			t.Errorf("no event %v: stored %v, %v", noEvent, stored, err)
		}
		if got := len(volume.fileIds()); got != 1 {
			t.Errorf("no event %v: %d chunks deleted, want 1", noEvent, got)
		}
	}
}
