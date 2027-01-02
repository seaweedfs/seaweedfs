package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

// TestFilerServer_completeTusUpload_OverlappingRecords verifies a session whose
// chunk records overlap - a PATCH retried while its predecessor was still
// storing a sub-chunk - still completes: coverage is validated the way HEAD
// computes the offset, and only records extending coverage join the entry.
func TestFilerServer_completeTusUpload_OverlappingRecords(t *testing.T) {
	fidA, fidB, fidDup := "3,01637037d6", "4,02637037d6", "5,03637037d6"

	tests := []struct {
		name       string
		chunks     [][3]int64 // offset, size, fid index into fids
		wantChunks [][2]int64 // offset, size expected on the entry
	}{
		{
			name:       "exact duplicate dropped",
			chunks:     [][3]int64{{0, 8, 0}, {0, 8, 2}, {8, 4, 1}},
			wantChunks: [][2]int64{{0, 8}, {8, 4}},
		},
		{
			name:       "partial overlap kept",
			chunks:     [][3]int64{{0, 8, 0}, {6, 6, 2}},
			wantChunks: [][2]int64{{0, 8}, {6, 6}},
		},
		{
			// a covered record naming a file id the entry keeps must not free it
			name:       "duplicate sharing a kept file id",
			chunks:     [][3]int64{{0, 8, 0}, {0, 4, 0}, {8, 4, 1}},
			wantChunks: [][2]int64{{0, 8}, {8, 4}},
		},
	}

	fids := []string{fidA, fidB, fidDup}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			fs, store := newTusTestServer(t, nil)
			targetPath := "/buckets/data/raced.bin"
			size := int64(12)
			seedTusSession(t, fs, store, TusSession{ID: tusTestUploadID, TargetPath: targetPath, Size: size})
			for _, c := range tt.chunks {
				seedTusChunk(t, fs, store, tusTestUploadID, c[0], c[1], fids[c[2]])
			}

			// a zero-length PATCH at the reported offset triggers completion
			req := tusRequest(http.MethodPatch, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
				"Authorization": "Bearer " + signFilerToken(t, tusTestWriteKey, nil, nil),
				"Content-Type":  "application/offset+octet-stream",
				"Upload-Offset": "12",
			}, "")
			rec := httptest.NewRecorder()
			fs.tusHandler(rec, req)

			if rec.Code != http.StatusNoContent {
				t.Fatalf("PATCH = %d, want %d; body=%q", rec.Code, http.StatusNoContent, rec.Body.String())
			}
			entry, err := store.FindEntry(context.Background(), util.FullPath(targetPath))
			if err != nil {
				t.Fatalf("final entry not created: %v", err)
			}
			chunks := entry.GetChunks()
			if len(chunks) != len(tt.wantChunks) {
				t.Fatalf("entry chunks = %d, want %d", len(chunks), len(tt.wantChunks))
			}
			for i, want := range tt.wantChunks {
				if chunks[i].Offset != want[0] || int64(chunks[i].Size) != want[1] {
					t.Errorf("chunk[%d] = @%d+%d, want @%d+%d", i, chunks[i].Offset, chunks[i].Size, want[0], want[1])
				}
			}

			var freed []string
			fs.filer.FileIdDeletionQueue.Consume(func(fileIds []string) {
				freed = append(freed, fileIds...)
			})
			for _, chunk := range chunks {
				for _, fileId := range freed {
					if fileId == chunk.FileId {
						t.Errorf("file id %s is referenced by the entry but was freed", fileId)
					}
				}
			}
			if _, err := store.FindEntry(context.Background(), util.FullPath(fs.tusSessionInfoPath(tusTestUploadID))); err == nil {
				t.Errorf("session still present after completion")
			}
		})
	}
}

// A filer that failed, or was stopped, after it had stored the last of the data
// has not made the file. HEAD must not report such an upload as finished.
func TestFilerServer_tusHeadHandler_FinishesUpload(t *testing.T) {
	for _, readOnly := range []bool{false, true} {
		t.Run(fmt.Sprintf("readOnly=%t", readOnly), func(t *testing.T) {
			fs, store := newTusTestServer(t, nil)
			targetPath := "/buckets/data/cut.bin"
			if err := fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/data/", ReadOnly: readOnly}); err != nil {
				t.Fatal(err)
			}
			seedTusSession(t, fs, store, TusSession{ID: tusTestUploadID, TargetPath: targetPath, Size: 12})
			seedTusChunk(t, fs, store, tusTestUploadID, 0, 12, "3,01637037d6")

			rec := httptest.NewRecorder()
			fs.tusHandler(rec, tusRequest(http.MethodHead, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
				"Authorization": "Bearer " + signFilerToken(t, tusTestReadKey, nil, nil),
			}, ""))

			_, err := store.FindEntry(context.Background(), util.FullPath(targetPath))
			if readOnly {
				if rec.Code != http.StatusInsufficientStorage || rec.Header().Get("Upload-Offset") != "" {
					t.Errorf("HEAD = %d, Upload-Offset %q, want %d and no offset", rec.Code, rec.Header().Get("Upload-Offset"), http.StatusInsufficientStorage)
				}
			} else if rec.Code != http.StatusOK || rec.Header().Get("Upload-Offset") != "12" || err != nil {
				t.Errorf("HEAD = %d, Upload-Offset %q, file: %v, want the full offset and the file", rec.Code, rec.Header().Get("Upload-Offset"), err)
			}
		})
	}
}

// The session of a finished upload stays if it could not be removed. HEAD must
// not put the file of the upload in place of a later one.
func TestFilerServer_tusHeadHandler_KeepsLaterFile(t *testing.T) {
	uploadedAt := time.Unix(1700000000, 0) // of seedTusChunk
	for name, tc := range map[string]struct {
		fileId   string
		mtime    time.Time
		consumed bool
		replaced bool
	}{
		"the file of the upload":                   {fileId: "3,01637037d6", mtime: uploadedAt, consumed: true},
		"a later file":                             {fileId: "4,02637037d6", mtime: uploadedAt.Add(time.Hour), consumed: true},
		"an earlier file":                          {fileId: "4,02637037d6", mtime: uploadedAt.Add(-time.Hour), consumed: true, replaced: true},
		"a later file, the upload was not claimed": {fileId: "4,02637037d6", mtime: uploadedAt.Add(time.Hour), replaced: true},
	} {
		t.Run(name, func(t *testing.T) {
			fs, store := newTusTestServer(t, nil)
			targetPath := util.FullPath("/docs/later.bin")
			seedTusSession(t, fs, store, TusSession{ID: tusTestUploadID, TargetPath: string(targetPath), Size: 12, CreatedAt: uploadedAt.Add(-time.Minute)})
			seedTusChunk(t, fs, store, tusTestUploadID, 0, 12, "3,01637037d6")
			if tc.consumed {
				if err := fs.markTusSessionConsumed(context.Background(), tusTestUploadID, "", false); err != nil {
					t.Fatal(err)
				}
			}
			if err := store.InsertEntry(context.Background(), &filer.Entry{
				FullPath: targetPath,
				Attr:     filer.Attr{Mode: 0600, Mtime: tc.mtime},
				Chunks:   []*filer_pb.FileChunk{{FileId: tc.fileId, Size: 12}},
			}); err != nil {
				t.Fatal(err)
			}

			rec := httptest.NewRecorder()
			fs.tusHandler(rec, tusRequest(http.MethodHead, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
				"Authorization": "Bearer " + signFilerToken(t, tusTestReadKey, nil, nil),
			}, ""))
			if rec.Code != http.StatusOK || rec.Header().Get("Upload-Offset") != "12" {
				t.Errorf("HEAD = %d, Upload-Offset %q, want 200 and 12", rec.Code, rec.Header().Get("Upload-Offset"))
			}
			entry, err := store.FindEntry(context.Background(), targetPath)
			if err != nil {
				t.Fatal(err)
			}
			if replaced := entry.Mode != 0600; replaced != tc.replaced {
				t.Errorf("file replaced = %t, want %t", replaced, tc.replaced)
			}
		})
	}
}

// The session of a finished upload stays if it could not be removed. Its file is
// not made again after it was deleted, or replaced by one with an older mtime.
func TestFilerServer_tusUpload_FinishedSessionStays(t *testing.T) {
	const targetPath = util.FullPath("/docs/finished.bin")
	for _, method := range []string{http.MethodHead, http.MethodPatch} {
		for _, replaced := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s replaced=%t", method, replaced), func(t *testing.T) {
				fs, store := newTusTestServer(t, nil)
				seedTusSession(t, fs, store, TusSession{ID: tusTestUploadID, TargetPath: string(targetPath), Size: 12})
				seedTusChunk(t, fs, store, tusTestUploadID, 0, 12, "3,01637037d6")
				send := func(method string) {
					t.Helper()
					key, want := tusTestWriteKey, http.StatusNoContent
					if method == http.MethodHead {
						key, want = tusTestReadKey, http.StatusOK
					}
					rec := httptest.NewRecorder()
					fs.tusHandler(rec, tusRequest(method, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
						"Authorization": "Bearer " + signFilerToken(t, key, nil, nil),
						"Content-Type":  "application/offset+octet-stream",
						"Upload-Offset": "12",
					}, ""))
					if rec.Code != want || rec.Header().Get("Upload-Offset") != "12" {
						t.Fatalf("%s = %d, Upload-Offset %q, want %d and 12", method, rec.Code, rec.Header().Get("Upload-Offset"), want)
					}
				}

				store.afterOp = func(op string, p util.FullPath) {
					if p == targetPath {
						store.listErr = errors.New("list failed")
					}
				}
				send(http.MethodPatch)
				store.afterOp, store.listErr = nil, nil
				if !raceTestHas(store, string(targetPath)) || !raceTestHas(store, fs.tusSessionInfoPath(tusTestUploadID)) {
					t.Fatal("want the file made and its session still there")
				}

				if err := store.DeleteEntry(context.Background(), targetPath); err != nil {
					t.Fatal(err)
				}
				if replaced {
					if err := store.InsertEntry(context.Background(), &filer.Entry{
						FullPath: targetPath,
						Attr:     filer.Attr{Mode: 0600, Mtime: time.Unix(1, 0)},
					}); err != nil {
						t.Fatal(err)
					}
				}
				send(method)
				entry, err := store.FindEntry(context.Background(), targetPath)
				if replaced && (err != nil || entry.Mode != 0600) {
					t.Errorf("the later file was replaced: %v, %v", entry, err)
				}
				if !replaced && !errors.Is(err, filer_pb.ErrNotFound) {
					t.Errorf("the deleted file is back: %v, %v", entry, err)
				}
			})
		}
	}
}

// A HEAD sent while the last PATCH makes the file waits for it. The session is
// gone then, and 404 would make the client upload everything again.
func TestFilerServer_tusHeadHandler_WaitsForCompletion(t *testing.T) {
	fs, store := newTusTestServer(t, nil)
	targetPath := "/docs/slow.bin"
	seedTusSession(t, fs, store, TusSession{ID: tusTestUploadID, TargetPath: targetPath, Size: 12})
	seedTusChunk(t, fs, store, tusTestUploadID, 0, 12, "3,01637037d6")
	session, err := fs.getTusSession(context.Background(), tusTestUploadID)
	if err != nil {
		t.Fatal(err)
	}

	fs.lockTusUpload(tusTestUploadID)
	completed := make(chan error, 1)
	time.AfterFunc(200*time.Millisecond, func() {
		defer fs.unlockTusUpload(tusTestUploadID)
		completed <- fs.completeTusUpload(context.Background(), session)
	})
	rec := httptest.NewRecorder()
	fs.tusHandler(rec, tusRequest(http.MethodHead, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
		"Authorization": "Bearer " + signFilerToken(t, tusTestReadKey, nil, nil),
	}, ""))
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
	if rec.Code != http.StatusOK || rec.Header().Get("Upload-Offset") != "12" {
		t.Errorf("HEAD = %d, Upload-Offset %q, want 200 and 12", rec.Code, rec.Header().Get("Upload-Offset"))
	}
}

// TestFilerServer_completeTusUpload_GapRejected verifies records that do not
// cover the full size still fail completion.
func TestFilerServer_completeTusUpload_GapRejected(t *testing.T) {
	fs, store := newTusTestServer(t, nil)
	targetPath := "/buckets/data/gap.bin"
	seedTusSession(t, fs, store, TusSession{ID: tusTestUploadID, TargetPath: targetPath, Size: 12})

	session := &TusSession{
		ID:         tusTestUploadID,
		TargetPath: targetPath,
		Size:       12,
		Offset:     12,
		Chunks: []*TusChunkInfo{
			{Offset: 0, Size: 8, FileId: "3,01637037d6"},
			{Offset: 9, Size: 3, FileId: "4,02637037d6"},
		},
	}
	err := fs.completeTusUpload(context.Background(), session)
	if err == nil || !strings.Contains(err.Error(), "chunk gap") {
		t.Fatalf("completeTusUpload err = %v, want a chunk gap error", err)
	}
	if _, findErr := store.FindEntry(context.Background(), util.FullPath(targetPath)); findErr == nil {
		t.Fatalf("entry created despite gap")
	}
}

// TestFilerServer_completeTusUpload_ReadOnlyTarget verifies a read-only prefix
// still refuses the completing upload, before the session's chunks are claimed.
func TestFilerServer_completeTusUpload_ReadOnlyTarget(t *testing.T) {
	fs, store := newTusTestServer(t, nil)
	if err := fs.filer.FilerConf.AddLocationConf(&filer_pb.FilerConf_PathConf{
		LocationPrefix: "/buckets/frozen/",
		ReadOnly:       true,
	}); err != nil {
		t.Fatalf("AddLocationConf: %v", err)
	}

	targetPath := "/buckets/frozen/upload.bin"
	session := &TusSession{
		ID:         tusTestUploadID,
		TargetPath: targetPath,
		Size:       8,
		Offset:     8,
		Chunks:     []*TusChunkInfo{{Offset: 0, Size: 8, FileId: "3,01637037d6"}},
	}
	seedTusSession(t, fs, store, *session)

	err := fs.completeTusUpload(context.Background(), session)
	if !errors.Is(err, ErrReadOnly) {
		t.Fatalf("completeTusUpload err = %v, want %v", err, ErrReadOnly)
	}
	if _, findErr := store.FindEntry(context.Background(), util.FullPath(targetPath)); findErr == nil {
		t.Fatalf("entry created under a read-only prefix")
	}
	if consumed, checkErr := fs.isTusSessionConsumed(context.Background(), tusTestUploadID); checkErr != nil || consumed {
		t.Fatalf("session consumed = %v (err %v), want false", consumed, checkErr)
	}
}

// An upload whose bucket is deleted while its completion waits is over: the
// same request sent again is refused, and does not make the bucket again. The
// session of a PATCH is gone, the partials of a concatenation stay claimed until
// they expire. No chunk is freed: another filer may have stored the file.
func TestFilerServer_tusCompletion_BucketDeleted(t *testing.T) {
	const bucket, targetPath = "/test-buckets/b", "/test-buckets/b/f"
	authorization := "Bearer " + signFilerToken(t, tusTestWriteKey, nil, nil)
	for _, tt := range []struct {
		name     string
		sessions []TusSession
		again    int
		request  func() *http.Request
	}{
		{"PATCH", []TusSession{{ID: tusTestUploadID, TargetPath: targetPath, Size: 8}}, http.StatusNotFound, func() *http.Request {
			return tusRequest(http.MethodPatch, "/.tus/.uploads/"+tusTestUploadID, map[string]string{
				"Authorization": authorization,
				"Content-Type":  "application/offset+octet-stream",
				"Upload-Offset": "8",
			}, "")
		}},
		{"concatenation", []TusSession{
			{ID: tusTestPartialAID, TargetPath: targetPath, Size: 8, Concat: TusConcatPartial},
			{ID: tusTestPartialBID, TargetPath: targetPath, Size: 8, Concat: TusConcatPartial},
		}, http.StatusConflict, func() *http.Request {
			return tusRequest(http.MethodPost, "/.tus"+targetPath, map[string]string{
				"Authorization": authorization,
				"Upload-Concat": "final;/.tus/.uploads/" + tusTestPartialAID + " /.tus/.uploads/" + tusTestPartialBID,
			}, "")
		}},
	} {
		t.Run(tt.name, func(t *testing.T) {
			fs, store := newTusTestServer(t, nil)
			store.entries[bucket] = newDirectoryEntry(bucket, 100)
			for i, session := range tt.sessions {
				seedTusSession(t, fs, store, session)
				seedTusChunk(t, fs, store, session.ID, 0, 8, fmt.Sprintf("%d,01637037d6", 3+i))
			}
			send := func() int {
				rec := httptest.NewRecorder()
				fs.tusHandler(rec, tt.request())
				return rec.Code
			}

			unlock, _ := filer.LockEntryPaths(fs.entryLockTable, "test", bucket)
			var completing racingCall
			var code int
			completing.start(t, func() error { code = send(); return nil })
			if err := store.DeleteEntry(context.Background(), bucket); err != nil {
				t.Error(err)
			}
			unlock()
			completing.wait(t)
			if code != http.StatusNotFound {
				t.Errorf("the request was answered with %d, want 404", code)
			}
			if code = send(); code != tt.again {
				t.Errorf("sent again, it was answered with %d, want %d", code, tt.again)
			}
			if raceTestHas(store, bucket) {
				t.Error("the bucket is back")
			}
			for _, session := range tt.sessions {
				if raceTestHas(store, fs.tusSessionPath(session.ID)) {
					session.ExpiresAt = time.Now().Add(-time.Hour)
					seedTusSession(t, fs, store, session)
				}
			}
			fs.cleanupExpiredTusSessions()
			if freed := queuedDeletions(fs.filer); len(freed) != 0 {
				t.Errorf("freed %v", freed)
			}
			for _, session := range tt.sessions {
				if raceTestHas(store, fs.tusSessionPath(session.ID)) {
					t.Errorf("session %s is still there", session.ID)
				}
			}
		})
	}
}

// TestFilerServer_tusCreateHandler_EmptyUpload verifies an upload of no bytes is
// complete once it is created: a client sends no PATCH for it.
func TestFilerServer_tusCreateHandler_EmptyUpload(t *testing.T) {
	for name, tc := range map[string]struct {
		headers map[string]string
		created bool
		offset  string
	}{
		"creation":             {headers: nil, created: true},
		"creation with upload": {headers: map[string]string{"Content-Type": "application/offset+octet-stream"}, created: true, offset: "0"},
		"partial":              {headers: map[string]string{"Upload-Concat": TusConcatPartial}, created: false},
	} {
		t.Run(name, func(t *testing.T) {
			fs, store := newTusTestServer(t, nil)
			req := tusRequest(http.MethodPost, "/.tus/buckets/data/empty.txt", tc.headers, "")
			req.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestWriteKey, nil, nil))
			req.Header.Set("Upload-Length", "0")
			rec := httptest.NewRecorder()
			fs.tusHandler(rec, req)
			if rec.Code != http.StatusCreated {
				t.Fatalf("POST = %d %s, want %d", rec.Code, rec.Body, http.StatusCreated)
			}
			if got := rec.Header().Get("Upload-Offset"); got != tc.offset {
				t.Fatalf("Upload-Offset = %q, want %q", got, tc.offset)
			}

			entry, err := store.FindEntry(context.Background(), "/buckets/data/empty.txt")
			if created := err == nil; created != tc.created {
				t.Fatalf("file created = %v (%v), want %v", created, err, tc.created)
			}
			if tc.created && (entry.Size() != 0 || len(entry.GetChunks()) != 0) {
				t.Fatalf("file has size %d and %d chunks, want an empty one", entry.Size(), len(entry.GetChunks()))
			}
			uploadID := strings.TrimPrefix(rec.Header().Get("Location"), "/.tus/.uploads/")
			_, err = store.FindEntry(context.Background(), util.FullPath(fs.tusSessionInfoPath(uploadID)))
			if kept := err == nil; kept == tc.created {
				t.Fatalf("session kept = %v (%v), want %v", kept, err, !tc.created)
			}
		})
	}
}

// TestFilerServer_tusCreateHandler_FailedCompletionLeavesNoSession verifies a
// create request whose file cannot be written removes its session: the client
// is not told where it is.
func TestFilerServer_tusCreateHandler_FailedCompletionLeavesNoSession(t *testing.T) {
	fs, store := newTusTestServer(t, nil)
	if err := fs.filer.FilerConf.SetLocationConf(&filer_pb.FilerConf_PathConf{LocationPrefix: "/buckets/data/", Worm: proto.Bool(true)}); err != nil {
		t.Fatal(err)
	}
	kept := &filer.Entry{FullPath: "/buckets/data/kept.txt", WORMEnforcedAtTsNs: time.Now().UnixNano()}
	if err := store.InsertEntry(context.Background(), kept); err != nil {
		t.Fatal(err)
	}
	req := tusRequest(http.MethodPost, "/.tus/buckets/data/kept.txt", nil, "")
	req.Header.Set("Authorization", "Bearer "+signFilerToken(t, tusTestWriteKey, nil, nil))
	req.Header.Set("Upload-Length", "0")
	rec := httptest.NewRecorder()
	fs.tusHandler(rec, req)
	if rec.Code != http.StatusForbidden {
		t.Fatalf("POST = %d %s, want %d", rec.Code, rec.Body, http.StatusForbidden)
	}
	for path := range store.entries {
		if strings.HasPrefix(path, fs.tusSessionDir()+"/") {
			t.Errorf("session left behind: %s", path)
		}
	}
}

// The entry a TUS upload lands keeps what each chunk is read back with, through
// a PATCH and through a concatenation of partial uploads.
func TestFilerServer_tusUpload_KeepsChunkMetadata(t *testing.T) {
	for _, cipher := range []bool{false, true} {
		t.Run(fmt.Sprintf("cipher=%v", cipher), func(t *testing.T) {
			store := newRenameTestStore()
			fs, volume := newInlineAppendUploadServer(t, newRenameTestFiler(t, store), 0, 4)
			volume.master.keyed.Store(true)
			fs.option.Cipher = cipher
			fs.option.TusBasePath, fs.option.TusMaxSize = "/.tus", TusDefaultMaxSize
			fs.entryLockTable = util.NewLockTable[util.FullPath]()
			fs.filerGuard = security.NewGuard(nil, "", 0, "", 0, "", "")
			fs.volumeGuard = security.NewGuard(nil, "", 0, "", 0, "", "")

			// tus sends one request and returns where it says the upload is
			tus := func(method, path string, headers map[string]string, body string) string {
				rec := httptest.NewRecorder()
				fs.tusHandler(rec, tusRequest(method, path, headers, body))
				if rec.Code != http.StatusCreated && rec.Code != http.StatusNoContent {
					t.Fatalf("%s %s = %d %s", method, path, rec.Code, rec.Body.String())
				}
				return rec.Header().Get("Location")
			}
			read := func(path, want string) {
				entry, err := store.FindEntry(context.Background(), util.FullPath(path))
				if err != nil {
					t.Fatalf("find %s: %v", path, err)
				}
				for _, chunk := range entry.GetChunks() {
					if chunk.ETag == "" || (len(chunk.CipherKey) > 0) != cipher {
						t.Errorf("%s chunk %s: etag %q, cipher key of %d bytes", path, chunk.FileId, chunk.ETag, len(chunk.CipherKey))
					}
				}
				entry.FileSize = entry.Size() // a real store hands the size back
				if err := store.UpdateEntry(context.Background(), entry); err != nil {
					t.Fatal(err)
				}
				rec := httptest.NewRecorder()
				fs.GetOrHeadHandler(rec, httptest.NewRequest(http.MethodGet, path, nil))
				if rec.Code != http.StatusOK || rec.Body.String() != want {
					t.Errorf("GET %s = %d, %d bytes, want the %d uploaded", path, rec.Code, rec.Body.Len(), len(want))
				}
			}
			upload := func(location, data string) {
				tus(http.MethodPatch, location, map[string]string{"Upload-Offset": "0", "Content-Type": "application/offset+octet-stream"}, data)
			}

			data := strings.Repeat("a line of text the volume server stores compressed\n", 40)
			length := map[string]string{"Upload-Length": strconv.Itoa(len(data))}
			upload(tus(http.MethodPost, "/.tus/dir/patched.txt", length, ""), data)
			read("/dir/patched.txt", data)

			length["Upload-Concat"] = TusConcatPartial
			partial := tus(http.MethodPost, "/.tus/dir/joined.txt", length, "")
			upload(partial, data)
			tus(http.MethodPost, "/.tus/dir/joined.txt", map[string]string{"Upload-Concat": TusConcatFinalPrefix + partial}, "")
			read("/dir/joined.txt", data)

			// the second partial's chunk lands at a nonzero offset
			other := strings.Repeat("another line, so the two halves differ\n", 40)
			second := tus(http.MethodPost, "/.tus/dir/two.txt", map[string]string{"Upload-Length": strconv.Itoa(len(other)), "Upload-Concat": TusConcatPartial}, "")
			upload(second, other)
			first := tus(http.MethodPost, "/.tus/dir/two.txt", length, "")
			upload(first, data)
			tus(http.MethodPost, "/.tus/dir/two.txt", map[string]string{"Upload-Concat": TusConcatFinalPrefix + first + " " + second}, "")
			read("/dir/two.txt", data+other)
		})
	}
}

// A record whose attribute cannot be read still counts for the offset and for
// the cleanup of its chunk, as a record without the attribute does.
func TestParseTusChunkPath_UnreadableAttributeKeepsRange(t *testing.T) {
	fs := &FilerServer{}
	entry := &filer.Entry{
		FullPath: util.FullPath(fs.tusChunkPath("upload", 4096, 1024, "3,01637037d6")),
		Attr:     filer.Attr{Crtime: time.Unix(0, 7)},
		Extended: map[string][]byte{s3_constants.TusChunkInfoKey: []byte(`{"cipher_key":`)},
	}
	chunk, err := parseTusChunkPath(entry)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if chunk.Offset != 4096 || chunk.Size != 1024 || chunk.FileId != "3,01637037d6" || chunk.UploadAt != 7 || chunk.CipherKey != nil {
		t.Errorf("chunk = %+v", chunk)
	}
}
