package handlers

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"mime/multipart"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestValidateAndCleanFilePath_AllowsControlChars(t *testing.T) {
	h := &FileBrowserHandlers{}

	// S3 object keys may legally contain any UTF-8 bytes, including control
	// characters like \n, \r, and \x00. The admin UI must be able to browse
	// and manage such entries rather than silently stripping or rejecting them.
	cases := []struct {
		in   string
		want string
	}{
		{"/buckets/profilebuilder/3testGB.zip\n ", "/buckets/profilebuilder/3testGB.zip\n "},
		{"/foo\rbar", "/foo\rbar"},
		{"/foo\x00bar", "/foo\x00bar"},
		{"/normal/path.txt", "/normal/path.txt"},
		// Missing leading slash should be added back.
		{"relative/path.txt", "/relative/path.txt"},
		// Duplicate slashes should be collapsed by path.Clean.
		{"/a//b", "/a/b"},
		// ".." inside a file or directory name is not a parent component.
		{"/buckets/reports/report..csv", "/buckets/reports/report..csv"},
		{"/a../b", "/a../b"},
	}
	for _, tc := range cases {
		got, err := h.validateAndCleanFilePath(tc.in)
		if err != nil {
			t.Errorf("validateAndCleanFilePath(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("validateAndCleanFilePath(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}
}

func TestValidateAndCleanFilePath_RejectsEmpty(t *testing.T) {
	h := &FileBrowserHandlers{}
	if _, err := h.validateAndCleanFilePath(""); err == nil {
		t.Errorf("expected empty path rejection")
	}
}

func TestValidateAndCleanFilePath_RejectsParentComponents(t *testing.T) {
	h := &FileBrowserHandlers{}
	for _, p := range []string{"../etc", "../../etc/iam", "..", "a/../../b"} {
		if _, err := h.validateAndCleanFilePath(p); err == nil {
			t.Errorf("validateAndCleanFilePath(%q): expected traversal rejection", p)
		}
	}
}

func TestCleanReadPath_DeniesRestrictedForReadOnly(t *testing.T) {
	h := &FileBrowserHandlers{}

	denied := []string{"/etc", "/etc/iam", "/etc/iam/identities/root.json",
		"/etc/s3/kek.json", "/etc/../etc/iam/identity.json", "/a/../../etc/x",
		"/topics/.system/log", "/topics/.system/log/2026-12-30/17-06.3ec38bfd", "/topics/x/../.system/log/"}
	for _, p := range denied {
		req := httptest.NewRequest(http.MethodGet, "/api/files/download?path="+p, nil)
		req = req.WithContext(dash.WithAuthContext(req.Context(), "ro", dash.RoleReadOnly, "csrf"))
		w := httptest.NewRecorder()

		if _, ok := h.cleanReadPath(w, req); ok {
			t.Errorf("path %q: expected denial for read-only session", p)
			continue
		}
		if w.Code != http.StatusForbidden {
			t.Errorf("path %q: expected 403, got %d", p, w.Code)
		}
	}
}

func TestCleanReadPath_AllowsRestrictedForAdminAndNoRole(t *testing.T) {
	h := &FileBrowserHandlers{}

	for _, role := range []string{"admin", ""} {
		for _, p := range []string{"/etc/iam/identities/root.json", "/topics/.system/log/2026-12-30/17-06.3ec38bfd"} {
			req := httptest.NewRequest(http.MethodGet, "/api/files/download?path="+p, nil)
			req = req.WithContext(dash.WithAuthContext(req.Context(), "u", role, "csrf"))
			w := httptest.NewRecorder()

			if _, ok := h.cleanReadPath(w, req); !ok {
				t.Errorf("role %q: expected %q to be allowed, got %d", role, p, w.Code)
			}
		}
	}
}

func TestCleanReadPath_AllowsReadOnlyElsewhere(t *testing.T) {
	h := &FileBrowserHandlers{}

	for _, p := range []string{"/buckets/foo/bar.txt", "/etcx/file", "/etcetera", "/",
		"/topics", "/topics/.system/logs", "/topics/ns/log"} {
		req := httptest.NewRequest(http.MethodGet, "/api/files/download?path="+p, nil)
		req = req.WithContext(dash.WithAuthContext(req.Context(), "ro", dash.RoleReadOnly, "csrf"))
		w := httptest.NewRecorder()

		if _, ok := h.cleanReadPath(w, req); !ok {
			t.Errorf("path %q: expected allowed for read-only session, got %d", p, w.Code)
		}
	}
}

func TestExportExcludedPrefixes_ReadOnlyDropsEtc(t *testing.T) {
	etcPrefix := strings.TrimSuffix(filer.DirectoryEtcRoot, "/")

	req := httptest.NewRequest(http.MethodGet, "/api/files/metadata/export?path=/", nil)
	req = req.WithContext(dash.WithAuthContext(req.Context(), "ro", dash.RoleReadOnly, "csrf"))
	if got := exportExcludedPrefixes(req); !slices.Contains(got, etcPrefix) {
		t.Errorf("read-only export should exclude %q, got %v", etcPrefix, got)
	}

	for _, role := range []string{"admin", ""} {
		req := httptest.NewRequest(http.MethodGet, "/api/files/metadata/export?path=/", nil)
		req = req.WithContext(dash.WithAuthContext(req.Context(), "u", role, "csrf"))
		if got := exportExcludedPrefixes(req); slices.Contains(got, etcPrefix) {
			t.Errorf("role %q: export should keep %q, got %v", role, etcPrefix, got)
		}
	}
}

func TestListFolders_RejectsPathOutsideBuckets(t *testing.T) {
	h := &FileBrowserHandlers{adminServer: &dash.AdminServer{}}

	cases := []string{"/etc/seaweedfs", "/", "/notbuckets/foo", "/buckets-not-really/foo",
		"/buckets/../etc", "/buckets/..", "/buckets/foo/../../etc", `/buckets\..\etc`}
	for _, path := range cases {
		req := httptest.NewRequest(http.MethodGet, "/api/files/list-folders?path="+path, nil)
		w := httptest.NewRecorder()

		h.ListFolders(w, req)

		if w.Code != http.StatusBadRequest {
			t.Errorf("path %q: expected 400, got %d (body: %s)", path, w.Code, w.Body.String())
		}
	}
}

func TestUploadFile_RejectsOversizedUpload(t *testing.T) {
	adminServer := &dash.AdminServer{}
	adminServer.SetUploadMaxSize(1 << 20)
	h := &FileBrowserHandlers{adminServer: adminServer}

	// 1.5MB and two 600KB files fit the body allowance but exceed the file total;
	// 3MB trips the body cap.
	for _, sizes := range [][]int{{3 << 19}, {600 << 10, 600 << 10}, {3 << 20}} {
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		for i, size := range sizes {
			part, err := mw.CreateFormFile("files", fmt.Sprintf("big%d.bin", i))
			if err != nil {
				t.Fatal(err)
			}
			part.Write(make([]byte, size))
		}
		mw.WriteField("path", "/buckets/b")
		mw.Close()

		req := httptest.NewRequest(http.MethodPost, "/api/files/upload", &body)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		w := httptest.NewRecorder()

		h.UploadFile(w, req)

		if w.Code != http.StatusRequestEntityTooLarge {
			t.Errorf("sizes %v: expected 413, got %d (body: %s)", sizes, w.Code, w.Body.String())
		}
		if !strings.Contains(w.Body.String(), "1 MB limit") {
			t.Errorf("sizes %v: expected the limit in the error, got %s", sizes, w.Body.String())
		}
	}
}

func TestUploadFile_RemovesSpooledParts(t *testing.T) {
	tmpDir := t.TempDir()
	t.Setenv("TMPDIR", tmpDir)

	adminServer := &dash.AdminServer{}
	adminServer.SetUploadMaxSize(34 << 20)
	h := &FileBrowserHandlers{adminServer: adminServer}

	// The 33MB part spills to disk; together the parts exceed the limit, so the upload stops there.
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	for i, size := range []int{33 << 20, 3 << 19} {
		part, err := mw.CreateFormFile("files", fmt.Sprintf("part%d.bin", i))
		if err != nil {
			t.Fatal(err)
		}
		part.Write(make([]byte, size))
	}
	mw.Close()

	req := httptest.NewRequest(http.MethodPost, "/api/files/upload", &body)
	req.Header.Set("Content-Type", mw.FormDataContentType())
	w := httptest.NewRecorder()

	h.UploadFile(w, req.WithContext(req.Context()))

	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("expected 413, got %d (body: %s)", w.Code, w.Body.String())
	}
	if left, _ := os.ReadDir(tmpDir); len(left) != 0 {
		t.Errorf("spooled parts left behind: %v", left)
	}
}

func TestIsRelativeUploadPath(t *testing.T) {
	for name, want := range map[string]bool{
		"a.txt":         true,
		"photos/a.jpg":  true,
		"a/b/c/..x.txt": true,
		"/etc/a":        false,
		"a/../../b":     false,
		"..":            false,
		"a//b":          false,
		"./a":           false,
		"a/":            false,
	} {
		if got := isRelativeUploadPath(name); got != want {
			t.Errorf("isRelativeUploadPath(%q) = %v, want %v", name, got, want)
		}
	}
}

func TestUploadFile_FolderRelativePaths(t *testing.T) {
	h := &FileBrowserHandlers{adminServer: &dash.AdminServer{}}
	upload := func(relativePaths string) *httptest.ResponseRecorder {
		var body bytes.Buffer
		mw := multipart.NewWriter(&body)
		for _, name := range []string{"a.txt", "b.txt"} {
			part, err := mw.CreateFormFile("files", name)
			if err != nil {
				t.Fatal(err)
			}
			part.Write([]byte(name))
		}
		mw.WriteField("path", "/buckets/b")
		mw.WriteField("relativePaths", relativePaths)
		mw.Close()
		req := httptest.NewRequest(http.MethodPost, "/api/files/upload", &body)
		req.Header.Set("Content-Type", mw.FormDataContentType())
		w := httptest.NewRecorder()
		h.UploadFile(w, req)
		return w
	}

	for _, paths := range []string{`["dir/a.txt"]`, `not json`, ``, `null`} {
		if w := upload(paths); w.Code != http.StatusBadRequest {
			t.Errorf("relativePaths %s: expected 400, got %d (body: %s)", paths, w.Code, w.Body.String())
		}
	}

	w := upload(`["../a.txt", "dir\\..\\..\\b.txt"]`)
	if w.Code != http.StatusInternalServerError {
		t.Fatalf("expected every escaping path to fail, got %d (body: %s)", w.Code, w.Body.String())
	}
	if strings.Count(w.Body.String(), "invalid relative path") != 2 {
		t.Errorf("expected both paths rejected before upload, got %s", w.Body.String())
	}
}

func TestDownloadDisposition_InlinesOnlyScriptFreeTypes(t *testing.T) {
	for _, tc := range []struct {
		contentType string
		inline      bool
		want        string
	}{
		{"image/png", true, "inline"},
		{"image/jpeg", true, "inline"},
		{"application/pdf", true, "inline"},
		{"image/png", false, "attachment"},
		{"image/svg+xml", true, "attachment"},
		{"image/foo+xml", true, "attachment"},
		{"text/html", true, "attachment"},
		{"application/xhtml+xml", true, "attachment"},
		{"application/octet-stream", true, "attachment"},
	} {
		if got := downloadDisposition(tc.contentType, tc.inline); got != tc.want {
			t.Errorf("downloadDisposition(%q, %v) = %q, want %q", tc.contentType, tc.inline, got, tc.want)
		}
	}
}

// createFolderFiler keeps entries the way the filer does: a create replaces
// the entry at its path unless it is exclusive.
type createFolderFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu      sync.Mutex
	entries map[string]*filer_pb.Entry
}

func (f *createFolderFiler) CreateEntry(_ context.Context, req *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	key := req.Directory + "/" + req.Entry.Name
	if _, found := f.entries[key]; found && req.OExcl {
		return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_ENTRY_ALREADY_EXISTS, Error: "entry already exists"}, nil
	}
	f.entries[key] = req.Entry
	return &filer_pb.CreateEntryResponse{}, nil
}

type createFolderMaster struct {
	master_pb.UnimplementedSeaweedServer
	filer string
}

func (m *createFolderMaster) KeepConnected(stream master_pb.Seaweed_KeepConnectedServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&master_pb.KeepConnectedResponse{}); err != nil {
		return err
	}
	<-stream.Context().Done()
	return stream.Context().Err()
}

func (m *createFolderMaster) ListClusterNodes(context.Context, *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{{Address: m.filer}}}, nil
}

func serveCreateFolderTest(t *testing.T, register func(*grpc.Server)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	server := grpc.NewServer()
	register(server)
	go server.Serve(listener)
	t.Cleanup(server.Stop)
	return string(pb.NewServerAddress("127.0.0.1", 1, listener.Addr().(*net.TCPAddr).Port))
}

func TestCreateFolderKeepsAnExistingEntry(t *testing.T) {
	fileFiler := &createFolderFiler{entries: map[string]*filer_pb.Entry{
		"/buckets/b": {Name: "b", IsDirectory: true, Quota: 1024, Extended: map[string][]byte{"versioning": []byte("Enabled")}},
	}}
	filerAddress := serveCreateFolderTest(t, func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, fileFiler) })
	masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
		master_pb.RegisterSeaweedServer(s, &createFolderMaster{filer: filerAddress})
	})
	adminServer := dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
	t.Cleanup(adminServer.Shutdown)
	h := &FileBrowserHandlers{adminServer: adminServer}

	for _, tc := range []struct {
		name string
		want int
	}{
		{"b", http.StatusConflict},
		{".", http.StatusBadRequest},
		{"..", http.StatusBadRequest},
		{"new", http.StatusOK},
	} {
		body := strings.NewReader(fmt.Sprintf(`{"path":"/buckets","folder_name":%q}`, tc.name))
		w := httptest.NewRecorder()
		h.CreateFolder(w, httptest.NewRequest(http.MethodPost, "/api/files/create-folder", body))
		if w.Code != tc.want {
			t.Errorf("folder %q: got %d, want %d (body: %s)", tc.name, w.Code, tc.want, w.Body.String())
		}
		if tc.want == http.StatusConflict && !strings.Contains(w.Body.String(), `"/buckets/b already exists"`) {
			t.Errorf("folder %q: body %s does not name the existing path alone", tc.name, w.Body.String())
		}
	}

	fileFiler.mu.Lock()
	defer fileFiler.mu.Unlock()
	if b := fileFiler.entries["/buckets/b"]; b.Quota != 1024 || string(b.Extended["versioning"]) != "Enabled" {
		t.Errorf("existing entry was replaced: quota %d, extended %v", b.Quota, b.Extended)
	}
}

type uploadFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	volume string
	create func() (*filer_pb.CreateEntryResponse, error)
}

func (f *uploadFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{}, nil
}

func (f *uploadFiler) AssignVolume(context.Context, *filer_pb.AssignVolumeRequest) (*filer_pb.AssignVolumeResponse, error) {
	return &filer_pb.AssignVolumeResponse{FileId: "3,0144b2b3c4", Count: 1, Location: &filer_pb.Location{Url: f.volume, PublicUrl: f.volume}}, nil
}

func (f *uploadFiler) CreateEntry(context.Context, *filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
	return f.create()
}

type uploadMaster struct {
	createFolderMaster
	lookups atomic.Int32
}

func (m *uploadMaster) LookupVolume(context.Context, *master_pb.LookupVolumeRequest) (*master_pb.LookupVolumeResponse, error) {
	m.lookups.Add(1)
	return &master_pb.LookupVolumeResponse{}, nil
}

func TestUploadDeletesItsChunksOnlyIfTheFilerRefusedTheFile(t *testing.T) {
	volume := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusCreated)
		fmt.Fprint(w, `{"size":4,"eTag":"098f6bcd"}`)
	}))
	t.Cleanup(volume.Close)

	for _, tc := range []struct {
		name    string
		create  func() (*filer_pb.CreateEntryResponse, error)
		deletes bool
	}{
		{"refused", func() (*filer_pb.CreateEntryResponse, error) {
			return &filer_pb.CreateEntryResponse{ErrorCode: filer_pb.FilerError_READ_ONLY, Error: "read only"}, nil
		}, true},
		{"answer lost", func() (*filer_pb.CreateEntryResponse, error) {
			return nil, status.Error(codes.Unavailable, "the filer was killed")
		}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerServer := &uploadFiler{volume: strings.TrimPrefix(volume.URL, "http://"), create: tc.create}
			filerAddress := serveCreateFolderTest(t, func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, filerServer) })
			master := &uploadMaster{createFolderMaster: createFolderMaster{filer: filerAddress}}
			masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, master) })
			adminServer := dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
			t.Cleanup(adminServer.Shutdown)
			h := &FileBrowserHandlers{adminServer: adminServer}

			err := h.uploadFileGrpc(t.Context(), "/buckets/b/f", "f", "text/plain", strings.NewReader("test"))
			if err == nil || !strings.Contains(err.Error(), "create entry") {
				t.Fatalf("upload error = %v, want that of the create", err)
			}
			if deletes := master.lookups.Load() > 0; deletes != tc.deletes {
				t.Errorf("chunks deleted = %v, want %v", deletes, tc.deletes)
			}
		})
	}
}

// growingFiler answers each lookup of the file with the next of its sizes.
type growingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
	mu    sync.Mutex
	sizes []uint64
}

func (f *growingFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	size := f.sizes[0]
	if len(f.sizes) > 1 {
		f.sizes = f.sizes[1:]
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Attributes: &filer_pb.FuseAttributes{FileSize: size}}}, nil
}

func TestViewFileOfAFileThatGrows(t *testing.T) {
	filerServer := &growingFiler{}
	filerAddress := serveCreateFolderTest(t, func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, filerServer) })
	masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
		master_pb.RegisterSeaweedServer(s, &createFolderMaster{filer: filerAddress})
	})
	adminServer := dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
	t.Cleanup(adminServer.Shutdown)
	h := &FileBrowserHandlers{adminServer: adminServer}

	const tooLarge = "File too large for viewing (>1MB)"
	for _, tc := range []struct {
		name   string
		sizes  []uint64
		length int
		reason string
	}{
		{"at the limit", []uint64{maxViewFileSize}, maxViewFileSize, ""},
		{"above the limit", []uint64{maxViewFileSize + 1}, 0, tooLarge},
		{"grown above the limit", []uint64{600, maxViewFileSize + 1}, 0, tooLarge},
		{"larger than an int64", []uint64{1 << 63}, 0, tooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			filerServer.mu.Lock()
			filerServer.sizes = tc.sizes
			filerServer.mu.Unlock()
			w := httptest.NewRecorder()
			h.ViewFile(w, httptest.NewRequest(http.MethodGet, "/api/files/view?path=/buckets/b/notes.txt", nil))
			var got struct {
				Content  string
				Viewable bool
				Reason   string
			}
			if err := json.Unmarshal(w.Body.Bytes(), &got); err != nil {
				t.Fatalf("%v: %.200s", err, w.Body.String())
			}
			if got.Viewable != (tc.reason == "") || len(got.Content) != tc.length || got.Reason != tc.reason {
				t.Errorf("viewable %v with %d bytes, reason %q", got.Viewable, len(got.Content), got.Reason)
			}
		})
	}
}

type deletingFiler struct {
	filer_pb.UnimplementedSeaweedFilerServer
}

func (*deletingFiler) DeleteEntry(_ context.Context, req *filer_pb.DeleteEntryRequest) (*filer_pb.DeleteEntryResponse, error) {
	if req.Name == "stays" {
		return &filer_pb.DeleteEntryResponse{Error: "it stays"}, nil
	}
	return &filer_pb.DeleteEntryResponse{}, nil
}

func (*deletingFiler) LookupDirectoryEntry(_ context.Context, req *filer_pb.LookupDirectoryEntryRequest) (*filer_pb.LookupDirectoryEntryResponse, error) {
	entry := &filer_pb.Entry{Name: req.Name, IsDirectory: req.Name != "file"}
	switch req.Name {
	case "gone":
		return nil, filer_pb.ErrNotFound
	case "broken":
		return nil, status.Error(codes.Internal, "the store is broken")
	case "lake":
		entry.Extended = map[string][]byte{s3tables.ExtendedKeyTableBucket: []byte("true")}
	}
	return &filer_pb.LookupDirectoryEntryResponse{Entry: entry}, nil
}

func (*deletingFiler) GetFilerConfiguration(context.Context, *filer_pb.GetFilerConfigurationRequest) (*filer_pb.GetFilerConfigurationResponse, error) {
	return &filer_pb.GetFilerConfigurationResponse{DirBuckets: "/objects"}, nil
}

type usersOfBuckets struct {
	iam_pb.UnimplementedSeaweedIdentityAccessManagementServer
}

func (usersOfBuckets) GetConfiguration(context.Context, *iam_pb.GetConfigurationRequest) (*iam_pb.GetConfigurationResponse, error) {
	return &iam_pb.GetConfigurationResponse{Configuration: &iam_pb.S3ApiConfiguration{Identities: []*iam_pb.Identity{
		{Name: "alice", Actions: []string{"Read:photos", "Write:lake", "List:stays", "Read:other", "Read:file", "Read:gone", "Read:folder", "Read:broken"}},
	}}}, nil
}

// A folder that is a bucket is deleted here too, and its users keep their permissions.
func TestDeletedFolderOfABucketNamesItsUsers(t *testing.T) {
	filerAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
		filer_pb.RegisterSeaweedFilerServer(s, &deletingFiler{})
		iam_pb.RegisterSeaweedIdentityAccessManagementServer(s, usersOfBuckets{})
	})
	masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
		master_pb.RegisterSeaweedServer(s, &createFolderMaster{filer: filerAddress})
	})
	adminServer := dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
	t.Cleanup(adminServer.Shutdown)
	h := &FileBrowserHandlers{adminServer: adminServer}

	type bucket struct {
		Bucket string
		Users  []struct{ Actions []string } `json:"users_with_permissions"`
	}
	for _, tc := range []struct {
		name string
		path any
		want map[string]string
	}{
		{"bucket", "/objects/photos", map[string]string{"photos": "Read:photos"}},
		{"table bucket", "/buckets/lake", map[string]string{"lake": "Write:lake"}},
		{"bucket nobody can use", "/objects/unused", nil},
		{"file beside the buckets", "/objects/file", nil},
		{"bucket that is gone", "/objects/gone", nil},
		{"folder beside the table buckets", "/buckets/folder", nil},
		{"folder in a bucket", "/objects/unused/photos", nil},
		{"folder elsewhere", "/home/photos", nil},
		{"bucket after one that cannot be read", []string{"/objects/broken", "/objects/photos"}, map[string]string{"photos": "Read:photos"}},
		{"several", []string{"/objects/photos", "/objects/stays", "/buckets/lake", "/objects/photos/a"}, map[string]string{"photos": "Read:photos", "lake": "Write:lake"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			field, handler := "path", h.DeleteFile
			if _, several := tc.path.([]string); several {
				field, handler = "paths", h.DeleteMultipleFiles
			}
			body, err := json.Marshal(map[string]any{field: tc.path})
			if err != nil {
				t.Fatal(err)
			}
			w := httptest.NewRecorder()
			handler(w, httptest.NewRequest(http.MethodDelete, "/", bytes.NewReader(body)))
			var answer struct{ Buckets []bucket }
			if err := json.Unmarshal(w.Body.Bytes(), &answer); err != nil || w.Code != http.StatusOK {
				t.Fatalf("status %d, %v: %s", w.Code, err, w.Body)
			}
			got := map[string]string{}
			for _, b := range answer.Buckets {
				for _, user := range b.Users {
					got[b.Bucket] += strings.Join(user.Actions, ",")
				}
			}
			if !maps.Equal(got, tc.want) {
				t.Errorf("buckets %v, want %v", got, tc.want)
			}
		})
	}
}
