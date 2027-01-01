package handlers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gorilla/mux"
	"github.com/gorilla/sessions"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
)

type filerGroupMaster struct {
	createFolderMaster
	filers map[string]string // by group
	s3     map[string]string // endpoint by group
}

func (m *filerGroupMaster) ListClusterNodes(_ context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	resp := &master_pb.ListClusterNodesResponse{}
	if req.ClientType == cluster.S3Type {
		for filerGroup, endpoint := range m.s3 {
			if req.AllFilerGroups || req.FilerGroup == filerGroup {
				resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: "127.0.0.1:1", FilerGroup: filerGroup, S3Endpoint: endpoint})
			}
		}
	}
	if req.ClientType != cluster.FilerType {
		return resp, nil
	}
	for filerGroup, address := range m.filers {
		if req.AllFilerGroups || req.FilerGroup == filerGroup {
			resp.ClusterNodes = append(resp.ClusterNodes, &master_pb.ListClusterNodesResponse_ClusterNode{Address: address, FilerGroup: filerGroup})
		}
	}
	return resp, nil
}

func filerGroupTestRouter(t *testing.T, pinned string, authRequired bool, filerGroups ...string) (*mux.Router, map[string]*createFolderFiler) {
	t.Helper()
	master := &filerGroupMaster{filers: map[string]string{}}
	filers := map[string]*createFolderFiler{}
	for _, filerGroup := range filerGroups {
		filers[filerGroup] = &createFolderFiler{entries: map[string]*filer_pb.Entry{}}
		master.filers[filerGroup] = serveCreateFolderTest(t, func(s *grpc.Server) { filer_pb.RegisterSeaweedFilerServer(s, filers[filerGroup]) })
	}
	masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, master) })
	adminServer := dash.NewAdminServer(masterAddress, pinned, nil, "", 0, 0, "")
	t.Cleanup(adminServer.Shutdown)
	router := mux.NewRouter()
	NewAdminHandlers(adminServer, sessions.NewCookieStore([]byte("a-32-byte-key-for-session-tests!"))).SetupRoutes(router, authRequired, "admin", "password", "", "", true)
	return router, filers
}

func do(router http.Handler, method, path, body string) *httptest.ResponseRecorder {
	w := httptest.NewRecorder()
	router.ServeHTTP(w, httptest.NewRequest(method, path, strings.NewReader(body)))
	return w
}

func TestFilerGroupPages(t *testing.T) {
	router, filers := filerGroupTestRouter(t, "", false, "g1", "g 2")

	list := do(router, http.MethodGet, "/cluster/filer-groups", "").Body.String()
	for _, want := range []string{`href="/filer-group/g1/object-store/buckets"`, `href="/filer-group/g%202/files"`} {
		if !strings.Contains(list, want) {
			t.Errorf("the list of filer groups lacks %s", want)
		}
	}

	page := do(router, http.MethodGet, "/filer-group/g%202/cluster/filer-groups", "").Body.String()
	for _, want := range []string{"Filer group: g 2", `href="/filer-group/g%202/object-store/buckets"`, `href="/cluster/filer-groups"`, `src="/filer-group/g%202/static/js/admin.js`} {
		if !strings.Contains(page, want) {
			t.Errorf("a page of group %q lacks %s", "g 2", want)
		}
	}
	if w := do(router, http.MethodGet, "/filer-group/g%202/static/js/admin.js", ""); w.Code != http.StatusOK {
		t.Errorf("static file of a group: %d", w.Code)
	}

	for path, folder := range map[string]string{"/filer-group/g1": "one", "/filer-group/g%202": "two"} {
		if w := do(router, http.MethodPost, path+"/api/files/create-folder", fmt.Sprintf(`{"path":"/top","folder_name":%q}`, folder)); w.Code != http.StatusOK {
			t.Fatalf("create %s: %d %s", folder, w.Code, w.Body.String())
		}
	}
	for filerGroup, folder := range map[string]string{"g1": "/top/one", "g 2": "/top/two"} {
		filers[filerGroup].mu.Lock()
		if entries := filers[filerGroup].entries; len(entries) != 1 || entries[folder] == nil {
			t.Errorf("group %s has %v, want %s alone", filerGroup, entries, folder)
		}
		filers[filerGroup].mu.Unlock()
	}

	if w := do(router, http.MethodGet, "/filer-group/none/files", ""); w.Code != http.StatusNotFound {
		t.Errorf("a group that does not exist: %d", w.Code)
	}
	if w := do(router, http.MethodGet, "/filer-group/g1", ""); w.Header().Get("Location") != "/filer-group/g1/admin" {
		t.Errorf("a group without a page: %d to %q", w.Code, w.Header().Get("Location"))
	}
	// No filer is in the default group.
	for _, path := range []string{"/object-store/buckets", "/files", "/mq/topics"} {
		if w := do(router, http.MethodGet, path, ""); w.Header().Get("Location") != "/cluster/filer-groups" {
			t.Errorf("%s: %d to %q, want the list of filer groups", path, w.Code, w.Header().Get("Location"))
		}
	}
	if w := do(router, http.MethodGet, "/mq/brokers", ""); w.Code != http.StatusOK {
		t.Errorf("the brokers of all groups: %d to %q", w.Code, w.Header().Get("Location"))
	}
}

func TestFilerGroupPagesNeedALogin(t *testing.T) {
	router, filers := filerGroupTestRouter(t, "", true, "", "g1")
	if w := do(router, http.MethodGet, "/filer-group/g1/files", ""); w.Header().Get("Location") != "/filer-group/g1/login" {
		t.Errorf("page: %d to %q", w.Code, w.Header().Get("Location"))
	}
	if w := do(router, http.MethodPost, "/filer-group/g1/api/files/create-folder", `{"path":"/","folder_name":"x"}`); w.Code != http.StatusUnauthorized {
		t.Errorf("api: %d", w.Code)
	}
	if len(filers["g1"].entries) != 0 {
		t.Error("written without a login")
	}
}

// S3 users belong to a filer group, and the admin password to the cluster.
func TestLoginsAcrossFilerGroups(t *testing.T) {
	master := &filerGroupMaster{filers: map[string]string{}, s3: map[string]string{}}
	gateways := map[string]*fakeS3Gateway{}
	for i := range maxFilerGroupViews + 2 {
		master.filers[fmt.Sprintf("g%d", i)] = "127.0.0.1:1"
	}
	for _, filerGroup := range []string{"g0", "g1"} {
		gateways[filerGroup] = newFakeS3Gateway(t)
		master.s3[filerGroup] = gateways[filerGroup].URL
	}
	gateways["g1"].setSecrets(map[string]string{portalTestKey: "another-secret"})
	masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) { master_pb.RegisterSeaweedServer(s, master) })
	adminServer := dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
	t.Cleanup(adminServer.Shutdown)
	router := mux.NewRouter()
	NewAdminHandlers(adminServer, sessions.NewCookieStore([]byte("a-32-byte-key-for-session-tests!"))).SetupRoutes(router, true, "admin", "password", "", "", true)
	browser := func() *portalBrowser {
		return &portalBrowser{t: t, handler: router, cookies: map[string]*http.Cookie{}}
	}

	user := browser()
	if target := user.login("/filer-group/g1", portalTestKey, portalTestSecret); !strings.HasPrefix(target, "/filer-group/g1/login?error=") {
		t.Errorf("a key of g0 in g1 leads to %s", target)
	}
	if target := user.login("/filer-group/g0", portalTestKey, portalTestSecret); target != "/filer-group/g0/portal" {
		t.Fatalf("a login in g0 leads to %s", target)
	}
	if w := user.get("/filer-group/g1/portal"); w.Code != http.StatusSeeOther {
		t.Errorf("a session of g0 opens the portal of g1: %d", w.Code)
	}
	for i := 1; i < maxFilerGroupViews+2; i++ {
		browser().get(fmt.Sprintf("/filer-group/g%d/login", i))
	}
	if w := user.get("/filer-group/g0/portal"); w.Code != http.StatusOK || !strings.Contains(w.Body.String(), `href="/filer-group/g0/portal/buckets/app-a"`) {
		t.Errorf("the session is gone with the view: %d %s", w.Code, w.Body)
	}

	guesser := browser()
	for i := range 10 {
		guesser.login(fmt.Sprintf("/filer-group/g%d", i), "admin", "wrong")
	}
	if target := guesser.login("/filer-group/g11", "admin", "password"); !strings.Contains(target, "Too+many") {
		t.Errorf("after 10 wrong admin passwords in 10 groups, the next login leads to %s", target)
	}
}

func TestAdminOfOneFilerGroupServesNoOther(t *testing.T) {
	router, _ := filerGroupTestRouter(t, "g1", false, "g1", "g2")
	if w := do(router, http.MethodGet, "/filer-group/g2/files", ""); w.Code != http.StatusNotFound {
		t.Errorf("another group: %d", w.Code)
	}
	if list := do(router, http.MethodGet, "/api/cluster/filer-groups", "").Body.String(); !strings.Contains(list, `"g1"`) || strings.Contains(list, `"g2"`) {
		t.Errorf("groups: %s", list)
	}
}

func TestFilerGroupViewsAreBounded(t *testing.T) {
	var filerGroups []string
	for i := range maxFilerGroupViews + 3 {
		filerGroups = append(filerGroups, fmt.Sprintf("g%d", i))
	}
	views := newFilerGroupViews(&dash.AdminServer{}, func(*dash.AdminServer, *mux.Router) {})
	first := views.handlerOf(filerGroups[0])
	for _, filerGroup := range filerGroups[1:] {
		views.handlerOf(filerGroup)
		if views.handlerOf(filerGroups[0]) != first {
			t.Fatal("a view in use was dropped")
		}
	}
	if len(views.views) != maxFilerGroupViews || views.recent.Len() != maxFilerGroupViews {
		t.Errorf("%d views kept, want %d", len(views.views), maxFilerGroupViews)
	}
}
