package handlers

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
	"github.com/gorilla/mux"
	"github.com/gorilla/sessions"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/admin/dash"
	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

const (
	portalTestKey    = "APPAKEY"
	portalTestSecret = "app-a-secret"
)

// fakeS3Gateway checks signatures as the S3 gateway does and serves one bucket.
type fakeS3Gateway struct {
	*httptest.Server
	region string

	mu           sync.Mutex
	secrets      map[string]string // nil accepts every request
	seenKeys     []string
	forwardedFor string
	listQuery    url.Values
}

func newFakeS3Gateway(t *testing.T) *fakeS3Gateway {
	g := &fakeS3Gateway{region: "eu-west-1", secrets: map[string]string{portalTestKey: portalTestSecret}}
	g.Server = httptest.NewServer(g)
	t.Cleanup(g.Close)
	return g
}

func (g *fakeS3Gateway) setSecrets(secrets map[string]string) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.secrets = secrets
}

func (g *fakeS3Gateway) deny(w http.ResponseWriter, status int, code string) {
	w.WriteHeader(status)
	fmt.Fprintf(w, `<Error><Code>%s</Code><Message>refused</Message></Error>`, code)
}

func (g *fakeS3Gateway) authenticate(w http.ResponseWriter, r *http.Request) bool {
	auth := r.Header.Get("Authorization")
	_, rest, _ := strings.Cut(auth, "Credential=")
	scope := strings.Split(strings.SplitN(rest, ",", 2)[0], "/")
	accessKey, region := scope[0], scope[2]
	g.seenKeys = append(g.seenKeys, accessKey)
	if region != g.region {
		w.Header().Set("x-amz-bucket-region", g.region)
		g.deny(w, http.StatusBadRequest, "AuthorizationHeaderMalformed")
		return false
	}
	if g.secrets == nil {
		return true
	}
	secret, found := g.secrets[accessKey]
	if !found {
		g.deny(w, http.StatusForbidden, "InvalidAccessKeyId")
		return false
	}
	_, signed, _ := strings.Cut(auth, "SignedHeaders=")
	again, _ := http.NewRequest(r.Method, "http://"+r.Host+r.URL.RequestURI(), nil)
	for _, name := range strings.Split(strings.SplitN(signed, ",", 2)[0], ";") {
		if name != "host" {
			again.Header[http.CanonicalHeaderKey(name)] = r.Header.Values(name)
		}
	}
	at, _ := time.Parse("20060102T150405Z", r.Header.Get("X-Amz-Date"))
	_ = v4.NewSigner().SignHTTP(r.Context(), aws.Credentials{AccessKeyID: accessKey, SecretAccessKey: secret}, again,
		r.Header.Get("X-Amz-Content-Sha256"), "s3", region, at, func(o *v4.SignerOptions) { o.DisableURIPathEscaping = true })
	if again.Header.Get("Authorization") != auth {
		g.deny(w, http.StatusForbidden, "SignatureDoesNotMatch")
		return false
	}
	return true
}

func (g *fakeS3Gateway) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	g.mu.Lock()
	defer g.mu.Unlock()
	g.forwardedFor = r.Header.Get("X-Forwarded-For")
	if !g.authenticate(w, r) {
		return
	}
	switch {
	case r.URL.Path == "/":
		fmt.Fprint(w, `<ListAllMyBucketsResult><Buckets><Bucket><Name>app-a</Name><CreationDate>2026-01-02T03:04:05Z</CreationDate></Bucket></Buckets></ListAllMyBucketsResult>`)
	case r.URL.Path == "/app-a":
		g.listQuery = r.URL.Query()
		fmt.Fprint(w, `<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><NextContinuationToken>next+1</NextContinuationToken>`+
			`<Contents><Key>docs/</Key><Size>0</Size></Contents><Contents><Key>docs/a%2Bb%20%3Cc%3E.html</Key><Size>5</Size></Contents>`+
			`<CommonPrefixes><Prefix>docs/2026/</Prefix></CommonPrefixes></ListBucketResult>`)
	case r.URL.Path == "/app-a/docs/a+b <c>.html":
		w.Header().Set("Content-Type", "text/html")
		w.Header().Set("ETag", `"v2"`)
		http.ServeContent(w, r, "", time.Unix(1700000000, 0), strings.NewReader("<script>0123</script>"))
	default:
		g.deny(w, http.StatusForbidden, "AccessDenied")
	}
}

type portalBrowser struct {
	t       *testing.T
	handler http.Handler
	cookies map[string]*http.Cookie
}

// portalMaster reports one S3 gateway.
type portalMaster struct {
	createFolderMaster
	s3Endpoint string
}

func (m *portalMaster) ListClusterNodes(_ context.Context, req *master_pb.ListClusterNodesRequest) (*master_pb.ListClusterNodesResponse, error) {
	if req.ClientType != cluster.S3Type {
		return &master_pb.ListClusterNodesResponse{}, nil
	}
	return &master_pb.ListClusterNodesResponse{ClusterNodes: []*master_pb.ListClusterNodesResponse_ClusterNode{
		{Address: "127.0.0.1:1"}, {Address: "127.0.0.1:2", S3Endpoint: m.s3Endpoint},
	}}, nil
}

// newPortalBrowser is a browser that is not signed in yet. The admin server
// learns s3Endpoint from the master.
func newPortalBrowser(t *testing.T, s3Endpoint, urlPrefix string) (*portalBrowser, *mux.Router) {
	t.Helper()
	masterAddress := serveCreateFolderTest(t, func(s *grpc.Server) {
		master_pb.RegisterSeaweedServer(s, &portalMaster{s3Endpoint: s3Endpoint})
	})
	h := newRouteTestAdminHandlers()
	h.adminServer = dash.NewAdminServer(masterAddress, "", nil, "", 0, 0, "")
	t.Cleanup(h.adminServer.Shutdown)
	h.sessionStore = sessions.NewCookieStore([]byte("test-session-key"))
	h.authHandlers = NewAuthHandlers(h.adminServer, h.sessionStore)
	router := mux.NewRouter()
	router.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			next.ServeHTTP(w, r.WithContext(dash.WithURLPrefix(r.Context(), urlPrefix)))
		})
	})
	h.SetupRoutes(router, true, "admin", "password", "viewer", "viewer-password", true)
	return &portalBrowser{t: t, handler: http.StripPrefix(urlPrefix, router), cookies: map[string]*http.Cookie{}}, router
}

func (b *portalBrowser) do(req *http.Request) *httptest.ResponseRecorder {
	for _, c := range b.cookies {
		req.AddCookie(c)
	}
	rec := httptest.NewRecorder()
	b.handler.ServeHTTP(rec, req)
	for _, c := range rec.Result().Cookies() {
		if c.MaxAge < 0 {
			delete(b.cookies, c.Name)
		} else {
			b.cookies[c.Name] = c
		}
	}
	return rec
}

func (b *portalBrowser) get(target string) *httptest.ResponseRecorder {
	return b.do(httptest.NewRequest(http.MethodGet, target, nil))
}

func (b *portalBrowser) login(urlPrefix, username, password string) string {
	b.t.Helper()
	page := b.get(urlPrefix + "/login").Body.String()
	_, rest, _ := strings.Cut(page, `name="csrf_token" value="`)
	token, _, _ := strings.Cut(rest, `"`)
	form := url.Values{"username": {username}, "password": {password}, "csrf_token": {token}}
	req := httptest.NewRequest(http.MethodPost, urlPrefix+"/login", strings.NewReader(form.Encode()))
	req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
	rec := b.do(req)
	if rec.Code != http.StatusSeeOther {
		b.t.Fatalf("login as %s: status %d", username, rec.Code)
	}
	return rec.Header().Get("Location")
}

func TestPortalBrowseAndDownload(t *testing.T) {
	for _, prefix := range []string{"", "/seaweedfs"} {
		t.Run("prefix="+prefix, func(t *testing.T) {
			gateway := newFakeS3Gateway(t)
			b, _ := newPortalBrowser(t, gateway.URL, prefix)

			if got := b.login(prefix, portalTestKey, portalTestSecret); got != prefix+"/portal" {
				t.Fatalf("signed in to %q", got)
			}
			if b.cookies["s3-portal-session"] == nil || b.cookies[dash.SessionName()] != nil {
				t.Errorf("cookies after an S3 login: %v", b.cookies)
			}
			if got := b.get(prefix + "/login").Header().Get("Location"); got != prefix+"/portal" {
				t.Errorf("the login page sends a signed-in S3 user to %q", got)
			}

			rec := b.get(prefix + "/portal")
			if body := rec.Body.String(); rec.Code != http.StatusOK || !strings.Contains(body, `href="`+prefix+`/portal/buckets/app-a"`) {
				t.Errorf("bucket list: %d %s", rec.Code, body)
			}

			rec = b.get(prefix + "/portal/buckets/app-a?prefix=docs/&token=t1")
			body := rec.Body.String()
			for _, want := range []string{
				"a+b &lt;c&gt;.html",
				prefix + "/portal/buckets/app-a/download?key=docs%2Fa%2Bb+%3Cc%3E.html",
				prefix + "/portal/buckets/app-a?prefix=docs%2F2026%2F",
				"token=next%2B1",
			} {
				if !strings.Contains(body, want) {
					t.Errorf("object list lacks %q: %s", want, body)
				}
			}
			if strings.Count(body, "/download?key=") != 1 {
				t.Error("the folder itself is listed as an object")
			}
			if q := gateway.listQuery; q.Get("prefix") != "docs/" || q.Get("delimiter") != "/" || q.Get("continuation-token") != "t1" {
				t.Errorf("list query %v", q)
			}

			rec = b.get(prefix + "/portal/buckets/app-a/download?key=" + url.QueryEscape("docs/a+b <c>.html"))
			if rec.Code != http.StatusOK || rec.Body.String() != "<script>0123</script>" {
				t.Errorf("download: %d %q", rec.Code, rec.Body.String())
			}
			if d := rec.Header().Get("Content-Disposition"); !strings.HasPrefix(d, "attachment;") || !strings.Contains(d, "a+b <c>.html") {
				t.Errorf("Content-Disposition %q", d)
			}
			if rec.Header().Get("X-Content-Type-Options") != "nosniff" {
				t.Error("download without nosniff")
			}

			rec = b.get(prefix + "/portal/buckets/app-b")
			if rec.Code != http.StatusForbidden || !strings.Contains(rec.Body.String(), "AccessDenied") {
				t.Errorf("foreign bucket: %d", rec.Code)
			}
			if rec = b.get(prefix + "/portal/buckets/arn:aws:s3:::app-a"); rec.Code != http.StatusBadRequest {
				t.Errorf("ARN as a bucket: %d", rec.Code)
			}

			if got := b.get(prefix + "/logout").Header().Get("Location"); got != prefix+"/login" || len(b.cookies) != 0 {
				t.Errorf("logout: %q, cookies %v", got, b.cookies)
			}
		})
	}
}

func TestPortalDownloadRange(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	b.login("", portalTestKey, portalTestSecret)
	target := "/portal/buckets/app-a/download?key=" + url.QueryEscape("docs/a+b <c>.html")

	for _, tc := range []struct {
		ifRange string
		status  int
		body    string
	}{
		{"", http.StatusPartialContent, "0123"},
		{`"v2"`, http.StatusPartialContent, "0123"},
		{`"v1"`, http.StatusOK, "<script>0123</script>"},
		{"Tue, 14 Nov 2023 22:13:20 GMT", http.StatusOK, "<script>0123</script>"},
	} {
		req := httptest.NewRequest(http.MethodGet, target, nil)
		req.Header.Set("Range", "bytes=8-11")
		if tc.ifRange != "" {
			req.Header.Set("If-Range", tc.ifRange)
		}
		rec := b.do(req)
		if rec.Code != tc.status || rec.Body.String() != tc.body {
			t.Errorf("If-Range %q: %d %q", tc.ifRange, rec.Code, rec.Body.String())
		}
		if tc.status == http.StatusPartialContent && rec.Header().Get("Content-Range") != "bytes 8-11/21" {
			t.Errorf("Content-Range %q", rec.Header().Get("Content-Range"))
		}
	}
	req := httptest.NewRequest(http.MethodGet, target, nil)
	req.Header.Set("Range", "bytes=100-")
	if rec := b.do(req); rec.Code != http.StatusRequestedRangeNotSatisfiable {
		t.Errorf("range past the end: %d", rec.Code)
	}
}

func TestPortalSessionOpensNoAdminRoute(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, router := newPortalBrowser(t, gateway.URL, "")
	b.login("", portalTestKey, portalTestSecret)

	public := map[string]bool{"/health": true, "/metrics": true, "/favicon.ico": true, "/login": true, "/logout": true}
	checked := 0
	err := router.Walk(func(route *mux.Route, _ *mux.Router, _ []*mux.Route) error {
		template, err := route.GetPathTemplate()
		methods, methodsErr := route.GetMethods()
		if err != nil || methodsErr != nil || public[template] || strings.HasPrefix(template, "/portal") {
			return nil
		}
		target := strings.NewReplacer("{", "", "}", "").Replace(template)
		for _, method := range methods {
			rec := b.do(httptest.NewRequest(method, target, nil))
			if strings.HasPrefix(template, "/api/") {
				if rec.Code != http.StatusUnauthorized {
					t.Errorf("%s %s: %d, want 401", method, target, rec.Code)
				}
			} else if location := rec.Header().Get("Location"); rec.Code != http.StatusTemporaryRedirect || location != "/login" {
				t.Errorf("%s %s: %d to %q, want a redirect to /login", method, target, rec.Code, location)
			}
			checked++
		}
		return nil
	})
	if err != nil || checked < 100 {
		t.Fatalf("checked %d routes: %v", checked, err)
	}
}

func TestAdminSessionOpensNoPortal(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	if got := b.login("", "admin", "password"); got != "/admin" {
		t.Fatalf("admin signed in to %q", got)
	}
	for _, target := range []string{"/portal", "/portal/buckets/app-a", "/portal/buckets/app-a/download?key=x"} {
		if rec := b.get(target); rec.Code != http.StatusSeeOther || rec.Header().Get("Location") != "/login" {
			t.Errorf("%s: %d to %q", target, rec.Code, rec.Header().Get("Location"))
		}
	}
}

func TestPortalLoginRefusals(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")

	for _, tc := range [][2]string{{portalTestKey, "wrong"}, {"UNKNOWN", portalTestSecret}, {"", ""}, {"admin", "wrong"}, {"Admin", "wrong"}, {"viewer", "wrong"}} {
		if got, _ := url.QueryUnescape(b.login("", tc[0], tc[1])); got != "/login?error=Invalid credentials" {
			t.Errorf("%q: %q", tc[0], got)
		}
	}
	for _, key := range gateway.seenKeys {
		if strings.EqualFold(key, "admin") || key == "viewer" {
			t.Errorf("a failed login as %s reached the gateway", key)
		}
	}
	if b.cookies["s3-portal-session"] != nil {
		t.Error("a refused login left a portal cookie")
	}

	gateway.setSecrets(nil)
	if got := b.login("", "ANY", "thing"); !strings.HasPrefix(got, "/login?error=") || !strings.Contains(got, "no+users") {
		t.Errorf("a gateway that accepts every signature signed in to %q", got)
	}

	gateway.Close()
	if got := b.login("", portalTestKey, portalTestSecret); !strings.Contains(got, "not+reachable") {
		t.Errorf("gateway down: %q", got)
	}
}

func TestPortalEndsWhenKeyIsRemoved(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	b.login("", portalTestKey, portalTestSecret)
	stolen := *b.cookies["s3-portal-session"]

	gateway.setSecrets(map[string]string{})
	if got := b.get("/portal").Header().Get("Location"); !strings.HasPrefix(got, "/login?error=") || b.cookies["s3-portal-session"] != nil {
		t.Errorf("removed key: %q, cookies %v", got, b.cookies)
	}

	gateway.setSecrets(map[string]string{portalTestKey: portalTestSecret})
	b.cookies["s3-portal-session"] = &stolen
	if rec := b.get("/portal"); rec.Code != http.StatusSeeOther {
		t.Errorf("an ended session still opens the portal: %d", rec.Code)
	}
}

func TestPortalEndsWhenGatewayLosesItsUsers(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	for _, target := range []string{"/portal", "/portal/buckets/app-a", "/portal/buckets/app-a/download?key=" + url.QueryEscape("docs/a+b <c>.html")} {
		gateway.setSecrets(map[string]string{portalTestKey: portalTestSecret})
		b.login("", portalTestKey, portalTestSecret)
		gateway.setSecrets(nil)
		if got := b.get(target).Header().Get("Location"); !strings.Contains(got, "no+users") || b.cookies["s3-portal-session"] != nil {
			t.Errorf("%s: %q, cookies %v", target, got, b.cookies)
		}
	}
}

func TestPortalFollowsTheRegionOfTheGateway(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	b.login("", portalTestKey, portalTestSecret)
	gateway.mu.Lock()
	gateway.region = "us-west-2"
	gateway.mu.Unlock()
	if rec := b.get("/portal"); rec.Code != http.StatusOK || !strings.Contains(rec.Body.String(), "app-a") {
		t.Errorf("a gateway of another region: %d to %q", rec.Code, rec.Header().Get("Location"))
	}
}

func TestLoginIsThrottled(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	for _, user := range [][2]string{{"admin", "password"}, {portalTestKey, portalTestSecret}} {
		for i := range 10 {
			if got := b.login("", user[0], "wrong"); !strings.Contains(got, "Invalid") {
				t.Fatalf("%s attempt %d: %q", user[0], i, got)
			}
		}
		if got := b.login("", user[0], user[1]); !strings.Contains(got, "Too+many") {
			t.Errorf("%s after ten failures: %q", user[0], got)
		}
	}
	if got := b.login("", "viewer", "viewer-password"); got != "/admin" {
		t.Errorf("another user is refused too: %q", got)
	}
}

func TestPortalForwardsTheClientAddress(t *testing.T) {
	gateway := newFakeS3Gateway(t)
	b, _ := newPortalBrowser(t, gateway.URL, "")
	b.login("", portalTestKey, portalTestSecret)
	req := httptest.NewRequest(http.MethodGet, "/portal", nil)
	req.Header.Set("X-Forwarded-For", "203.0.113.7")
	req.RemoteAddr = "10.0.0.9:5555"
	if rec := b.do(req); rec.Code != http.StatusOK {
		t.Fatalf("status %d", rec.Code)
	}
	if gateway.forwardedFor != "203.0.113.7, 10.0.0.9" {
		t.Errorf("X-Forwarded-For %q", gateway.forwardedFor)
	}
}

func TestPortalNeedsAuthentication(t *testing.T) {
	router := mux.NewRouter()
	newRouteTestAdminHandlers().SetupRoutes(router, false, "", "", "", "", true)
	if hasRoute(router, http.MethodGet, "/portal") {
		t.Error("/portal is served without -adminPassword")
	}
}

func TestPortalParents(t *testing.T) {
	parents := portalParents("docs//2026/a.txt")
	want := []dash.PortalFolder{{Name: "docs", Prefix: "docs/"}, {Name: "", Prefix: "docs//"}, {Name: "2026", Prefix: "docs//2026/"}}
	if !slices.Equal(parents, want) {
		t.Errorf("parents %v, want %v", parents, want)
	}
	for _, prefix := range []string{strings.Repeat("/", 1<<20), strings.Repeat(strings.Repeat("a", 500)+"/", 1000)} {
		size := 0
		for _, parent := range portalParents(prefix) {
			size += len(parent.Prefix)
		}
		if size == 0 || size > maxPortalParents*s3_constants.MaxS3ObjectKeyLength {
			t.Errorf("the links above a prefix of %d bytes hold %d bytes", len(prefix), size)
		}
	}
}
