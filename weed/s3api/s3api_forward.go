package s3api

import (
	"cmp"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gorilla/mux"
	lru "github.com/hashicorp/golang-lru/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

const (
	// forwardedHeader has what the forwarding gateway knows of the client:
	// address,TLS version,unix time,signature,external host,domain names
	forwardedHeader = "X-Seaweedfs-Forwarded"
	// misdirectedHeader is set on the answer of a gateway whose filer group does
	// not have the bucket. It has not read the body.
	misdirectedHeader = "X-Seaweedfs-Misdirected"

	// createBucketRoute is served where it arrives: only this filer group knows
	// the user, and its filer refuses a name that another group has.
	createBucketRoute = "CreateBucket"

	forwardedMaxAge      = 5 * time.Minute // with clocks that differ
	bucketOwnerMaxAge    = time.Minute     // a wrong one is corrected by its gateway
	gatewaysMaxAge       = 10 * time.Second
	gatewayFailureAge    = 10 * time.Second
	outageRetryAge       = 10 * time.Second // what was known is used when no master answers
	gatewayDialTimeout   = 3 * time.Second
	forwardLookupTimeout = 5 * time.Second
)

var errMisdirected = errors.New("the filer group of the gateway does not have the bucket")

type forwardedKey struct{}

// hostNames is how a gateway reads the host that a client signed.
type hostNames struct {
	external string // of -externalUrl
	domains  string // of -domainName
}

// hostNamesOf are the ones of the gateway that the client sent the request to:
// another filer group may have others.
func (iam *IdentityAccessManagement) hostNamesOf(r *http.Request) hostNames {
	if names, isForwarded := r.Context().Value(forwardedKey{}).(hostNames); isForwarded {
		return names
	}
	return hostNames{external: iam.externalHost, domains: iam.domain}
}

func isForwarded(r *http.Request, _ *mux.RouteMatch) bool {
	return r.Header.Get(forwardedHeader) != ""
}

func isNotForwarded(r *http.Request, match *mux.RouteMatch) bool { return !isForwarded(r, match) }

// matchForwardedHost finds the bucket in the host name as the forwarding gateway
// did. Routes are matched before acceptForwarded refuses what is not trusted.
func matchForwardedHost(r *http.Request, match *mux.RouteMatch) bool {
	parts := strings.SplitN(r.Header.Get(forwardedHeader), ",", 6)
	if len(parts) != 6 {
		return false
	}
	bucket, found := bucketFromVirtualHost(r.Host, parts[5])
	if found {
		match.Vars = map[string]string{"bucket": bucket}
	}
	return found
}

// requestForwarder sends requests for buckets of other filer groups to gateways
// of those groups. The owner checks signature and policies, as users are
// separate per group, so the request goes there as it came.
type requestForwarder struct {
	s3a       *S3ApiServer
	transport *http.Transport
	ownCert   atomic.Pointer[tls.Config]
	httpsOnly bool // [https.client] is enabled

	owners *lru.Cache[string, bucketOwner]

	mu        sync.Mutex
	gateways  map[string]gatewayList // by filer group
	failed    map[string]time.Time   // by host, when it could not be reached
	trusted   map[string]bool        // addresses of all gateways
	trustedAt time.Time

	// ask runs a request on the leading master.
	ask func(context.Context, func(context.Context, master_pb.SeaweedClient) error) error
}

type bucketOwner struct {
	filerGroup string
	at         time.Time
}

type gatewayList struct {
	near, far []*url.URL // in the data center of this gateway, and in others
	at        time.Time
}

func newRequestForwarder(s3a *S3ApiServer) *requestForwarder {
	owners, _ := lru.New[string, bucketOwner](100_000)
	f := &requestForwarder{s3a: s3a, owners: owners, gateways: make(map[string]gatewayList), failed: make(map[string]time.Time)}
	f.ask = f.askMaster
	if client := util_http.GetGlobalHttpClient(); client != nil {
		f.httpsOnly = client.GetHttpScheme() == "https"
	}
	f.transport = &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			ctx, cancel := context.WithTimeout(ctx, gatewayDialTimeout)
			defer cancel()
			return util.OutboundDialContext(ctx, network, addr)
		},
		DialTLSContext:        f.dialTLS,
		DisableCompression:    true, // the answer is passed on as it is
		MaxIdleConnsPerHost:   256,
		IdleConnTimeout:       90 * time.Second,
		ExpectContinueTimeout: 5 * time.Second,
	}
	return f
}

// SetServerTLSConfig tells which certificate this gateway shows.
func (s3a *S3ApiServer) SetServerTLSConfig(config *tls.Config) {
	if s3a.forwarder != nil && config != nil {
		s3a.forwarder.ownCert.Store(config)
	}
}

// forwardToFilerGroup sends a request for a bucket that only another filer group
// has to a gateway of that group.
func (s3a *S3ApiServer) forwardToFilerGroup(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		bucket := mux.Vars(r)["bucket"]
		if s3a.forwarder == nil || bucket == "" || s3a.mayHaveBucket(bucket) {
			next.ServeHTTP(w, r)
			return
		}
		if route := mux.CurrentRoute(r); route != nil && route.GetName() == createBucketRoute {
			next.ServeHTTP(w, r)
			return
		}
		if r.Context().Value(forwardedKey{}) != nil {
			owner, found, err := s3a.forwarder.findOwner(r.Context(), bucket)
			if err != nil {
				glog.Warningf("forwarded %s %s: %v", r.Method, r.URL.Path, err)
				s3err.WriteErrorResponse(w, r, s3err.ErrServiceUnavailable)
				return
			}
			if found && owner != s3a.option.FilerGroup {
				w.Header().Set(misdirectedHeader, "1")
				w.Header().Set("Connection", "close")        // or the other gateway sends the body to keep it open
				w.WriteHeader(http.StatusMisdirectedRequest) // an S3 error would read the body first
				return
			}
			s3a.bucketConfigCache.RemoveNegativeCache(bucket) // it may have just been made
			next.ServeHTTP(w, r)
			return
		}
		isLocal, err := s3a.forwarder.forward(w, r, bucket)
		if err != nil {
			glog.Warningf("forward %s %s: %v", r.Method, r.URL.Path, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrServiceUnavailable)
			return
		}
		if isLocal {
			s3a.bucketConfigCache.RemoveNegativeCache(bucket) // it may have just been made
			next.ServeHTTP(w, r)
		}
	})
}

// mayHaveBucket is false only if this filer group has no such bucket.
func (s3a *S3ApiServer) mayHaveBucket(bucket string) bool {
	_, errCode := s3a.getBucketConfig(bucket)
	return errCode != s3err.ErrNoSuchBucket
}

// forward answers the request unless it is for this filer group.
func (f *requestForwarder) forward(w http.ResponseWriter, r *http.Request, bucket string) (isLocal bool, err error) {
	owner, isKnown := f.owners.Get(bucket)
	if !isKnown || time.Since(owner.at) > bucketOwnerMaxAge {
		if isLocal, err = f.refreshOwner(r.Context(), bucket, &owner); err != nil && !isKnown || isLocal {
			return isLocal, err
		}
		if err != nil {
			owner.at = time.Now().Add(outageRetryAge - bucketOwnerMaxAge)
			f.owners.Add(bucket, owner)
		}
	}
	body := &forwardedBody{ReadCloser: r.Body}
	if r.Body != nil && r.Body != http.NoBody {
		r = r.WithContext(r.Context())
		r.Body = body
	}
	for attempt := 0; ; attempt++ {
		err = f.sendToGroup(w, r, body, owner.filerGroup, bucket)
		if err == nil || attempt > 0 || !errors.Is(err, errMisdirected) || body.isRead.Load() {
			return false, err
		}
		if isLocal, err = f.refreshOwner(r.Context(), bucket, &owner); err != nil || isLocal {
			return isLocal, err
		}
	}
}

// refreshOwner returns true if no other filer group has the bucket.
func (f *requestForwarder) refreshOwner(ctx context.Context, bucket string, owner *bucketOwner) (isLocal bool, err error) {
	filerGroup, found, err := f.findOwner(ctx, bucket)
	if err != nil {
		return false, err
	}
	if !found || filerGroup == f.s3a.option.FilerGroup {
		// not remembered: the bucket may be made anywhere next
		f.owners.Remove(bucket)
		return true, nil
	}
	*owner = bucketOwner{filerGroup: filerGroup, at: time.Now()}
	f.owners.Add(bucket, *owner)
	return false, nil
}

func (f *requestForwarder) findOwner(ctx context.Context, bucket string) (filerGroup string, found bool, err error) {
	err = f.ask(ctx, func(ctx context.Context, client master_pb.SeaweedClient) error {
		resp, err := client.ListBucketNames(ctx, &master_pb.ListBucketNamesRequest{Buckets: []string{bucket}})
		for _, name := range resp.GetNames() {
			filerGroup, found = name.FilerGroup, true
		}
		return err
	})
	if err != nil {
		err = fmt.Errorf("find the filer group of bucket %s: %w", bucket, err)
	}
	return
}

// askMaster asks until the leader answers. Masters of an earlier version know no
// other filer group of a bucket.
func (f *requestForwarder) askMaster(ctx context.Context, ask func(context.Context, master_pb.SeaweedClient) error) error {
	ctx, cancel := context.WithTimeout(ctx, forwardLookupTimeout)
	defer cancel()
	for {
		err := f.s3a.masterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error { return ask(ctx, client) })
		if code := status.Code(err); code == codes.OK || code == codes.Unimplemented {
			return nil
		}
		select {
		case <-ctx.Done():
			return err
		case <-time.After(200 * time.Millisecond):
		}
	}
}

func (f *requestForwarder) sendToGroup(w http.ResponseWriter, r *http.Request, body *forwardedBody, filerGroup, bucket string) error {
	gateways, err := f.gatewaysOf(r.Context(), filerGroup, bucket)
	if err != nil {
		return err
	}
	err = fmt.Errorf("no gateway of filer group %q is known", filerGroup)
	for _, gateway := range gateways {
		if err = f.send(w, r, gateway); err == nil || r.Context().Err() != nil || errors.Is(err, errMisdirected) {
			return err
		}
		f.mu.Lock()
		f.failed[gateway.Host] = time.Now()
		f.mu.Unlock()
		var opErr *net.OpError
		notSent := errors.As(err, &opErr) && opErr.Op == "dial"
		isRead := r.Method == http.MethodGet || r.Method == http.MethodHead
		if body.isRead.Load() || !notSent && !isRead {
			return fmt.Errorf("gateway %s: %w", gateway, err)
		}
		glog.V(1).Infof("forward %s %s to gateway %s: %v", r.Method, r.URL.Path, gateway, err)
	}
	return err
}

// send returns an error only while nothing was answered.
func (f *requestForwarder) send(w http.ResponseWriter, r *http.Request, gateway *url.URL) (err error) {
	proxy := httputil.ReverseProxy{
		Transport: f.transport,
		Rewrite: func(p *httputil.ProxyRequest) {
			p.Out.URL.Scheme, p.Out.URL.Host = gateway.Scheme, gateway.Host
			p.Out.URL.RawQuery = p.In.URL.RawQuery
			p.Out.Host = p.In.Host // it is signed
			for _, name := range []string{"Forwarded", "X-Forwarded-For", "X-Forwarded-Host", "X-Forwarded-Proto"} {
				if values, found := p.In.Header[name]; found {
					p.Out.Header[name] = values
				}
			}
			p.Out.Header.Set(forwardedHeader, f.describeClient(p.In))
			if p.Out.Body != nil && p.In.ContentLength != 0 {
				p.Out.Header.Set("Expect", "100-continue") // a misdirected request can go elsewhere
			}
		},
		ModifyResponse: func(resp *http.Response) error {
			if resp.Header.Get(misdirectedHeader) != "" {
				return errMisdirected
			}
			for name := range resp.Header {
				w.Header().Del(name)
			}
			return nil
		},
		ErrorHandler: func(_ http.ResponseWriter, _ *http.Request, proxyErr error) { err = proxyErr },
	}
	proxy.ServeHTTP(noContinueWriter{w}, r)
	return err
}

// noContinueWriter leaves out the 100 Continue of the next gateway. This one
// sends its own when the body is read, to clients that wait for it.
type noContinueWriter struct {
	http.ResponseWriter
}

func (w noContinueWriter) WriteHeader(code int) {
	if code != http.StatusContinue {
		w.ResponseWriter.WriteHeader(code)
	}
}

func (w noContinueWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// forwardedBody stays open for the next gateway if one can not be reached.
type forwardedBody struct {
	io.ReadCloser
	isRead atomic.Bool
}

func (b *forwardedBody) Read(p []byte) (int, error) {
	b.isRead.Store(true)
	return b.ReadCloser.Read(p)
}

func (b *forwardedBody) Close() error { return nil }

// gatewaysOf returns the gateways of a filer group, the one to try first in
// front. That is the same one for all requests of a bucket, as the filers of a
// group follow each other with a delay.
func (f *requestForwarder) gatewaysOf(ctx context.Context, filerGroup, bucket string) ([]*url.URL, error) {
	f.mu.Lock()
	list, found := f.gateways[filerGroup]
	f.mu.Unlock()
	if !found || time.Since(list.at) > gatewaysMaxAge || len(list.near)+len(list.far) == 0 {
		nodes, err := f.listGateways(ctx, &master_pb.ListClusterNodesRequest{ClientType: cluster.S3Type, FilerGroup: filerGroup})
		if err == nil {
			list = gatewayList{at: time.Now()}
			for _, node := range nodes {
				if f.httpsOnly && !node.S3Tls {
					glog.V(1).Infof("[https.client] is enabled: nothing is forwarded to gateway %s, which has no TLS", node.Address)
					continue
				}
				if node.S3Port == 0 {
					continue // of an earlier version
				}
				gateway := &url.URL{Scheme: "http", Host: util.JoinHostPort(pb.ServerAddress(node.Address).ToHost(), int(node.S3Port))}
				if node.S3Tls {
					gateway.Scheme = "https"
				}
				if node.DataCenter == f.s3a.option.DataCenter {
					list.near = append(list.near, gateway)
				} else {
					list.far = append(list.far, gateway)
				}
			}
		} else if !found {
			return nil, fmt.Errorf("list the gateways of filer group %q: %w", filerGroup, err)
		} else {
			list.at = time.Now()
		}
		f.mu.Lock()
		f.gateways[filerGroup] = list
		f.mu.Unlock()
	}

	f.mu.Lock()
	defer f.mu.Unlock()
	var gateways, failed []*url.URL
	for _, urls := range [][]*url.URL{list.near, list.far} {
		for _, gateway := range slices.SortedFunc(slices.Values(urls), func(a, b *url.URL) int {
			return cmp.Compare(util.HashStringToLong(bucket+"/"+a.Host), util.HashStringToLong(bucket+"/"+b.Host))
		}) {
			if time.Since(f.failed[gateway.Host]) < gatewayFailureAge {
				failed = append(failed, gateway)
			} else {
				gateways = append(gateways, gateway)
			}
		}
	}
	return append(gateways, failed...), nil
}

func (f *requestForwarder) listGateways(ctx context.Context, req *master_pb.ListClusterNodesRequest) (nodes []*master_pb.ListClusterNodesResponse_ClusterNode, err error) {
	err = f.ask(ctx, func(ctx context.Context, client master_pb.SeaweedClient) error {
		resp, err := client.ListClusterNodes(ctx, req)
		nodes = resp.GetClusterNodes()
		return err
	})
	return
}

// describeClient tells the next gateway who sent the request. Policies there
// depend on the address, and on whether the client used TLS.
func (f *requestForwarder) describeClient(r *http.Request) string {
	tlsVersion := 0
	if r.TLS != nil {
		tlsVersion = int(r.TLS.Version)
	}
	client := fmt.Sprintf("%s,%d,%d", r.RemoteAddr, tlsVersion, time.Now().Unix())
	var names hostNames
	if f.s3a.iam != nil {
		names = f.s3a.iam.hostNamesOf(r)
	}
	return strings.Join([]string{client, signForwarded(f.s3a.FilerSigningKey(), client, names, r), names.external, names.domains}, ",")
}

func signForwarded(key []byte, client string, names hostNames, r *http.Request) string {
	if len(key) == 0 {
		return ""
	}
	mac := hmac.New(sha256.New, key)
	fmt.Fprintf(mac, "forwarded\n%s\n%s\n%s\n%s\n%s\n%s", client, names.external, names.domains, r.Method, r.Host, r.URL.Path)
	return hex.EncodeToString(mac.Sum(nil))
}

// acceptForwarded has a request from another gateway look as it came from the
// client. Anybody can send the header, so one that cannot be trusted is refused:
// it would have a policy take the gateway for the client.
func (s3a *S3ApiServer) acceptForwarded(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		header := r.Header.Get(forwardedHeader)
		if header == "" {
			next.ServeHTTP(w, r)
			return
		}
		accepted, err := s3a.trustForwarded(r, header)
		if err != nil {
			glog.Warningf("refuse %s %s forwarded by %s: %v", r.Method, r.URL.Path, r.RemoteAddr, err)
			s3err.WriteErrorResponse(w, r, s3err.ErrAccessDenied)
			return
		}
		next.ServeHTTP(w, accepted)
	})
}

func (s3a *S3ApiServer) trustForwarded(r *http.Request, header string) (*http.Request, error) {
	if s3a.forwarder == nil {
		return nil, errors.New("this gateway has no masters")
	}
	parts := strings.SplitN(header, ",", 6)
	if len(parts) != 6 {
		return nil, errors.New("malformed")
	}
	names := hostNames{external: parts[4], domains: parts[5]}
	tlsVersion, err := strconv.ParseUint(parts[1], 10, 16)
	if err != nil {
		return nil, err
	}
	sentAt, err := strconv.ParseInt(parts[2], 10, 64)
	if err != nil {
		return nil, err
	}
	if key, previous := s3a.filerGuard.VerificationKeys(true); len(key) > 0 {
		client := strings.Join(parts[:3], ",")
		isSignedWith := func(key []byte) bool {
			return len(key) > 0 && hmac.Equal([]byte(signForwarded(key, client, names, r)), []byte(parts[3]))
		}
		if !isSignedWith(key) && !isSignedWith(previous) {
			return nil, errors.New("not signed with jwt.filer_signing.key of this gateway")
		}
		if age := time.Since(time.Unix(sentAt, 0)).Abs(); age > forwardedMaxAge {
			return nil, fmt.Errorf("signed %v ago, the clocks may differ", age)
		}
	} else if err = s3a.forwarder.checkIsGateway(r); err != nil {
		return nil, err
	}

	accepted := r.WithContext(context.WithValue(r.Context(), forwardedKey{}, names))
	accepted.Header = r.Header.Clone()
	accepted.Header.Del(forwardedHeader)
	accepted.RemoteAddr, accepted.TLS = parts[0], nil
	if tlsVersion != 0 {
		accepted.TLS = &tls.ConnectionState{Version: uint16(tlsVersion), HandshakeComplete: true}
	}
	return accepted, nil
}

// checkIsGateway is what there is without a key that the gateways share.
func (f *requestForwarder) checkIsGateway(r *http.Request) error {
	host, _, err := net.SplitHostPort(r.RemoteAddr)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil {
		return fmt.Errorf("unknown address %s", host)
	}
	f.mu.Lock()
	isTrusted, age := f.trusted[ip.String()], time.Since(f.trustedAt)
	f.mu.Unlock()
	if isTrusted && age < time.Minute {
		return nil
	}
	if isTrusted || age > time.Second {
		nodes, err := f.listGateways(r.Context(), &master_pb.ListClusterNodesRequest{ClientType: cluster.S3Type, AllFilerGroups: true})
		if err != nil && isTrusted {
			f.mu.Lock()
			f.trustedAt = time.Now()
			f.mu.Unlock()
			return nil
		}
		if err != nil {
			return fmt.Errorf("list the gateways: %w", err)
		}
		trusted := make(map[string]bool)
		for _, node := range nodes {
			ips, err := net.DefaultResolver.LookupIPAddr(r.Context(), strings.Trim(pb.ServerAddress(node.Address).ToHost(), "[]"))
			if err != nil {
				glog.V(1).Infof("resolve gateway %s: %v", node.Address, err)
			}
			for _, ip := range ips {
				trusted[ip.IP.String()] = true
			}
		}
		f.mu.Lock()
		f.trusted, f.trustedAt = trusted, time.Now()
		f.mu.Unlock()
		isTrusted = trusted[ip.String()]
	}
	if !isTrusted {
		return errors.New("it is not the address of a gateway that the masters know; gateways that share jwt.filer_signing.key do not need to be")
	}
	return nil
}

// dialTLS accepts a certificate for the address, or the one that this gateway
// shows itself: gateways often share one for the name that clients use.
func (f *requestForwarder) dialTLS(ctx context.Context, network, addr string) (net.Conn, error) {
	host, _, err := net.SplitHostPort(addr)
	if err != nil {
		return nil, err
	}
	config := &tls.Config{}
	if client := util_http.GetGlobalHttpClient(); client != nil && client.TLSConfig() != nil {
		config = client.TLSConfig().Clone() // [https.client] of security.toml
	}
	config.ServerName = host
	if !config.InsecureSkipVerify {
		config.InsecureSkipVerify = true // verified here instead
		config.VerifyConnection = func(state tls.ConnectionState) error {
			return f.verifyGateway(state, config.RootCAs, host)
		}
	}
	conn, err := f.transport.DialContext(ctx, network, addr)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(ctx, gatewayDialTimeout)
	defer cancel()
	tlsConn := tls.Client(conn, config)
	if err = tlsConn.HandshakeContext(ctx); err != nil {
		conn.Close()
		return nil, &net.OpError{Op: "dial", Net: network, Err: fmt.Errorf("TLS with gateway %s: %w", addr, err)}
	}
	return tlsConn, nil
}

func (f *requestForwarder) verifyGateway(state tls.ConnectionState, roots *x509.CertPool, host string) error {
	if len(state.PeerCertificates) == 0 {
		return errors.New("no certificate")
	}
	leaf := state.PeerCertificates[0]
	if server := f.ownCert.Load(); server != nil && server.GetCertificate != nil {
		if own, err := server.GetCertificate(&tls.ClientHelloInfo{}); err == nil && len(own.Certificate) > 0 && string(own.Certificate[0]) == string(leaf.Raw) {
			return nil
		}
	}
	intermediates := x509.NewCertPool()
	for _, cert := range state.PeerCertificates[1:] {
		intermediates.AddCert(cert)
	}
	_, err := leaf.Verify(x509.VerifyOptions{DNSName: host, Roots: roots, Intermediates: intermediates})
	return err
}
