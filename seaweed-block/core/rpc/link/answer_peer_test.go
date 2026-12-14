package link_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	_ "google.golang.org/grpc/balancer/roundrobin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
)

type heldHealthAnswer struct {
	grpc_health_v1.UnimplementedHealthServer
	entered chan struct{}
	release chan struct{}
}

func (server *heldHealthAnswer) Check(ctx context.Context, _ *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	close(server.entered)
	select {
	case <-server.release:
		return nil, status.Error(codes.Unavailable, "received request, lost answer")
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// The signal follows the observed credentials' return, so the failing
// peer's typed fact is installed before the held RPC is released.
type signaledHandshake struct {
	credentials.TransportCredentials
	failed chan struct{}
	once   *sync.Once
}

func (c *signaledHandshake) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	conn, info, err := c.TransportCredentials.ClientHandshake(ctx, authority, raw)
	if err != nil {
		c.once.Do(func() { close(c.failed) })
	}
	return conn, info, err
}
func (c *signaledHandshake) Clone() credentials.TransportCredentials {
	return &signaledHandshake{c.TransportCredentials.Clone(), c.failed, c.once}
}

func TestSentRPCDoesNotBorrowAnotherPeersCertificateFailure(t *testing.T) {
	trusted := authtest.NewCA(t, "trusted-peer")
	untrusted := authtest.NewCA(t, "untrusted-peer")
	service := &heldHealthAnswer{entered: make(chan struct{}), release: make(chan struct{})}
	serve := func(ca *authtest.CA) string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cert := ca.Issue(t, "localhost", time.Now().Add(time.Hour))
		server := link.NewServer(link.ServerConfig{}, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert.TLS}, MinVersion: tls.VersionTLS12})))
		grpc_health_v1.RegisterHealthServer(server, service)
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		return listener.Addr().String()
	}
	good, bad := serve(trusted), serve(untrusted)
	pool := x509.NewCertPool()
	pool.AddCert(trusted.Cert)
	observed, evidence := answer.ObserveCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost", MinVersion: tls.VersionTLS12}))
	failed := make(chan struct{})
	creds := &signaledHandshake{observed, failed, &sync.Once{}}
	addresses := manual.NewBuilderWithScheme("answer-peer")
	addresses.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: good}}})
	conn, err := link.DialWith("answer-peer:///service", grpc.WithResolvers(addresses), grpc.WithTransportCredentials(creds), grpc.WithChainUnaryInterceptor(evidence.UnaryInterceptor), grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		done <- err
	}()
	select {
	case <-service.entered:
	case <-ctx.Done():
		t.Fatal("RPC never reached the trusted peer", ctx.Err())
	}
	addresses.UpdateState(resolver.State{Addresses: []resolver.Address{{Addr: good}, {Addr: bad}}})
	select {
	case <-failed:
	case <-ctx.Done():
		t.Fatal("untrusted peer did not fail its handshake", ctx.Err())
	}
	close(service.release)
	err = <-done
	got, check := answer.PolicyOf(err, answer.Chunk)
	if check != nil || got.Code != "outcome_unknown" || got.Retry != answer.Recover || got.Exit != 3 {
		t.Fatalf("sent RPC borrowed another peer's TLS failure: policy=%+v check=%v error=%v", got, check, err)
	}
}

func TestUnsentRPCWithMixedPeerFailuresIsRetryable(t *testing.T) {
	trusted := authtest.NewCA(t, "peer-trust")
	untrusted := authtest.NewCA(t, "bad-peer")
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cert := untrusted.Issue(t, "localhost", time.Now().Add(time.Hour))
	server := link.NewServer(link.ServerConfig{}, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert.TLS}})))
	grpc_health_v1.RegisterHealthServer(server, &heldHealthAnswer{})
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	badNetwork := closed.Addr().String()
	closed.Close()
	pool := x509.NewCertPool()
	pool.AddCert(trusted.Cert)
	observed, evidence := answer.ObserveCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost"}))
	certFailed := make(chan struct{})
	creds := &signaledHandshake{observed, certFailed, &sync.Once{}}
	addresses := manual.NewBuilderWithScheme("answer-mixed-peer")
	addresses.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: listener.Addr().String()}, {Addr: badNetwork}}})
	var networkAttempts atomic.Int32
	conn, err := link.DialWith("answer-mixed-peer:///service", grpc.WithResolvers(addresses), grpc.WithTransportCredentials(creds), grpc.WithChainUnaryInterceptor(evidence.UnaryInterceptor), grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
		if addr == badNetwork {
			networkAttempts.Add(1)
		}
		return (&net.Dialer{}).DialContext(ctx, "tcp", addr)
	}))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	select {
	case <-certFailed:
	default:
		t.Fatal("certificate peer was not attempted")
	}
	if networkAttempts.Load() == 0 {
		t.Fatal("network peer was not attempted")
	}
	got, check := answer.PolicyOf(err, answer.Chunk)
	if check != nil || got.Code != "remote_unavailable" || !got.Retryable || got.Exit != 75 || got.Retry != answer.Resend {
		t.Fatalf("mixed attempts became terminal: %+v check=%v error=%v", got, check, err)
	}
	if !strings.Contains(err.Error(), listener.Addr().String()) || !strings.Contains(err.Error(), badNetwork) {
		t.Fatalf("mixed answer lost peer causes: %v", err)
	}
}

type boundedPeerHandshake struct {
	credentials.TransportCredentials
	peer string
}

func (c *boundedPeerHandshake) Clone() credentials.TransportCredentials {
	return &boundedPeerHandshake{c.TransportCredentials.Clone(), c.peer}
}
func (c *boundedPeerHandshake) ClientHandshake(ctx context.Context, authority string, raw net.Conn) (net.Conn, credentials.AuthInfo, error) {
	if raw.RemoteAddr().String() == c.peer {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 100*time.Millisecond)
		defer cancel()
	}
	return c.TransportCredentials.ClientHandshake(ctx, authority, raw)
}

func TestRPCPeerCertificateFailureDoesNotHideHandshakeTimeout(t *testing.T) {
	trusted := authtest.NewCA(t, "timeout-trust")
	wrong := authtest.NewCA(t, "timeout-bad-peer")
	bad, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	cert := wrong.Issue(t, "localhost", time.Now().Add(time.Hour))
	server := link.NewServer(link.ServerConfig{}, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert.TLS}})))
	go func() { _ = server.Serve(bad) }()
	t.Cleanup(server.Stop)
	silent, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	stopped := make(chan struct{})
	var workers sync.WaitGroup
	workers.Add(1)
	go func() {
		defer workers.Done()
		for {
			conn, err := silent.Accept()
			if err != nil {
				return
			}
			workers.Add(1)
			go func() { defer workers.Done(); defer conn.Close(); <-stopped }()
		}
	}()
	t.Cleanup(func() { silent.Close(); close(stopped); workers.Wait() })
	pool := x509.NewCertPool()
	pool.AddCert(trusted.Cert)
	raw := &boundedPeerHandshake{credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost"}), silent.Addr().String()}
	creds, evidence := answer.ObserveCredentials(raw)
	addresses := manual.NewBuilderWithScheme("answer-timeout-peer")
	addresses.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: bad.Addr().String()}, {Addr: silent.Addr().String()}}})
	conn, err := link.DialWith("answer-timeout-peer:///service", grpc.WithResolvers(addresses), grpc.WithTransportCredentials(creds), grpc.WithChainUnaryInterceptor(evidence.UnaryInterceptor))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	got, check := answer.PolicyOf(err, answer.Chunk)
	if check != nil || got.Code != "remote_unavailable" || !got.Retryable || got.Exit != 75 {
		t.Fatalf("mixed timeout: %+v check=%v error=%v", got, check, err)
	}
	if !strings.Contains(err.Error(), bad.Addr().String()) || !strings.Contains(err.Error(), silent.Addr().String()) {
		t.Fatalf("missing peer causes: %v", err)
	}
}

func TestRPCSucceedsOnGoodPeerAfterBadCertificate(t *testing.T) {
	trusted := authtest.NewCA(t, "good-peer")
	wrong := authtest.NewCA(t, "bad-peer")
	serve := func(ca *authtest.CA) string {
		l, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		cert := ca.Issue(t, "localhost", time.Now().Add(time.Hour))
		server := link.NewServer(link.ServerConfig{}, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{cert.TLS}})))
		grpc_health_v1.RegisterHealthServer(server, health.NewServer())
		go func() { _ = server.Serve(l) }()
		t.Cleanup(server.Stop)
		return l.Addr().String()
	}
	bad, good := serve(wrong), serve(trusted)
	pool := x509.NewCertPool()
	pool.AddCert(trusted.Cert)
	observed, evidence := answer.ObserveCredentials(credentials.NewTLS(&tls.Config{RootCAs: pool, ServerName: "localhost"}))
	failed := make(chan struct{})
	creds := &signaledHandshake{observed, failed, &sync.Once{}}
	addresses := manual.NewBuilderWithScheme("answer-good-peer")
	addresses.InitialState(resolver.State{Addresses: []resolver.Address{{Addr: bad}, {Addr: good}}})
	conn, err := link.DialWith("answer-good-peer:///service", grpc.WithResolvers(addresses), grpc.WithTransportCredentials(creds), grpc.WithChainUnaryInterceptor(evidence.UnaryInterceptor))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err != nil || resp.GetStatus() != grpc_health_v1.HealthCheckResponse_SERVING {
		t.Fatalf("good peer failed: %v %v", resp, err)
	}
	select {
	case <-failed:
	default:
		t.Fatal("bad peer was not attempted first")
	}
}
