package link_test

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/health"
	"google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"
)

func TestCallerDeadlineBeforeSendKeepsItsCause(t *testing.T) {
	conn, err := link.Dial("127.0.0.1:1")
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	for _, custom := range []bool{false, true} {
		cause := error(context.DeadlineExceeded)
		if custom {
			cause = errors.New("caller-owned deadline")
		}
		ctx, cancel := context.WithDeadlineCause(context.Background(), time.Now().Add(-time.Second), cause)
		_, err := grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
		cancel()
		got, check := answer.PolicyOf(err, answer.Chunk)
		if check != nil || got.Code != "deadline_exceeded" || got.Exit != 1 || !errors.Is(err, cause) {
			t.Fatalf("custom=%t policy=%+v check=%v error=%v", custom, got, check, err)
		}
	}
}

func TestObservedTLSForwardsPerCallAuthorityValidation(t *testing.T) {
	ca := authtest.NewCA(t, "authority")
	leaf := ca.Issue(t, "master", time.Now().Add(time.Hour))
	server := grpc.NewServer(grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{leaf.TLS}})))
	var received atomic.Int64
	grpc_health_v1.RegisterHealthServer(server, &authorityHealth{received: &received})
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	dir := t.TempDir()
	cert, key := ca.Issue(t, "operator", time.Now().Add(time.Hour)).WriteFiles(t, dir, "operator")
	option, err := link.ClientCredentials(link.TLSFiles{Cert: cert, Key: key, CA: ca.WriteCA(t, dir)}, "")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := link.DialMaster(listener.Addr().String(), option)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	client := grpc_health_v1.NewHealthClient(conn)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{}); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		authority string
		wantOK    bool
	}{
		{"localhost", true}, {"mismatch.invalid", false}, {"127.0.0.1", true},
	} {
		t.Run(row.authority, func(t *testing.T) {
			before := received.Load()
			_, err := client.Check(ctx, &grpc_health_v1.HealthCheckRequest{}, grpc.CallAuthority(row.authority))
			if (err == nil) != row.wantOK {
				t.Fatalf("authority=%s err=%v wantOK=%t", row.authority, err, row.wantOK)
			}
			want := before
			if row.wantOK {
				want++
			}
			if got := received.Load(); got != want {
				t.Fatalf("server receipts=%d want=%d", got, want)
			}
		})
	}
}

type authorityHealth struct {
	grpc_health_v1.UnimplementedHealthServer
	received *atomic.Int64
}

func (s *authorityHealth) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	s.received.Add(1)
	return &grpc_health_v1.HealthCheckResponse{}, nil
}

func TestLocalCredentialsFailBeforeDialWithTypedPolicy(t *testing.T) {
	ca := authtest.NewCA(t, "local")
	dir := t.TempDir()
	cert, key := ca.Issue(t, "operator", time.Now().Add(time.Hour)).WriteFiles(t, dir, "valid")
	expired := ca.Issue(t, "expired", time.Now().Add(-time.Minute))
	expiredCert, expiredKey := expired.WriteFiles(t, dir, "expired")
	caPath := ca.WriteCA(t, dir)
	badCA := filepath.Join(dir, "bad-ca.pem")
	if err := os.WriteFile(badCA, []byte("not PEM"), 0o600); err != nil {
		t.Fatal(err)
	}
	expiredCA := filepath.Join(dir, "expired-ca.pem")
	if err := os.WriteFile(expiredCA, expired.CertPEM, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct {
		name  string
		files link.TLSFiles
	}{
		{"missing", link.TLSFiles{Cert: filepath.Join(dir, "missing"), Key: key, CA: caPath}},
		{"parse", link.TLSFiles{Cert: cert, Key: key, CA: badCA}},
		{"own-expiry", link.TLSFiles{Cert: expiredCert, Key: expiredKey, CA: caPath}},
		{"ca-expiry", link.TLSFiles{Cert: cert, Key: key, CA: expiredCA}},
	} {
		t.Run(row.name, func(t *testing.T) {
			option, err := link.ClientCredentials(row.files, "localhost")
			if err == nil || option != nil {
				t.Fatalf("invalid local credentials accepted: %v", err)
			}
			got, check := answer.PolicyOf(err)
			if check != nil || got.Code != "bad_request" || got.Retryable || got.Retry != answer.Never || got.Exit != 78 {
				t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
			}
		})
	}
}

func TestLinkPreservesUnsentFailureEvidence(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := listener.Addr().String()
	listener.Close()
	conn, err := link.Dial(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		t.Fatal("closed listener answered")
	}
	got, check := answer.PolicyOf(err)
	if check != nil || got.Code != "remote_unavailable" || got.Exit != 75 || got.Retry != answer.Resend {
		t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
	}
	stream, err := grpc_health_v1.NewHealthClient(conn).Watch(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		_, err = stream.Recv()
	}
	if err == nil {
		t.Fatal("closed listener answered stream")
	}
	got, check = answer.PolicyOf(err)
	if check != nil || got.Code != "remote_unavailable" || got.Retry != answer.Resend {
		t.Fatalf("stream policy=%+v check=%v error=%v", got, check, err)
	}
}

type lostHealthAnswer struct {
	grpc_health_v1.UnimplementedHealthServer
	calls atomic.Int64
}

type typedHealthAnswer struct {
	grpc_health_v1.UnimplementedHealthServer
	code codes.Code
}

func (server *typedHealthAnswer) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	return nil, status.Error(server.code, "typed server answer")
}

func TestGRPCServerAnswerPolicyRows(t *testing.T) {
	for _, row := range []struct {
		status codes.Code
		code   string
		retry  bool
		rule   answer.RetryRule
		exit   int
	}{
		{codes.InvalidArgument, "bad_request", false, answer.Never, 2},
		{codes.FailedPrecondition, "not_admitted", false, answer.Never, 1},
		{codes.NotFound, "not_found", false, answer.Never, 1},
		{codes.AlreadyExists, "target_exists", false, answer.Never, 1},
		{codes.PermissionDenied, "not_authorized", false, answer.Never, 5},
		{codes.Unauthenticated, "not_authorized", false, answer.Never, 5},
		{codes.Unimplemented, "unsupported", false, answer.Never, 1},
		{codes.DataLoss, "readout_unproven", false, answer.Never, 4},
		{codes.Internal, "outcome_unknown", true, answer.Recover, 3},
		{codes.Unknown, "outcome_unknown", true, answer.Recover, 3},
		{codes.Aborted, "outcome_unknown", true, answer.Recover, 3},
		{codes.OutOfRange, "outcome_unknown", true, answer.Recover, 3},
		{codes.ResourceExhausted, "outcome_unknown", true, answer.Recover, 3},
		{codes.Unavailable, "outcome_unknown", true, answer.Recover, 3},
		{codes.DeadlineExceeded, "outcome_unknown", true, answer.Recover, 3},
		{codes.Canceled, "outcome_unknown", true, answer.Recover, 3},
	} {
		t.Run(row.status.String(), func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			server := link.NewServer(link.ServerConfig{})
			grpc_health_v1.RegisterHealthServer(server, &typedHealthAnswer{code: row.status})
			go func() { _ = server.Serve(listener) }()
			t.Cleanup(server.Stop)
			conn, err := link.Dial(listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
			got, check := answer.PolicyOf(err)
			if check != nil || got.Code != row.code || got.Retryable != row.retry || got.Retry != row.rule || got.Exit != row.exit {
				t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
			}
		})
	}
}

func (server *lostHealthAnswer) Check(context.Context, *grpc_health_v1.HealthCheckRequest) (*grpc_health_v1.HealthCheckResponse, error) {
	server.calls.Add(1)
	return nil, status.Error(codes.Unavailable, "answer unavailable after applying request")
}

func TestLinkNeverTurnsASentRequestIntoSafeResend(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	service := &lostHealthAnswer{}
	server := link.NewServer(link.ServerConfig{})
	grpc_health_v1.RegisterHealthServer(server, service)
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	conn, err := link.Dial(listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	got, check := answer.PolicyOf(err)
	if service.calls.Load() != 1 || check != nil || got.Code != "outcome_unknown" || got.Retry != answer.Recover || got.Exit != 3 {
		t.Fatalf("calls=%d policy=%+v check=%v error=%v", service.calls.Load(), got, check, err)
	}
	if got := status.Convert(err).Message(); got != "answer unavailable after applying request" {
		t.Fatalf("transport annotation changed the server's status message: %q", got)
	}
}

func TestLinkKeepsCertificateFailureInsteadOfOpaqueUnavailable(t *testing.T) {
	ca := authtest.NewCA(t, "trusted")
	wrong := authtest.NewCA(t, "untrusted")
	dir := t.TempDir()
	serverCert, serverKey := ca.Issue(t, "blockmaster", time.Now().Add(time.Hour)).WriteFiles(t, dir, "server")
	clientCert, clientKey := ca.Issue(t, "operator", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	serverOption, err := link.ServerCredentials(link.TLSFiles{Cert: serverCert, Key: serverKey, CA: ca.WriteCA(t, dir)})
	if err != nil {
		t.Fatal(err)
	}
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	// This control needs a definite certificate alert before any HTTP/2
	// write. TLS1.3's post-write alert has its own dedicated protocol control.
	pair, err := tls.LoadX509KeyPair(serverCert, serverKey)
	if err != nil {
		t.Fatal(err)
	}
	clientCAs := x509.NewCertPool()
	clientCAs.AddCert(ca.Cert)
	server := link.NewServer(link.ServerConfig{}, serverOption, grpc.Creds(credentials.NewTLS(&tls.Config{Certificates: []tls.Certificate{pair}, ClientAuth: tls.RequireAndVerifyClientCert, ClientCAs: clientCAs, MaxVersion: tls.VersionTLS12})))
	grpc_health_v1.RegisterHealthServer(server, health.NewServer())
	go func() { _ = server.Serve(listener) }()
	t.Cleanup(server.Stop)
	option, err := link.ClientCredentials(link.TLSFiles{Cert: clientCert, Key: clientKey, CA: wrong.WriteCA(t, t.TempDir())}, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	conn, err := link.DialMaster(listener.Addr().String(), option)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		t.Fatal("untrusted server accepted")
	}
	got, check := answer.PolicyOf(err)
	if check != nil || got.Code != "not_authorized" || got.Retryable || got.Retry != answer.Never || got.Cure != "fix the trusted CA before retrying" {
		t.Fatalf("policy=%+v check=%v error=%v", got, check, err)
	}
	closed, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	closedAddr := closed.Addr().String()
	closed.Close()
	// Dial options are reusable. A certificate failure on the first channel
	// is not evidence of a certificate failure on this refused TCP dial.
	refused, err := link.DialMaster(closedAddr, option)
	if err != nil {
		t.Fatal(err)
	}
	defer refused.Close()
	refusedCtx, refusedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer refusedCancel()
	_, err = grpc_health_v1.NewHealthClient(refused).Check(refusedCtx, &grpc_health_v1.HealthCheckRequest{})
	got, check = answer.PolicyOf(err)
	if check != nil || got.Code != "remote_unavailable" || !got.Retryable || got.Exit != 75 {
		t.Fatalf("stale credential evidence crossed channels: policy=%+v check=%v error=%v", got, check, err)
	}
	badCert, badKey := wrong.Issue(t, "untrusted-client", time.Now().Add(time.Hour)).WriteFiles(t, dir, "bad-client")
	option, err = link.ClientCredentials(link.TLSFiles{Cert: badCert, Key: badKey, CA: ca.WriteCA(t, t.TempDir())}, "localhost")
	if err != nil {
		t.Fatal(err)
	}
	badConn, err := link.DialMaster(listener.Addr().String(), option)
	if err != nil {
		t.Fatal(err)
	}
	defer badConn.Close()
	badCtx, badCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer badCancel()
	_, err = grpc_health_v1.NewHealthClient(badConn).Check(badCtx, &grpc_health_v1.HealthCheckRequest{})
	if err == nil {
		t.Fatal("server accepted untrusted client certificate")
	}
	got, check = answer.PolicyOf(err)
	if check != nil || got.Code != "not_authorized" || got.Retryable || got.Retry != answer.Never || got.Cure != "fix the client certificate, its key and the peer's certificate policy before retrying" {
		t.Fatalf("untrusted client policy=%+v check=%v error=%v", got, check, err)
	}
	server.Stop()
	// The channel still remembers its earlier TLS error, but this call
	// encounters a stopped TCP listener. No fresh certificate rejection
	// belongs to this call; a cached peer diagnostic cannot supply one.
	stoppedCtx, stoppedCancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer stoppedCancel()
	_, err = grpc_health_v1.NewHealthClient(conn).Check(stoppedCtx, &grpc_health_v1.HealthCheckRequest{})
	got, check = answer.PolicyOf(err)
	if check != nil || got.Code != "remote_unavailable" || !got.Retryable {
		t.Fatalf("stale TLS evidence crossed attempts: policy=%+v check=%v error=%v", got, check, err)
	}
}

// The approved no-probe fallback must not turn a restart/drop into a
// terminal TLS diagnosis. Neither peer accepts an RPC request stream.
func TestPlaintextPrefaceFailureKeepsUnsentRetryAndTLSHint(t *testing.T) {
	for _, secure := range []bool{false, true} {
		t.Run(fmt.Sprint(secure), func(t *testing.T) {
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			if secure {
				ca := authtest.NewCA(t, "plaintext-test")
				dir := t.TempDir()
				cert, key := ca.Issue(t, "master", time.Now().Add(time.Hour)).WriteFiles(t, dir, "server")
				option, err := link.ServerCredentials(link.TLSFiles{Cert: cert, Key: key, CA: ca.WriteCA(t, dir)})
				if err != nil {
					t.Fatal(err)
				}
				server := link.NewServer(link.ServerConfig{}, option)
				grpc_health_v1.RegisterHealthServer(server, health.NewServer())
				go server.Serve(listener)
				t.Cleanup(server.Stop)
			} else {
				done := make(chan struct{})
				go func() {
					defer close(done)
					for {
						conn, err := listener.Accept()
						if err != nil {
							return
						}
						conn.SetDeadline(time.Now().Add(5 * time.Second))
						io.ReadFull(conn, make([]byte, 24)) // HTTP/2 connection preface, not an RPC
						conn.Close()
					}
				}()
				t.Cleanup(func() { listener.Close(); <-done })
			}
			conn, err := link.Dial(listener.Addr().String())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			_, err = grpc_health_v1.NewHealthClient(conn).Check(ctx, &grpc_health_v1.HealthCheckRequest{})
			policy, check := answer.PolicyOf(err, answer.Workspace)
			if err == nil || check != nil || policy.Code != "remote_unavailable" || policy.Exit != 75 || !policy.Retryable || policy.Retry != answer.Resend || !strings.Contains(policy.Cure, "plaintext") || !strings.Contains(policy.Cure, "TLS") {
				t.Fatalf("TLS=%t policy=%+v check=%v error=%v", secure, policy, check, err)
			}
		})
	}
}
