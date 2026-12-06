package answer_test

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"errors"
	"io"
	"math/big"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestProducedFailurePolicyTable(t *testing.T) {
	for _, row := range []struct {
		name          string
		produce       func(*testing.T) error
		kind          answer.Kind
		unsentCode    string
		unsentRetry   bool
		unsentExit    int
		possibleCode  string
		possibleRetry bool
		possibleExit  int
	}{
		{"read-timeout", readTimeout, answer.Timeout, "remote_unavailable", true, 75, "outcome_unknown", true, 3},
		{"dns", failedDNS, answer.DNS, "remote_unavailable", true, 75, "outcome_unknown", true, 3},
		{"reset-after-request", resetConnection, answer.Connection, "remote_unavailable", true, 75, "outcome_unknown", true, 3},
		{"canceled", canceledCall, answer.Canceled, "canceled", false, 1, "outcome_unknown", true, 3},
		{"eof", func(*testing.T) error { _, err := io.ReadFull(bytes.NewReader(nil), make([]byte, 1)); return err }, answer.Connection, "remote_unavailable", true, 75, "outcome_unknown", true, 3},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := row.produce(t)
			if err == nil {
				t.Fatal("fixture did not produce a failure")
			}
			kind, ok := answer.ErrorKind(err)
			if !ok || kind != row.kind {
				t.Fatalf("error kind %q, listed=%t: %T: %v", kind, ok, err, err)
			}
			for _, want := range []struct {
				phase answer.Phase
				code  string
				retry bool
				exit  int
			}{
				{answer.Unsent, row.unsentCode, row.unsentRetry, row.unsentExit},
				{answer.PossiblyAdmitted, row.possibleCode, row.possibleRetry, row.possibleExit},
			} {
				got, err := answer.Lookup(want.phase, kind)
				if err != nil {
					t.Fatal(err)
				}
				if got.Code != want.code || got.Retryable != want.retry || got.Exit != want.exit || got.Cure == "" {
					t.Fatalf("%s: %+v", want.phase, got)
				}
				if want.phase == answer.PossiblyAdmitted && got.Retry != answer.Recover {
					t.Fatalf("possibly admitted must recover: %+v", got)
				}
			}
		})
	}
}

func failedDNS(t *testing.T) error {
	t.Helper()
	server, err := net.ListenPacket("udp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		buf := make([]byte, 512)
		for {
			n, addr, err := server.ReadFrom(buf)
			if err != nil {
				return
			}
			if n < 12 {
				continue
			}
			buf[2], buf[3] = 0x81, 0x83 // response, recursion available, NXDOMAIN
			for i := 6; i < 12; i++ {
				buf[i] = 0
			}
			_, _ = server.WriteTo(buf[:n], addr)
		}
	}()
	defer func() { server.Close(); <-done }()
	resolver := &net.Resolver{PreferGo: true, Dial: func(ctx context.Context, _, _ string) (net.Conn, error) {
		return (&net.Dialer{}).DialContext(ctx, "udp", server.LocalAddr().String())
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, err = resolver.LookupHost(ctx, "missing.test.")
	return err
}

func resetConnection(t *testing.T) error {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan error, 1)
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		_, err = io.ReadFull(conn, make([]byte, 1))
		if err == nil {
			err = conn.(*net.TCPConn).SetLinger(0)
		}
		done <- err
	}()
	conn, err := net.DialTimeout("tcp", listener.Addr().String(), 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	if _, err := conn.Write([]byte{1}); err != nil {
		t.Fatal(err)
	}
	_, err = conn.Read(make([]byte, 1))
	if serverErr := <-done; serverErr != nil {
		t.Fatal(serverErr)
	}
	return err
}

func canceledCall(t *testing.T) error {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	<-ctx.Done()
	return ctx.Err()
}

func readTimeout(t *testing.T) error {
	t.Helper()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	a.SetReadDeadline(time.Now().Add(-time.Second))
	_, err := a.Read(make([]byte, 1))
	return err
}

func TestUnlistedFailureFailsTheTableCheck(t *testing.T) {
	if kind, listed := answer.ErrorKind(errors.New("new failure without a policy")); listed {
		t.Fatalf("unknown error silently became %q", kind)
	}
	if _, err := answer.Lookup(answer.Unsent, answer.Kind{Name: "future-kind"}); err == nil {
		t.Fatal("unlisted kind accepted")
	}
	if _, err := answer.Lookup(answer.Phase("unknown-phase"), answer.Connection); err == nil {
		t.Fatal("unlisted phase accepted")
	}
}

func TestTLS13CertificateRejectionAfterWriteIsTerminal(t *testing.T) {
	cert := serverCertificate(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13,
		Certificates: []tls.Certificate{cert}, ClientAuth: tls.RequireAnyClientCert,
	})
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan error, 1)
	release := make(chan struct{})
	stopped := make(chan struct{})
	t.Cleanup(func() { close(release); listener.Close(); <-stopped })
	go func() {
		defer close(stopped)
		conn, err := listener.Accept()
		if err != nil {
			done <- err
			return
		}
		defer conn.Close()
		conn.SetDeadline(time.Now().Add(5 * time.Second))
		done <- conn.(*tls.Conn).Handshake()
		// Keep TCP open until the client consumes the TLS alert. Closing
		// immediately can replace the alert with an unrelated TCP reset.
		<-release
	}()
	pool := x509.NewCertPool()
	pool.AddCert(cert.Leaf)
	conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", listener.Addr().String(), &tls.Config{
		MinVersion: tls.VersionTLS13, MaxVersion: tls.VersionTLS13, RootCAs: pool,
	})
	if err != nil {
		t.Fatalf("client handshake must finish before the late alert: %v", err)
	}
	defer conn.Close()
	conn.SetDeadline(time.Now().Add(5 * time.Second))
	if n, err := conn.Write([]byte("request")); err != nil || n != 7 {
		t.Fatalf("write: %d %v", n, err)
	}
	_, err = conn.Read(make([]byte, 1))
	if err == nil {
		t.Fatal("server accepted missing client certificate")
	}
	if serverErr := <-done; serverErr == nil {
		t.Fatal("server handshake accepted missing client certificate")
	}
	kind, ok := answer.ErrorKind(err)
	if !ok {
		t.Fatalf("unlisted post-write certificate alert: %T: %v", err, err)
	}
	got, err := answer.Lookup(answer.PossiblyAdmitted, kind)
	if err != nil {
		t.Fatal(err)
	}
	if got.Code != "not_authorized" || got.Retryable || got.Retry != answer.Never || got.Exit != 5 {
		t.Fatalf("certificate rejection after write: %+v", got)
	}
}

func serverCertificate(t *testing.T, from, until time.Time) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), Subject: pkix.Name{CommonName: "local test server"},
		NotBefore: from, NotAfter: until, IPAddresses: []net.IP{net.ParseIP("127.0.0.1")},
		KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		BasicConstraintsValid: true}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

func TestProducedTLSValidationPolicies(t *testing.T) {
	now := time.Now()
	for _, row := range []struct {
		name        string
		from, until time.Time
		trust       bool
		serverName  string
		kind        answer.Kind
		cure        string
	}{
		{"unknown-authority", now.Add(-time.Hour), now.Add(time.Hour), false, "", answer.Trust, "fix the trusted CA before retrying"},
		{"name-mismatch", now.Add(-time.Hour), now.Add(time.Hour), true, "wrong.invalid", answer.Name, "fix the peer address or its certificate names before retrying"},
		{"expired", now.Add(-2 * time.Hour), now.Add(-time.Hour), true, "", answer.Certificate, "fix the client certificate, its key and the peer's certificate policy before retrying"},
		{"not-yet-valid", now.Add(time.Hour), now.Add(2 * time.Hour), true, "", answer.Certificate, "fix the client certificate, its key and the peer's certificate policy before retrying"},
	} {
		t.Run(row.name, func(t *testing.T) {
			cert := serverCertificate(t, row.from, row.until)
			listener, err := tls.Listen("tcp", "127.0.0.1:0", &tls.Config{Certificates: []tls.Certificate{cert}, MinVersion: tls.VersionTLS12})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			done := make(chan struct{})
			go func() {
				defer close(done)
				conn, err := listener.Accept()
				if err != nil {
					return
				}
				defer conn.Close()
				conn.SetDeadline(time.Now().Add(5 * time.Second))
				_ = conn.(*tls.Conn).Handshake()
			}()
			pool := x509.NewCertPool()
			if row.trust {
				pool.AddCert(cert.Leaf)
			}
			conn, err := tls.DialWithDialer(&net.Dialer{Timeout: 5 * time.Second}, "tcp", listener.Addr().String(), &tls.Config{RootCAs: pool, ServerName: row.serverName, MinVersion: tls.VersionTLS12})
			if conn != nil {
				conn.Close()
			}
			if err == nil {
				t.Fatal("invalid server certificate accepted")
			}
			<-done
			kind, listed := answer.ErrorKind(err)
			if !listed || kind != row.kind {
				t.Fatalf("kind=%q listed=%t: %T: %v", kind, listed, err, err)
			}
			for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
				got, err := answer.Lookup(phase, kind)
				if err != nil {
					t.Fatal(err)
				}
				if got.Code != "not_authorized" || got.Retryable || got.Exit != 5 || got.Retry != answer.Never || got.Cure != row.cure {
					t.Fatalf("%s: %+v", phase, got)
				}
			}
		})
	}
}

func TestRefusedConnectionHasOneUnsentPolicy(t *testing.T) {
	err := refusedDial(t)
	kind, ok := answer.ErrorKind(err)
	if !ok {
		t.Fatalf("unlisted dial error: %T: %v", err, err)
	}
	got, err := answer.Lookup(answer.Unsent, kind)
	if err != nil {
		t.Fatal(err)
	}
	if got.Code != "remote_unavailable" || !got.Retryable || got.Exit != 75 || got.Retry != answer.Resend {
		t.Fatalf("refused dial: %+v", got)
	}
}

func TestMalformedAddressIsConfigurationBeforeDial(t *testing.T) {
	conn, err := net.DialTimeout("tcp", "127.0.0.1", 5*time.Second)
	if conn != nil {
		conn.Close()
	}
	if err == nil {
		t.Fatal("malformed address was accepted")
	}
	got, check := answer.PolicyOf(answer.Record(answer.Unsent, err), answer.Chunk)
	if check != nil || got.Code != "bad_request" || got.Retryable || got.Exit != 78 {
		t.Fatalf("policy=%+v check=%v error=%T: %v", got, check, err, err)
	}
}

func TestUnlistedServerDomainCodeFailsTheRegistryCheck(t *testing.T) {
	_, err := answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(answer.Chunk, answer.Domain("unlisted_server_code", true, "retry this new server error")))
	if err == nil {
		t.Fatal("an unlisted server code acquired a safe-resend policy")
	}
}
