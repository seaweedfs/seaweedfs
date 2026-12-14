package link_test

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

func TestMasterLinkCARotationRejectsAllInvalidRootsLocally(t *testing.T) {
	now := time.Now()
	dir := t.TempDir()
	good := authtest.NewCA(t, "own-certificate")
	cert, key := good.Issue(t, "operator", now.Add(time.Hour)).WriteFiles(t, dir, "own")
	expired, _, _ := datedRotationRoot(t, dir, now.Add(-2*time.Hour), now.Add(-time.Hour))
	future, _, _ := datedRotationRoot(t, dir, now.Add(time.Hour), now.Add(2*time.Hour))
	path := filepath.Join(dir, "all-invalid.pem")
	if err := os.WriteFile(path, append(expired, future...), 0o600); err != nil {
		t.Fatal(err)
	}
	files := link.TLSFiles{Cert: cert, Key: key, CA: path}
	for _, row := range []struct {
		name  string
		build func() error
	}{
		{"client", func() error { _, err := link.ClientCredentials(files, ""); return err }},
		{"server", func() error { _, err := link.ServerCredentials(files); return err }},
	} {
		t.Run(row.name, func(t *testing.T) {
			err := row.build()
			if err == nil {
				t.Fatal("all-invalid bundle accepted locally")
			}
			policy, check := answer.PolicyOf(err)
			if check != nil || policy.Exit != 78 || policy.Retryable || policy.Retry != answer.Never {
				t.Fatalf("all-invalid bundle policy=%+v check=%v err=%v", policy, check, err)
			}
		})
	}
}

// A CA bundle is a set of alternatives. An unused old/future root must not
// prevent startup or a valid mTLS call; selecting that root must still fail.
func TestMasterLinkCARotationUsesTheVerifiedChain(t *testing.T) {
	now := time.Now()
	for _, row := range []struct {
		name        string
		from, until time.Time
		malformed   bool
	}{
		{"expired", now.Add(-2 * time.Hour), now.Add(-time.Hour), false},
		{"future", now.Add(time.Hour), now.Add(2 * time.Hour), false},
		{"malformed", now.Add(-2 * time.Hour), now.Add(-time.Hour), true},
	} {
		t.Run(row.name, func(t *testing.T) {
			dir := t.TempDir()
			good := authtest.NewCA(t, "rotation-good")
			badPEM, badClient, badKey := datedRotationRoot(t, dir, row.from, row.until)
			if row.malformed {
				badPEM = pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not an X.509 certificate")})
			}
			caPath := filepath.Join(dir, "rotation-ca.pem")
			if err := os.WriteFile(caPath, append(append([]byte{}, good.PEM...), badPEM...), 0o600); err != nil {
				t.Fatal(err)
			}
			sc, sk := good.Issue(t, "master", now.Add(time.Hour)).WriteFiles(t, dir, "master")
			cc, ck := good.Issue(t, "operator", now.Add(time.Hour)).WriteFiles(t, dir, "operator")
			// A transmitted chain may retain an unused alternative too.
			// The peer builds its own chain; only our leaf is locally dated.
			for _, path := range []string{sc, cc} {
				if row.malformed {
					continue // The malformed alternative belongs only in the CA bundle.
				}
				raw, err := os.ReadFile(path)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(path, append(raw, badPEM...), 0600); err != nil {
					t.Fatal(err)
				}
			}
			serverOpt, serverErr := link.ServerCredentials(link.TLSFiles{Cert: sc, Key: sk, CA: caPath})
			clientOpt, clientErr := link.ClientCredentials(link.TLSFiles{Cert: cc, Key: ck, CA: caPath}, "")
			if serverErr != nil {
				t.Errorf("unused %s root blocks server startup: %v", row.name, serverErr)
			}
			if clientErr != nil {
				t.Errorf("unused %s root blocks client construction: %v", row.name, clientErr)
			}
			if serverErr != nil || clientErr != nil {
				return
			}
			var calls atomic.Int64
			server := link.NewServer(link.ServerConfig{Unary: []grpc.UnaryServerInterceptor{
				func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
					calls.Add(1)
					return next(ctx, req)
				},
			}}, serverOpt)
			healthpb.RegisterHealthServer(server, health.NewServer())
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			done := make(chan struct{})
			go func() { defer close(done); _ = server.Serve(listener) }()
			t.Cleanup(func() {
				server.Stop()
				select {
				case <-done:
				case <-time.After(time.Second):
					t.Error("rotation server did not join")
				}
			})
			check := func(option grpc.DialOption) error {
				conn, err := link.DialMaster(listener.Addr().String(), option)
				if err != nil {
					return err
				}
				defer conn.Close()
				ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
				defer cancel()
				_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
				return err
			}
			if err := check(clientOpt); err != nil {
				t.Fatalf("valid chain beside unused %s root: %v", row.name, err)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("valid request path not witnessed: calls=%d", got)
			}
			badOpt, err := link.ClientCredentials(link.TLSFiles{Cert: badClient, Key: badKey, CA: caPath}, "")
			if err != nil {
				t.Fatalf("selected-chain control must reach handshake: %v", err)
			}
			if err := check(badOpt); err == nil {
				t.Fatalf("selected %s root accepted", row.name)
			}
			if got := calls.Load(); got != 1 {
				t.Fatalf("invalid selected chain reached handler: calls=%d", got)
			}
		})
	}
}

func datedRotationRoot(t *testing.T, dir string, from, until time.Time) ([]byte, string, string) {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	root := &x509.Certificate{SerialNumber: big.NewInt(2), Subject: pkix.Name{CommonName: "rotation-alternative"}, NotBefore: from, NotAfter: until, IsCA: true, BasicConstraintsValid: true, KeyUsage: x509.KeyUsageCertSign | x509.KeyUsageDigitalSignature}
	der, err := x509.CreateCertificate(rand.Reader, root, root, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	root, err = x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	leafKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	leaf := &x509.Certificate{SerialNumber: big.NewInt(3), Subject: pkix.Name{CommonName: "operator"}, NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), KeyUsage: x509.KeyUsageDigitalSignature, ExtKeyUsage: []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}}
	leafDER, err := x509.CreateCertificate(rand.Reader, leaf, root, &leafKey.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	keyDER, err := x509.MarshalECPrivateKey(leafKey)
	if err != nil {
		t.Fatal(err)
	}
	certPath, keyPath := filepath.Join(dir, "dated-client.crt"), filepath.Join(dir, "dated-client.key")
	if err := os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: leafDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER}), 0o600); err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}), certPath, keyPath
}
