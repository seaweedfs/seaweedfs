package certreload

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"
)

type testCA struct {
	cert    *x509.Certificate
	key     *ecdsa.PrivateKey
	certPEM []byte
}

func newTestCA(t *testing.T, cn string) *testCA {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: cn},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	parsed, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	return &testCA{
		cert:    parsed,
		key:     key,
		certPEM: pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der}),
	}
}

func (ca *testCA) issueLeaf(t *testing.T, cn string, extKeyUsage x509.ExtKeyUsage, ips ...net.IP) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate leaf key: %v", err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano()),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{extKeyUsage},
		IPAddresses:  ips,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, ca.cert, &key.PublicKey, ca.key)
	if err != nil {
		t.Fatalf("create leaf cert: %v", err)
	}
	keyDER, err := x509.MarshalECPrivateKey(key)
	if err != nil {
		t.Fatalf("marshal leaf key: %v", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDER})
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}
	return pair
}

func TestAttachReloadingClientCAsRotatesAndKeepsLastGoodOnError(t *testing.T) {
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")

	serverCA := newTestCA(t, "server-ca")
	clientCA1 := newTestCA(t, "client-ca-1")
	clientCA2 := newTestCA(t, "client-ca-2")

	serverCert := serverCA.issueLeaf(t, "server", x509.ExtKeyUsageServerAuth, net.ParseIP("127.0.0.1"))
	clientCert1 := clientCA1.issueLeaf(t, "client-1", x509.ExtKeyUsageClientAuth)
	clientCert2 := clientCA2.issueLeaf(t, "client-2", x509.ExtKeyUsageClientAuth)

	if err := os.WriteFile(caFile, clientCA1.certPEM, 0600); err != nil {
		t.Fatalf("write ca1: %v", err)
	}

	serverTLS := &tls.Config{
		Certificates: []tls.Certificate{serverCert},
		ClientAuth:   tls.RequireAndVerifyClientCert,
	}
	provider, err := attachReloadingClientCAs(serverTLS, caFile, time.Hour)
	if err != nil {
		t.Fatalf("attachReloadingClientCAs: %v", err)
	}
	defer provider.Close()

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = serverTLS
	srv.StartTLS()
	defer srv.Close()

	serverRoots := x509.NewCertPool()
	serverRoots.AppendCertsFromPEM(serverCA.certPEM)

	tryGet := func(clientCert tls.Certificate) error {
		tr := &http.Transport{
			TLSClientConfig: &tls.Config{
				RootCAs:      serverRoots,
				Certificates: []tls.Certificate{clientCert},
			},
		}
		defer tr.CloseIdleConnections()
		resp, err := (&http.Client{Transport: tr}).Get(srv.URL)
		if err != nil {
			return err
		}
		resp.Body.Close()
		return nil
	}

	// Initially only clientCA1 is trusted.
	if err := tryGet(clientCert1); err != nil {
		t.Fatalf("client1 should succeed initially: %v", err)
	}
	if err := tryGet(clientCert2); err == nil {
		t.Fatal("client2 should fail before rotation")
	}

	// Rotate CA file to clientCA2 and trigger ReloadAll.
	if err := os.WriteFile(caFile, clientCA2.certPEM, 0600); err != nil {
		t.Fatalf("write ca2: %v", err)
	}
	ReloadAll()

	if err := tryGet(clientCert2); err != nil {
		t.Fatalf("client2 should succeed after rotation: %v", err)
	}
	if err := tryGet(clientCert1); err == nil {
		t.Fatal("client1 should fail after rotation")
	}

	// Corrupt CA file: ReloadAll must preserve the last good pool (clientCA2).
	if err := os.WriteFile(caFile, []byte("not a pem"), 0600); err != nil {
		t.Fatalf("write invalid ca: %v", err)
	}
	ReloadAll()

	if err := tryGet(clientCert2); err != nil {
		t.Fatalf("client2 should still succeed after bad CA reload: %v", err)
	}
}

// The config of a handshake has to offer what http.Server does, or clients fall
// back from HTTP/2.
func TestAttachReloadingClientCAsKeepsHTTP2(t *testing.T) {
	ca := newTestCA(t, "ca")
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, ca.certPEM, 0600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	for godebug, want := range map[string]string{"": "h2", "http2server=0": "http/1.1"} {
		t.Run(want, func(t *testing.T) {
			t.Setenv("GODEBUG", godebug)
			base := &tls.Config{Certificates: []tls.Certificate{ca.issueLeaf(t, "server", x509.ExtKeyUsageServerAuth, net.ParseIP("127.0.0.1"))}}
			provider, err := attachReloadingClientCAs(base, caFile, time.Hour)
			if err != nil {
				t.Fatalf("attachReloadingClientCAs: %v", err)
			}
			defer provider.Close()
			listener, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatalf("listen: %v", err)
			}
			srv := &http.Server{Handler: http.NotFoundHandler(), TLSConfig: base.Clone()}
			defer srv.Close()
			go srv.ServeTLS(listener, "", "")

			roots := x509.NewCertPool()
			roots.AppendCertsFromPEM(ca.certPEM)
			conn, err := tls.Dial("tcp", listener.Addr().String(), &tls.Config{RootCAs: roots, NextProtos: []string{"h2", "http/1.1"}})
			if err != nil {
				t.Fatalf("dial: %v", err)
			}
			defer conn.Close()
			if got := conn.ConnectionState().NegotiatedProtocol; got != want {
				t.Fatalf("negotiated %q, want %q", got, want)
			}
		})
	}
}
