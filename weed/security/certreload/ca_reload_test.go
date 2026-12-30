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

func TestClientVerifyConnectionRotatesAndChecksHostname(t *testing.T) {
	dir := t.TempDir()
	caFile := filepath.Join(dir, "ca.crt")

	ca1 := newTestCA(t, "ca-1")
	ca2 := newTestCA(t, "ca-2")

	srv1 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv1.TLS = &tls.Config{
		Certificates: []tls.Certificate{ca1.issueLeaf(t, "srv1", x509.ExtKeyUsageServerAuth, net.ParseIP("127.0.0.1"))},
	}
	srv1.StartTLS()
	defer srv1.Close()

	srv2 := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv2.TLS = &tls.Config{
		Certificates: []tls.Certificate{ca2.issueLeaf(t, "srv2", x509.ExtKeyUsageServerAuth, net.ParseIP("127.0.0.1"))},
	}
	srv2.StartTLS()
	defer srv2.Close()

	if err := os.WriteFile(caFile, ca1.certPEM, 0600); err != nil {
		t.Fatalf("write ca1: %v", err)
	}

	verifyConn, provider, err := newClientVerifyConnection(caFile, time.Hour)
	if err != nil {
		t.Fatalf("newClientVerifyConnection: %v", err)
	}
	defer provider.Close()

	newClient := func(serverName string) *http.Client {
		return &http.Client{
			Transport: &http.Transport{
				TLSClientConfig: &tls.Config{
					InsecureSkipVerify: true,
					VerifyConnection:   verifyConn,
					ServerName:         serverName,
				},
			},
		}
	}

	// Initially ca1 trusts srv1 and rejects srv2.
	resp, err := newClient("").Get(srv1.URL)
	if err != nil {
		t.Fatalf("srv1 should succeed initially: %v", err)
	}
	resp.Body.Close()

	if _, err := newClient("").Get(srv2.URL); err == nil {
		t.Fatal("srv2 should fail before rotation")
	}

	// Wrong hostname must still be rejected.
	if _, err := newClient("wrong.example.com").Get(srv1.URL); err == nil {
		t.Fatal("mismatched ServerName should be rejected")
	}

	// Rotate CA file to ca2 and trigger ReloadAll.
	if err := os.WriteFile(caFile, ca2.certPEM, 0600); err != nil {
		t.Fatalf("write ca2: %v", err)
	}
	ReloadAll()

	resp, err = newClient("").Get(srv2.URL)
	if err != nil {
		t.Fatalf("srv2 should succeed after rotation: %v", err)
	}
	resp.Body.Close()

	if _, err := newClient("").Get(srv1.URL); err == nil {
		t.Fatal("srv1 should fail after rotation")
	}
}
