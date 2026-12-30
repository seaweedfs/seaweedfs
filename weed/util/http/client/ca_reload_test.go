package client

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"math/big"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security/certreload"
)

func createTestCAAndServer(t *testing.T, cn string, ips ...net.IP) ([]byte, *httptest.Server) {
	t.Helper()
	if len(ips) == 0 {
		ips = []net.IP{net.ParseIP("127.0.0.1")}
	}
	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate CA key: %v", err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: cn + "-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create CA cert: %v", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatalf("parse CA cert: %v", err)
	}
	caPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER})

	srvKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("generate server key: %v", err)
	}
	srvTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(time.Now().UnixNano() + 1),
		Subject:      pkix.Name{CommonName: cn},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		KeyUsage:     x509.KeyUsageDigitalSignature,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth},
		IPAddresses:  ips,
	}
	srvDER, err := x509.CreateCertificate(rand.Reader, srvTmpl, caCert, &srvKey.PublicKey, caKey)
	if err != nil {
		t.Fatalf("create server cert: %v", err)
	}
	srvKeyDER, err := x509.MarshalECPrivateKey(srvKey)
	if err != nil {
		t.Fatalf("marshal server key: %v", err)
	}
	pair, err := tls.X509KeyPair(
		pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: srvDER}),
		pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: srvKeyDER}),
	)
	if err != nil {
		t.Fatalf("X509KeyPair: %v", err)
	}

	srv := httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	srv.TLS = &tls.Config{Certificates: []tls.Certificate{pair}}
	srv.StartTLS()
	t.Cleanup(srv.Close)
	return caPEM, srv
}

func TestNewHttpClientWithTLSReloadsCA(t *testing.T) {
	ca1PEM, srv1 := createTestCAAndServer(t, "srv1")
	ca2PEM, srv2 := createTestCAAndServer(t, "srv2")

	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, ca1PEM, 0600); err != nil {
		t.Fatalf("write ca1: %v", err)
	}

	httpClient, err := NewHttpClientWithTLS("", "", caFile, false)
	if err != nil {
		t.Fatalf("NewHttpClientWithTLS: %v", err)
	}
	defer httpClient.Close()

	if !httpClient.IsTLSVerified() {
		t.Fatal("expected IsTLSVerified() == true with a CA file")
	}

	resp, err := httpClient.Get(srv1.URL)
	if err != nil {
		t.Fatalf("srv1 should succeed initially: %v", err)
	}
	resp.Body.Close()

	if _, err := httpClient.Get(srv2.URL); err == nil {
		t.Fatal("srv2 should fail before CA rotation")
	}

	if err := os.WriteFile(caFile, ca2PEM, 0600); err != nil {
		t.Fatalf("write ca2: %v", err)
	}
	certreload.ReloadAll()
	httpClient.CloseIdleConnections()

	resp, err = httpClient.Get(srv2.URL)
	if err != nil {
		t.Fatalf("srv2 should succeed after CA rotation: %v", err)
	}
	resp.Body.Close()

	if _, err := httpClient.Get(srv1.URL); err == nil {
		t.Fatal("srv1 should fail after CA rotation")
	}
}

func TestNewHttpClientWithTLSInsecureSkipVerify(t *testing.T) {
	_, srv := createTestCAAndServer(t, "untrusted")

	httpClient, err := NewHttpClientWithTLS("", "", "", true)
	if err != nil {
		t.Fatalf("NewHttpClientWithTLS: %v", err)
	}
	defer httpClient.Close()

	if httpClient.IsTLSVerified() {
		t.Fatal("expected IsTLSVerified() == false when insecureSkipVerify is true")
	}

	resp, err := httpClient.Get(srv.URL)
	if err != nil {
		t.Fatalf("expected insecureSkipVerify client to succeed: %v", err)
	}
	resp.Body.Close()
}

// The certificate of another host is refused also when an IP address is dialed,
// which a tls.ConnectionState does not name.
func TestNewHttpClientWithTLSChecksTheDialedIP(t *testing.T) {
	caPEM, srv := createTestCAAndServer(t, "other-host", net.ParseIP("192.0.2.1"))
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, caPEM, 0600); err != nil {
		t.Fatalf("write ca: %v", err)
	}
	httpClient, err := NewHttpClientWithTLS("", "", caFile, false)
	if err != nil {
		t.Fatalf("NewHttpClientWithTLS: %v", err)
	}
	defer httpClient.Close()

	_, err = httpClient.Get(srv.URL)
	var hostErr x509.HostnameError
	if !errors.As(err, &hostErr) {
		t.Fatalf("a certificate for 192.0.2.1 was not refused at 127.0.0.1: %v", err)
	}
}

func TestTLSConfigHasTheReloadedCA(t *testing.T) {
	ca1PEM, _ := createTestCAAndServer(t, "srv1")
	ca2PEM, _ := createTestCAAndServer(t, "srv2")
	caFile := filepath.Join(t.TempDir(), "ca.crt")
	if err := os.WriteFile(caFile, ca1PEM, 0600); err != nil {
		t.Fatalf("write ca1: %v", err)
	}
	httpClient, err := NewHttpClientWithTLS("", "", caFile, false)
	if err != nil {
		t.Fatalf("NewHttpClientWithTLS: %v", err)
	}
	if err := os.WriteFile(caFile, ca2PEM, 0600); err != nil {
		t.Fatalf("write ca2: %v", err)
	}
	certreload.ReloadAll()
	httpClient.Close()

	want := x509.NewCertPool()
	want.AppendCertsFromPEM(ca2PEM)
	if tlsConfig := httpClient.TLSConfig(); !tlsConfig.RootCAs.Equal(want) || tlsConfig.InsecureSkipVerify {
		t.Fatal("TLSConfig does not verify against the rotated CA")
	}
}
