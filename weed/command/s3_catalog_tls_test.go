package command

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api"
)

type testCert struct {
	cert *x509.Certificate
	key  *ecdsa.PrivateKey
	pair tls.Certificate
}

func issueTestCert(t *testing.T, name string, parent *testCert, isCA bool) *testCert {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber:          big.NewInt(time.Now().UnixNano()),
		Subject:               pkix.Name{CommonName: name},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  isCA,
		BasicConstraintsValid: true,
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	if isCA {
		template.KeyUsage = x509.KeyUsageCertSign
	}
	signer, signerKey := template, key
	if parent != nil {
		signer, signerKey = parent.cert, parent.key
	}
	der, err := x509.CreateCertificate(rand.Reader, template, signer, &key.PublicKey, signerKey)
	if err != nil {
		t.Fatal(err)
	}
	cert, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return &testCert{cert: cert, key: key, pair: tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}}
}

func writeTestCert(t *testing.T, dir, name string, c *testCert) (certFile, keyFile string) {
	t.Helper()
	keyDer, err := x509.MarshalECPrivateKey(c.key)
	if err != nil {
		t.Fatal(err)
	}
	certFile, keyFile = filepath.Join(dir, name+".crt"), filepath.Join(dir, name+".key")
	if err := os.WriteFile(certFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: c.cert.Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(keyFile, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: keyDer}), 0o600); err != nil {
		t.Fatal(err)
	}
	return certFile, keyFile
}

// With -s3.key.file set and no -s3.port.https, the catalog ports take the S3
// port's TLS settings: plain HTTP and TLS clients without a certificate are
// refused under -s3.tlsVerifyClientCert.
func TestCatalogPortsServeS3TLS(t *testing.T) {
	dir := t.TempDir()
	ca := issueTestCert(t, "ca", nil, true)
	caFile, _ := writeTestCert(t, dir, "ca", ca)
	certFile, keyFile := writeTestCert(t, dir, "server", issueTestCert(t, "server", ca, false))
	client := issueTestCert(t, "client", ca, false)

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	bind := "127.0.0.1"
	empty := ""
	zero := 0
	idle := 10
	verify := true
	s3opt := &S3Options{
		bindIp:                &bind,
		ip:                    &bind,
		port:                  &zero,
		portHttps:             &zero,
		portIceberg:           &port,
		portLance:             &zero,
		idleTimeout:           &idle,
		icebergCredentialRole: &empty,
		externalUrl:           &empty,
		tlsPrivateKey:         &keyFile,
		tlsCertificate:        &certFile,
		tlsCACertificate:      &caFile,
		tlsVerifyClientCert:   &verify,
	}
	tlsConfig := s3opt.serverTLSConfig()
	if tlsConfig == nil || !s3opt.catalogTLS() {
		t.Fatal("the catalogs do not take TLS with -s3.key.file set")
	}
	httpsPort := 8443
	s3opt.portHttps = &httpsPort
	if s3opt.catalogTLS() {
		t.Fatal("beside -s3.port.https, -s3.port and the catalogs stay plain HTTP")
	}
	s3opt.portHttps = &zero

	httpS := s3opt.startIcebergServer(&s3api.S3ApiServer{}, false, tlsConfig)
	if httpS == nil {
		t.Fatal("catalog did not start")
	}
	defer httpS.Close()

	address := fmt.Sprintf("127.0.0.1:%d/no-such-route", port)
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)
	get := func(scheme string, certs []tls.Certificate) (*http.Response, error) {
		c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
			TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: certs},
		}}
		return c.Get(scheme + "://" + address)
	}

	if resp, err := get("http", nil); err == nil {
		resp.Body.Close()
		if resp.StatusCode != http.StatusBadRequest {
			t.Errorf("plain HTTP got %d, want the TLS server's 400", resp.StatusCode)
		}
	}
	if resp, err := get("https", nil); err == nil {
		resp.Body.Close()
		t.Error("TLS without a client certificate was accepted")
	}
	resp, err := get("https", []tls.Certificate{client.pair})
	if err != nil {
		t.Fatalf("mTLS request: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("mTLS request got %d, want 404 from the catalog router", resp.StatusCode)
	}
}
