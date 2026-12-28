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

func freeTestPort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().(*net.TCPAddr).Port
}

// With -s3.key.file set and no -s3.port.https, the catalog ports take the S3
// port's TLS settings: plain HTTP and TLS clients without a certificate are
// refused under -s3.tlsVerifyClientCert. Beside -s3.port.https they follow the
// plain -s3.port.
func TestCatalogPortsServeS3TLS(t *testing.T) {
	dir := t.TempDir()
	ca := issueTestCert(t, "ca", nil, true)
	caFile, _ := writeTestCert(t, dir, "ca", ca)
	certFile, keyFile := writeTestCert(t, dir, "server", issueTestCert(t, "server", ca, false))
	client := issueTestCert(t, "client", ca, false)
	roots := x509.NewCertPool()
	roots.AddCert(ca.cert)

	for _, tc := range []struct {
		name      string
		portHttps int
		wantTLS   bool
	}{
		{"tls only", 0, true},
		{"beside s3.port.https", 8443, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			bind := "127.0.0.1"
			empty := ""
			zero := 0
			idle := 10
			verify := true
			portHttps := tc.portHttps
			icebergPort, lancePort := freeTestPort(t), freeTestPort(t)
			s3opt := &S3Options{
				bindIp:                &bind,
				ip:                    &bind,
				port:                  &zero,
				portHttps:             &portHttps,
				portIceberg:           &icebergPort,
				portLance:             &lancePort,
				idleTimeout:           &idle,
				icebergCredentialRole: &empty,
				externalUrl:           &empty,
				tlsPrivateKey:         &keyFile,
				tlsCertificate:        &certFile,
				tlsCACertificate:      &caFile,
				tlsVerifyClientCert:   &verify,
			}
			if s3opt.catalogTLS() != tc.wantTLS {
				t.Fatalf("catalogTLS() = %v, want %v", !tc.wantTLS, tc.wantTLS)
			}
			tlsConfig := s3opt.catalogTLSConfig(s3opt.serverTLSConfig())

			s3ApiServer := &s3api.S3ApiServer{}
			icebergS := s3opt.startIcebergServer(s3ApiServer, false, tlsConfig)
			if icebergS == nil {
				t.Fatal("Iceberg catalog did not start")
			}
			defer icebergS.Close()
			lanceListener, lanceLocalListener := s3opt.listenLance(false)
			if lanceListener == nil {
				t.Fatal("Lance catalog did not bind")
			}
			s3opt.lanceServer = s3opt.newLanceServer(s3ApiServer)
			lanceS := s3opt.startLanceServer(s3ApiServer, lanceListener, lanceLocalListener, tlsConfig)
			defer lanceS.Close()

			get := func(scheme string, port int, certs []tls.Certificate) (*http.Response, error) {
				c := &http.Client{Timeout: 5 * time.Second, Transport: &http.Transport{
					TLSClientConfig: &tls.Config{RootCAs: roots, Certificates: certs},
				}}
				return c.Get(fmt.Sprintf("%s://127.0.0.1:%d/no-such-route", scheme, port))
			}

			for name, port := range map[string]int{"iceberg": icebergPort, "lance": lancePort} {
				resp, err := get("http", port, nil)
				if !tc.wantTLS {
					if err != nil {
						t.Fatalf("%s plain HTTP: %v", name, err)
					}
					resp.Body.Close()
					if resp.StatusCode != http.StatusNotFound {
						t.Errorf("%s plain HTTP got %d, want 404 from the catalog router", name, resp.StatusCode)
					}
					if resp, err := get("https", port, []tls.Certificate{client.pair}); err == nil {
						resp.Body.Close()
						t.Errorf("%s answered TLS beside -s3.port.https", name)
					}
					continue
				}
				if err == nil {
					resp.Body.Close()
					if resp.StatusCode != http.StatusBadRequest {
						t.Errorf("%s plain HTTP got %d, want the TLS server's 400", name, resp.StatusCode)
					}
				}
				if resp, err := get("https", port, nil); err == nil {
					resp.Body.Close()
					t.Errorf("%s accepted TLS without a client certificate", name)
				}
				resp, err = get("https", port, []tls.Certificate{client.pair})
				if err != nil {
					t.Fatalf("%s mTLS request: %v", name, err)
				}
				resp.Body.Close()
				if resp.StatusCode != http.StatusNotFound {
					t.Errorf("%s mTLS request got %d, want 404 from the catalog router", name, resp.StatusCode)
				}
			}
		})
	}
}
