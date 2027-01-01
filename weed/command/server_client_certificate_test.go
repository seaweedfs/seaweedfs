package command

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"io"
	"math/big"
	"net"
	"net/http"
	"sync/atomic"
	"testing"
	"time"
)

// testCertificate signs a certificate for localhost that ends at notAfter with the
// certificate of ca, or with itself.
func testCertificate(t *testing.T, notAfter time.Time, ca *tls.Certificate) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{
		SerialNumber: big.NewInt(1),
		Subject:      pkix.Name{CommonName: "test"},
		DNSNames:     []string{"localhost"},
		NotBefore:    time.Now().Add(-48 * time.Hour),
		NotAfter:     notAfter,
		KeyUsage:     x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
	}
	parent, signer := template, any(key)
	if ca == nil {
		template.IsCA, template.BasicConstraintsValid = true, true
	} else {
		parent, signer = ca.Leaf, ca.PrivateKey
	}
	der, err := x509.CreateCertificate(rand.Reader, template, parent, key.Public(), signer)
	if err != nil {
		t.Fatal(err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key, Leaf: leaf}
}

// A client whose certificate is about to expire, or has expired on a connection that
// it opened before, gets to open a new connection with the next certificate.
func TestConnectionsEndWithTheClientCertificate(t *testing.T) {
	ca := testCertificate(t, time.Now().Add(24*time.Hour), nil)
	server := testCertificate(t, time.Now().Add(24*time.Hour), &ca)
	roots := x509.NewCertPool()
	roots.AddCert(ca.Leaf)
	opened := time.Now().Add(-time.Hour)

	for _, tc := range []struct {
		name   string
		end    time.Duration // of the client certificate, from now
		http2  bool
		opened int32 // connections for three requests
	}{
		{"valid", time.Hour, false, 1},
		{"valid, HTTP/2", time.Hour, true, 1},
		{"about to expire", clientCertificateMargin - time.Second, false, 3},
		{"about to expire, HTTP/2", clientCertificateMargin - time.Second, true, 3},
		{"expired", -time.Minute, false, 3},
		{"none", 0, false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			s := newHttpServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if tc.http2 != (r.ProtoMajor == 2) {
					t.Errorf("request over %s", r.Proto)
				}
				io.WriteString(w, "ok")
			}), &tls.Config{
				Certificates: []tls.Certificate{server},
				ClientAuth:   tls.VerifyClientCertIfGiven,
				ClientCAs:    roots,
				Time:         func() time.Time { return opened }, // of the handshake only
			})
			var conns atomic.Int32
			s.ConnState = func(_ net.Conn, state http.ConnState) {
				if state == http.StateNew {
					conns.Add(1)
				}
			}
			go s.ServeTLS(ln, "", "")
			t.Cleanup(func() { s.Close() })

			clientConfig := &tls.Config{RootCAs: roots, ServerName: "localhost"}
			if tc.end != 0 {
				clientConfig.Certificates = []tls.Certificate{testCertificate(t, time.Now().Add(tc.end), &ca)}
			}
			transport := &http.Transport{TLSClientConfig: clientConfig, ForceAttemptHTTP2: tc.http2}
			t.Cleanup(transport.CloseIdleConnections)
			for range 3 {
				resp, err := (&http.Client{Transport: transport}).Get("https://" + ln.Addr().String())
				if err != nil {
					t.Fatal(err)
				}
				if body, err := io.ReadAll(resp.Body); err != nil || string(body) != "ok" {
					t.Fatalf("%q %v", body, err)
				}
				resp.Body.Close()
			}
			if got := conns.Load(); got != tc.opened {
				t.Errorf("%d connections, want %d", got, tc.opened)
			}
		})
	}
}
