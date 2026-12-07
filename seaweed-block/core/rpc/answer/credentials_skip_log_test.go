package answer_test

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"log"
	"math/big"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// captureLog redirects the standard logger for the test and returns its
// output buffer.
func captureLog(t *testing.T) *bytes.Buffer {
	t.Helper()
	var buf bytes.Buffer
	out, flags := log.Writer(), log.Flags()
	log.SetOutput(&buf)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(out); log.SetFlags(flags) })
	return &buf
}

func logLines(buf *bytes.Buffer) []string {
	return strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
}

// A bundle with one unparseable block between two good ones loads both good
// roots, as before, and logs exactly one line naming the bundle path, the
// skipped block's index and the reason class.
func TestCertificatePoolLogsEachSkippedBlock(t *testing.T) {
	first, second := authtest.NewCA(t, "skip-first"), authtest.NewCA(t, "skip-second")
	malformed := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not a certificate")})
	bundle := append(append(append([]byte{}, first.PEM...), malformed...), second.PEM...)
	buf := captureLog(t)
	pool, err := answer.CertificatePool("/etc/sw-block/ca.pem", bundle, time.Now())
	if err != nil {
		t.Fatalf("err %v; want the two good roots loaded", err)
	}
	want := x509.NewCertPool()
	want.AppendCertsFromPEM(append(append([]byte{}, first.PEM...), second.PEM...))
	if !pool.Equal(want) {
		t.Fatal("pool does not hold exactly the two good roots")
	}
	lines := logLines(buf)
	if len(lines) != 1 || lines[0] != `CA bundle "/etc/sw-block/ca.pem": skipped block 2: reason=x509_parse_error` {
		t.Fatalf("log %q; want exactly one line naming the path, block 2 and the reason class", buf.String())
	}
}

// Blocks skipped for their PEM type or headers get the same one line each;
// a loaded block gets none, and a path with a newline stays inside the line.
func TestCertificatePoolLogsTypeAndHeaderSkips(t *testing.T) {
	good := authtest.NewCA(t, "skip-kinds")
	block, _ := pem.Decode(good.PEM)
	block.Headers = map[string]string{"Ignored": "header"}
	header := pem.EncodeToMemory(block)
	key := pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: []byte("key")})
	bundle := append(append(append([]byte{}, good.PEM...), header...), key...)
	buf := captureLog(t)
	if _, err := answer.CertificatePool("odd\npath", bundle, time.Now()); err != nil {
		t.Fatalf("err %v; want the good root loaded", err)
	}
	lines := logLines(buf)
	if len(lines) != 2 || lines[0] != `CA bundle "odd\npath": skipped block 2: reason=pem_headers` ||
		lines[1] != `CA bundle "odd\npath": skipped block 3: reason=not_certificate` {
		t.Fatalf("log %q; want one line for block 2 (headers) and one for block 3 (type), with the path quoted", buf.String())
	}
}

// An x509 error can quote certificate content: a SAN URI that does not parse
// is named in it with its userinfo and query. The logged line carries the
// reason class only, never that text.
func TestCertificatePoolSkipLineCarriesNoCertificateContent(t *testing.T) {
	good := authtest.NewCA(t, "skip-content")
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	tmpl := &x509.Certificate{
		SerialNumber: big.NewInt(7),
		Subject:      pkix.Name{CommonName: "san-uri"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(time.Hour),
		URIs:         []*url.URL{{Scheme: "https", User: url.UserPassword("alice", "s3cret-pass"), Host: "bad host", RawQuery: "token=q-secret"}},
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := x509.ParseCertificate(der); err == nil || !strings.Contains(err.Error(), "s3cret-pass") || !strings.Contains(err.Error(), "q-secret") {
		t.Fatalf("fixture: parse error %v; want one that quotes the SAN URI userinfo and query", err)
	}
	bad := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	buf := captureLog(t)
	if _, err := answer.CertificatePool("ca.pem", append(append([]byte{}, good.PEM...), bad...), time.Now()); err != nil {
		t.Fatalf("err %v; want the good root loaded", err)
	}
	lines := logLines(buf)
	if len(lines) != 1 || lines[0] != `CA bundle "ca.pem": skipped block 2: reason=x509_parse_error` ||
		strings.Contains(buf.String(), "s3cret-pass") || strings.Contains(buf.String(), "q-secret") || strings.Contains(buf.String(), "alice") {
		t.Fatalf("log %q; want only the reason class, no SAN URI content", buf.String())
	}
}
