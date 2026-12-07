package answer_test

import (
	"bytes"
	"crypto/x509"
	"encoding/pem"
	"log"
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

// A bundle with one unparseable block between two good ones loads both good
// roots, as before, and logs exactly one line naming the bundle path, the
// skipped block's index and the parse reason.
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
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != 1 || !strings.Contains(lines[0], `"/etc/sw-block/ca.pem"`) || !strings.Contains(lines[0], "block 2") ||
		!strings.Contains(lines[0], "x509: malformed certificate") {
		t.Fatalf("log %q; want exactly one line naming the path, block 2 and the parse reason", buf.String())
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
	lines := strings.Split(strings.TrimRight(buf.String(), "\n"), "\n")
	if len(lines) != 2 || !strings.Contains(lines[0], `"odd\npath": skipped block 2`) || !strings.Contains(lines[0], "1 headers") ||
		!strings.Contains(lines[1], "skipped block 3") || !strings.Contains(lines[1], `\"EC PRIVATE KEY\"`) {
		t.Fatalf("log %q; want one line for block 2 (headers) and one for block 3 (type), with the path quoted", buf.String())
	}
}
