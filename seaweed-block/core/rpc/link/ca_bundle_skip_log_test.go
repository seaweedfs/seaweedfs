package link_test

import (
	"bytes"
	"encoding/pem"
	"fmt"
	"log"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
)

type skipLogOutput struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (w *skipLogOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.text.Write(p)
}
func (w *skipLogOutput) Reset()         { w.mu.Lock(); defer w.mu.Unlock(); w.text.Reset() }
func (w *skipLogOutput) String() string { w.mu.Lock(); defer w.mu.Unlock(); return w.text.String() }

// The skip lines come from the file on disk at each load through the public
// TLS-files check: a bundle with skipped blocks logs one line per block
// (path, index, reason class, no PEM content), and once the same path holds
// a valid bundle the next check logs nothing.
func TestTLSFilesCheckLogsSkippedCABlocksFromTheCurrentFile(t *testing.T) {
	ca := authtest.NewCA(t, "skip-root")
	dir := t.TempDir()
	cert, key := ca.Issue(t, "client", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	caPath := ca.WriteCA(t, dir)
	files := link.TLSFiles{Cert: cert, Key: key, CA: caPath}
	malformed := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("malformed-certificate-marker")})
	block, _ := pem.Decode(ca.PEM)
	block.Headers = map[string]string{"Ignored": "header"}
	header := pem.EncodeToMemory(block)
	notCertificate := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("private-block-marker")})
	previous, flags := log.Writer(), log.Flags()
	var output skipLogOutput
	log.SetOutput(&output)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(previous); log.SetFlags(flags) })

	if err := os.WriteFile(caPath, bytes.Join([][]byte{malformed, ca.PEM, header, notCertificate}, nil), 0600); err != nil {
		t.Fatal(err)
	}
	if err := files.Check(); err != nil {
		t.Fatalf("valid alternative refused: %v", err)
	}
	want := []string{
		fmt.Sprintf("CA bundle %q: skipped block 1: reason=x509_parse_error", caPath),
		fmt.Sprintf("CA bundle %q: skipped block 3: reason=pem_headers", caPath),
		fmt.Sprintf("CA bundle %q: skipped block 4: reason=not_certificate", caPath),
	}
	if got := strings.TrimRight(output.String(), "\n"); got != strings.Join(want, "\n") {
		t.Fatalf("log %q; want %q", got, want)
	}
	for _, marker := range []string{"BEGIN", "malformed-certificate-marker", "private-block-marker", "PRIVATE KEY"} {
		if strings.Contains(output.String(), marker) {
			t.Fatalf("log %q exposes block content %q", output.String(), marker)
		}
	}

	if err := os.WriteFile(caPath, ca.PEM, 0600); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := files.Check(); err != nil {
		t.Fatal(err)
	}
	if output.String() != "" {
		t.Fatalf("valid bundle at the same path logged %q; want nothing", output.String())
	}
}
