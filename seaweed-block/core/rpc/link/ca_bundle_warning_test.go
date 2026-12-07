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

type caWarningOutput struct {
	mu   sync.Mutex
	text bytes.Buffer
}

func (w *caWarningOutput) Write(p []byte) (int, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	return w.text.Write(p)
}
func (w *caWarningOutput) Reset()         { w.mu.Lock(); defer w.mu.Unlock(); w.text.Reset() }
func (w *caWarningOutput) String() string { w.mu.Lock(); defer w.mu.Unlock(); return w.text.String() }

// Load through the public TLS-files boundary, then load the same file path
// again after replacement. The parser must not silently discard alternatives.
func TestTLSFilesReportsEverySkippedCABlockOnEachLoad(t *testing.T) {
	ca := authtest.NewCA(t, "warning-root")
	dir := t.TempDir()
	cert, key := ca.Issue(t, "client", time.Now().Add(time.Hour)).WriteFiles(t, dir, "client")
	caPath := ca.WriteCA(t, dir)
	files := link.TLSFiles{Cert: cert, Key: key, CA: caPath}
	malformed := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("malformed-certificate-marker")})
	block, _ := pem.Decode(ca.PEM)
	block.Headers = map[string]string{"Ignored": "header"}
	header := pem.EncodeToMemory(block)
	notCertificate := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: []byte("private-block-marker")})
	previous := log.Writer()
	var output caWarningOutput
	log.SetOutput(&output)
	t.Cleanup(func() { log.SetOutput(previous) })
	for _, row := range []struct {
		name    string
		pieces  [][]byte
		indexes []int
	}{
		{"first-load", [][]byte{malformed, ca.PEM, header, notCertificate}, []int{1, 3, 4}},
		{"reload", [][]byte{ca.PEM, malformed, header, notCertificate}, []int{2, 3, 4}},
	} {
		t.Run(row.name, func(t *testing.T) {
			if err := os.WriteFile(caPath, bytes.Join(row.pieces, nil), 0600); err != nil {
				t.Fatal(err)
			}
			output.Reset()
			if err := files.Check(); err != nil {
				t.Fatalf("valid alternative refused: %v", err)
			}
			var lines []string
			for _, line := range strings.Split(output.String(), "\n") {
				if strings.Contains(line, fmt.Sprintf("TLS CA %q", caPath)) {
					lines = append(lines, line)
				}
			}
			if len(lines) != 3 {
				t.Fatalf("skipped-block warnings=%q, want exactly three", output.String())
			}
			for i, index := range row.indexes {
				if !strings.Contains(lines[i], fmt.Sprintf("TLS CA %q", caPath)) || !strings.Contains(lines[i], fmt.Sprintf("skipping PEM block %d:", index)) {
					t.Errorf("warning lacks path/index: %s", lines[i])
				}
			}
			if !strings.Contains(lines[0], "cannot parse certificate") || !strings.Contains(lines[1], "PEM headers") || !strings.Contains(lines[2], "not a CERTIFICATE block") {
				t.Errorf("missing skip reasons: %s", output.String())
			}
			if strings.Contains(output.String(), "BEGIN CERTIFICATE") || strings.Contains(output.String(), "malformed-certificate-marker") || strings.Contains(output.String(), "private-block-marker") {
				t.Fatal("warning exposed PEM data")
			}
		})
	}
	if err := os.WriteFile(caPath, ca.PEM, 0600); err != nil {
		t.Fatal(err)
	}
	output.Reset()
	if err := files.Check(); err != nil {
		t.Fatal(err)
	}
	if strings.Contains(output.String(), fmt.Sprintf("TLS CA %q", caPath)) {
		t.Fatalf("valid bundle warned: %s", output.String())
	}
}
