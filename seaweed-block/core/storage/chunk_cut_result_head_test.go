package storage

import (
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// On the v1.1 format a cut's result reports HEAD's identity only (its Chunks
// nil): no production code may read a cut or detach result's chunks. Every
// non-test Go file of the module is scanned for a read of .Head.Chunks or
// .Head.Segments; a reader added later fails here. The control: the pattern
// finds such a read.
func TestNoProductionReaderOfACutResultsChunks(t *testing.T) {
	re := regexp.MustCompile(`\.Head\.(Chunks|Segments)\b`)
	if !re.MatchString("ref := res.Head.Chunks[3]") || re.MatchString("gen := res.Head.Gen") {
		t.Fatal("control: the scan's pattern does not tell a chunk read from an identity read")
	}
	root := filepath.Join("..", "..")
	if _, err := os.Stat(filepath.Join(root, "go.mod")); err != nil {
		t.Fatalf("module root not found from the package: %v", err)
	}
	var found []string
	files := 0
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			switch d.Name() {
			case ".git", "vendor", "testdata", "node_modules":
				return filepath.SkipDir
			}
			return nil
		}
		if !strings.HasSuffix(p, ".go") || strings.HasSuffix(p, "_test.go") {
			return nil
		}
		b, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		files++
		for i, line := range strings.Split(string(b), "\n") {
			if re.MatchString(line) {
				found = append(found, fmt.Sprintf("%s:%d", p, i+1))
			}
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if files < 100 {
		t.Fatalf("scanned only %d Go files: the walk did not cover the module", files)
	}
	if len(found) > 0 {
		t.Fatalf("production code reads a cut result's chunks, which the v1.1 format does not report: %v", found)
	}
}
