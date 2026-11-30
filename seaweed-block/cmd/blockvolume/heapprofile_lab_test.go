//go:build swblock_lab_bigvol

package main

import (
	"compress/gzip"
	"flag"
	"io"
	"os"
	"path/filepath"
	"testing"
)

func TestHeapProfileLabFlag(t *testing.T) {
	base := []string{"--master", "127.0.0.1:1", "--server-id", "h1", "--volume-id", "v1", "--replica-id", "r1", "--data-addr", "127.0.0.1:2", "--ctrl-addr", "127.0.0.1:3"}
	dir := t.TempDir()
	f, err := parseFlags(append(base, "--heap-profile-dir", dir))
	if err != nil || f.heapProfileDir != dir {
		t.Fatalf("flag: %q, %v", f.heapProfileDir, err)
	}
	fs := flag.NewFlagSet("test", flag.ContinueOnError)
	registerHeapProfileFlag(fs, &f)
	if err := fs.Parse(nil); err != nil || f.heapProfileDir != "" {
		t.Fatalf("default must be off: %q, %v", f.heapProfileDir, err)
	}
}

func TestHeapProfileWritesDistinctCompleteSnapshots(t *testing.T) {
	dir := t.TempDir()
	var previous string
	for i := 0; i < 2; i++ {
		path, err := writeHeapProfile(dir)
		if err != nil {
			t.Fatal(err)
		}
		if path == previous {
			t.Fatal("snapshot overwritten")
		}
		previous = path
		f, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		zr, err := gzip.NewReader(f)
		if err != nil {
			f.Close()
			t.Fatal(err)
		}
		data, err := io.ReadAll(zr)
		zr.Close()
		f.Close()
		if err != nil || len(data) == 0 {
			t.Fatalf("incomplete profile: %v", err)
		}
	}
	if _, err := writeHeapProfile(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing directory accepted")
	}
}
