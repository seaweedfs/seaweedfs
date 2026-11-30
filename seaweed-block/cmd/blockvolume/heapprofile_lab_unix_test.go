//go:build swblock_lab_bigvol && unix

package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestHeapProfileSIGUSR2AndStop(t *testing.T) {
	dir := t.TempDir()
	stop, err := startHeapProfileSignal(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer stop()
	for i := 1; i <= 2; i++ {
		if err := syscall.Kill(os.Getpid(), syscall.SIGUSR2); err != nil {
			t.Fatal(err)
		}
		waitUntil(t, "complete heap snapshot", func() bool {
			paths, _ := filepath.Glob(filepath.Join(dir, "*-heap-*.pprof"))
			if len(paths) != i {
				return false
			}
			for _, p := range paths {
				if !complete(p) {
					return false
				}
			}
			return true
		})
	}
}

func TestHeapProfileDirectoryAndOff(t *testing.T) {
	stop, err := startHeapProfileSignal("")
	if err != nil {
		t.Fatal(err)
	}
	stop()
	if _, err := startHeapProfileSignal(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("missing directory accepted")
	}
	path := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(path, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if _, err := startHeapProfileSignal(path); err == nil {
		t.Fatal("file accepted as directory")
	}
}
