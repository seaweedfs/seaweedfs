//go:build swblock_lab_bigvol

package main

import (
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"runtime/pprof"
)

func registerHeapProfileFlag(fs *flag.FlagSet, f *flags) {
	fs.StringVar(&f.heapProfileDir, "heap-profile-dir", "", "lab only: existing directory for SIGUSR2 heap snapshots after GC; empty disables; profiling pauses and perturbs the workload")
}

func writeHeapProfile(dir string) (string, error) {
	f, err := os.CreateTemp(dir, fmt.Sprintf("blockvolume-%d-heap-*.pprof", os.Getpid()))
	if err != nil {
		return "", err
	}
	path := filepath.Clean(f.Name())
	runtime.GC()
	writeErr := pprof.WriteHeapProfile(f)
	closeErr := f.Close()
	if writeErr != nil {
		return path, writeErr
	}
	return path, closeErr
}
