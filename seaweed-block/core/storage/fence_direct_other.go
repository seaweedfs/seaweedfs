//go:build !linux

package storage

import (
	"errors"
	"os"
)

const fenceDirectAlign = 4096

// openFenceDirect is Linux only; elsewhere the fence writes through the page
// cache.
func openFenceDirect(string) (*os.File, error) {
	return nil, errors.New("storage: O_DIRECT fence writes require Linux")
}

func alignedZeros(n int) []byte { return make([]byte, n) }

// fenceDataSync makes a fence slice durable (fsync where fdatasync is not
// available).
func fenceDataSync(f *os.File) error { return f.Sync() }
