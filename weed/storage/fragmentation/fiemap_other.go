//go:build !linux

package fragmentation

import "os"

func FileExtents(f *os.File) ([]Extent, error) {
	return nil, ErrUnsupported
}
