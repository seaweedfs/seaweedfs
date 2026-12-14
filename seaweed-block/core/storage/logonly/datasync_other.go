//go:build !linux

package logonly

import "os"

func dataSync(f *os.File) error          { return f.Sync() }
func prealloc(f *os.File, _ int64) error { return nil }
