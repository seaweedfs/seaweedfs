//go:build windows

package logonly

// syncDir is a no-op on Windows, which cannot fsync a directory; the POC
// measures on Linux.
func syncDir(string) error { return nil }
