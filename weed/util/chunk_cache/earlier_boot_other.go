//go:build !linux

package chunk_cache

// lockDir has nothing to guard: without a boot id no file is emptied as the
// cache opens.
func lockDir(dir string) (unlock func()) {
	return func() {}
}
