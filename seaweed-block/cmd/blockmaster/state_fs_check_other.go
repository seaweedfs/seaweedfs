//go:build !unix

package main

// No st_dev here: the check reports itself as not checked.
func deviceOf(string) (uint64, bool) { return 0, false }
