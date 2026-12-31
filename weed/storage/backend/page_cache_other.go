//go:build !linux

package backend

import "os"

const pageCacheDropSupported = false

func adviseSequential(f *os.File) error { return nil }

func readAhead(f *os.File, off, n int64) error { return nil }

func dropPages(f *os.File, off, n int64) error { return nil }

func startWriteback(f *os.File, off, n int64) error { return nil }

func waitWriteback(f *os.File, off, n int64) error { return nil }

func reopenPrivate(f *os.File) (*os.File, error) { return nil, nil }
