//go:build unix

package main

import (
	"golang.org/x/sys/unix"
	"io"
	"os"
)

// A private descriptor >=3 gets EPIPE instead of Go's stdout/stderr SIGPIPE
// behavior. Only diagnostic writes use it; ordinary descriptors are unchanged.
type diagnosticFile struct{ file *os.File }

func (w diagnosticFile) Write(p []byte) (int, error) {
	fd, err := unix.FcntlInt(w.file.Fd(), unix.F_DUPFD_CLOEXEC, 3)
	if err != nil {
		return 0, err
	}
	file := os.NewFile(uintptr(fd), "holder-exit-diagnostic")
	defer file.Close()
	return file.Write(p)
}
func diagnosticOutput(w io.Writer) io.Writer {
	if file, ok := w.(*os.File); ok && file == os.Stderr {
		return diagnosticFile{file}
	}
	return w
}
