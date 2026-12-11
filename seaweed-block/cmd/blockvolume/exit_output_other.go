//go:build !unix

package main

import "io"

// These platforms have no Unix SIGPIPE exit behavior.
func diagnosticOutput(w io.Writer) io.Writer { return w }
