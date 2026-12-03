package main

import (
	"bytes"
	"strings"
	"testing"
)

func TestGlobalLogLevelFlagPreservesCommandOutput(t *testing.T) {
	var out, errout bytes.Buffer
	if code := run([]string{"--log-level=debug", "version"}, &out, &errout); code != 0 || !strings.Contains(out.String(), "sw-block") {
		t.Fatalf("code=%d out=%q err=%q", code, out.String(), errout.String())
	}
	out.Reset()
	errout.Reset()
	if code := run([]string{"--log-level=quiet", "version"}, &out, &errout); code == 0 || out.Len() != 0 || !strings.Contains(errout.String(), "info or debug") {
		t.Fatalf("code=%d out=%q err=%q", code, out.String(), errout.String())
	}
}
