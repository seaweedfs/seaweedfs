package main

import (
	"bytes"
	"path/filepath"
	"testing"
)

func TestCanonicalCredentialExitAtCommandEntries(t *testing.T) {
	dir := t.TempDir()
	t.Setenv("SW_BLOCK_TLS_CERT", filepath.Join(dir, "missing-cert"))
	t.Setenv("SW_BLOCK_TLS_KEY", filepath.Join(dir, "missing-key"))
	t.Setenv("SW_BLOCK_TLS_CA", filepath.Join(dir, "missing-ca"))
	for _, args := range [][]string{
		{"ops", "workspace", "show", "--master", "m:1", "--volume", "v"},
		{"ops", "volume", "resolve", "--master", "m:1", "v"},
		createAndPlaceArgs("m:1"),
		{"cluster", "finalize-format", "--master", "m:1"},
		{"cluster", "retire-host", "--master", "m:1", "--server", "h", "--confirm", "h"},
		failoverArgs(),
	} {
		t.Run(args[0]+"/"+args[1]+"/"+args[2], func(t *testing.T) {
			var out, diag bytes.Buffer
			if exit := run(args, &out, &diag); exit != 78 {
				t.Fatalf("args=%v exit=%d out=%s diag=%s", args, exit, &out, &diag)
			}
		})
	}
}
