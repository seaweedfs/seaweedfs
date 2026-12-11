package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestNewSnapshotNameCLIRefusesBeforeIO(t *testing.T) {
	for _, name := range []string{"", "bad/name", "../x", strings.Repeat("n", 300), ".", ".."} {
		t.Run(name, func(t *testing.T) {
			var out, errout bytes.Buffer
			if rc := chunkSnapshot([]string{"--volume", "v1", "--status-addr", "127.0.0.1:1", "--name", name}, &out, &errout); rc != 2 || !strings.Contains(out.String(), "invalid_name") {
				t.Fatalf("rc=%d out=%s err=%s", rc, &out, &errout)
			}
			errout.Reset()
			if rc := volumeBackup(context.Background(), verbEnv{}, backupOpts{Volume: "v1", Name: name}, &out, &errout); rc != 2 || !strings.Contains(errout.String(), "invalid_name") {
				t.Fatalf("backup rc=%d err=%s", rc, &errout)
			}
		})
	}
}
