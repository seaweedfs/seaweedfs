package main

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth"
	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
)

func TestOpsEvidenceFlagsReachAMutualTLSMaster(t *testing.T) {
	for _, key := range []string{link.EnvTLSCert, link.EnvTLSKey, link.EnvTLSCA, "KUBERNETES_SERVICE_HOST"} {
		t.Setenv(key, "")
	}
	ca := authtest.NewCA(t, "evidence-ca")
	dir := t.TempDir()
	caFile := ca.WriteCA(t, dir)
	serverCert, serverKey := ca.Issue(t, "blockmaster", time.Now().Add(time.Hour)).WriteFiles(t, dir, "master")
	viewer := ca.Issue(t, "operator-status", time.Now().Add(time.Hour))
	cert, key := viewer.WriteFiles(t, dir, "viewer")
	roles, err := auth.ParseRoleFile(strings.NewReader(viewer.Fingerprint + " viewer operator-status\n"))
	if err != nil {
		t.Fatal(err)
	}
	creds, err := link.ServerCredentials(link.TLSFiles{Cert: serverCert, Key: serverKey, CA: caFile})
	if err != nil {
		t.Fatal(err)
	}
	h, err := master.New(master.Config{Listen: "127.0.0.1:0", AuthorityStoreDir: t.TempDir(),
		Auth: auth.NewAuthenticator(roles, nil), ServerOptions: []grpc.ServerOption{creds}})
	if err != nil {
		t.Fatal(err)
	}
	h.Start()
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := h.Close(ctx); err != nil {
			t.Error(err)
		}
	})
	for _, command := range []string{"cluster", "report", "dashboard"} {
		t.Run(command, func(t *testing.T) {
			out := t.TempDir()
			args := []string{"ops", command, "--master-api", h.Addr(), "--timeout", "2s",
				"--master-tls-cert", cert, "--master-tls-key", key, "--master-ca", caFile}
			switch command {
			case "cluster":
				args = append(args, "-o", "json")
			case "report":
				args = append(args, "--out", out)
			case "dashboard":
				args = append(args, "--listen", "127.0.0.1:0", "--serve-duration", "1ms")
			}
			var stdout, stderr bytes.Buffer
			if code := run(args, &stdout, &stderr); code != ops.VolumeStatusExitOK {
				t.Fatalf("exit=%d stderr=%s", code, &stderr)
			}
			if command == "report" {
				if _, err := os.Stat(filepath.Join(out, ops.ObservationReportJSONArtifact)); err != nil {
					t.Fatal(err)
				}
			}
		})
	}
	t.Run("environment defaults", func(t *testing.T) {
		t.Setenv(link.EnvTLSCert, cert)
		t.Setenv(link.EnvTLSKey, key)
		t.Setenv(link.EnvTLSCA, caFile)
		var stdout, stderr bytes.Buffer
		if code := run([]string{"ops", "cluster", "--master-api", h.Addr()}, &stdout, &stderr); code != 0 {
			t.Fatalf("environment identity: exit=%d stderr=%s", code, &stderr)
		}
	})
	wrongCA := authtest.NewCA(t, "untrusted-ca").WriteCA(t, t.TempDir())
	for _, c := range []struct {
		name  string
		flags []string
	}{
		{"no identity", nil},
		{"partial identity", []string{"--master-tls-cert", cert}},
		{"untrusted server", []string{"--master-tls-cert", cert, "--master-tls-key", key, "--master-ca", wrongCA}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var stdout, stderr bytes.Buffer
			args := append([]string{"ops", "cluster", "--master-api", h.Addr(), "--timeout", "200ms"}, c.flags...)
			if code := run(args, &stdout, &stderr); code != ops.VolumeStatusExitInvalid || stderr.Len() == 0 {
				t.Fatalf("invalid credentials accepted: exit=%d stdout=%s stderr=%s", code, &stdout, &stderr)
			}
		})
	}
}
