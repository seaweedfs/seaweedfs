package ops

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestKubernetesCredentialsFailTypedBeforeClientConstruction(t *testing.T) {
	dir := t.TempDir()
	token := filepath.Join(dir, "token")
	if err := os.WriteFile(token, []byte("fixture-token"), 0600); err != nil {
		t.Fatal(err)
	}
	ca := authtest.NewCA(t, "client-config")
	valid := ca.WriteCA(t, dir)
	expired := ca.Issue(t, "expired", time.Now().Add(-time.Minute))
	expiredPath := filepath.Join(dir, "expired.pem")
	if err := os.WriteFile(expiredPath, expired.CertPEM, 0600); err != nil {
		t.Fatal(err)
	}
	malformed := filepath.Join(dir, "bad.pem")
	if err := os.WriteFile(malformed, []byte("not a certificate"), 0600); err != nil {
		t.Fatal(err)
	}
	for _, row := range []struct{ name, token, ca string }{
		{"missing-token", filepath.Join(dir, "missing-token"), valid},
		{"missing-ca", token, filepath.Join(dir, "missing-ca")},
		{"malformed-ca", token, malformed}, {"expired-ca", token, expiredPath},
	} {
		t.Run(row.name, func(t *testing.T) {
			client, err := newKubernetesStatusClient("127.0.0.1", "1", row.token, row.ca)
			if client != nil || !errors.Is(err, answer.ErrLocalCredential) {
				t.Fatalf("constructed=%t typed=%t error=%v", client != nil, errors.Is(err, answer.ErrLocalCredential), err)
			}
			p, check := answer.PolicyOf(err, answer.Ops)
			if check != nil || p.Code != "bad_request" || p.Retryable || p.Exit != 78 {
				t.Fatalf("policy=%+v check=%v", p, check)
			}
		})
	}
}
