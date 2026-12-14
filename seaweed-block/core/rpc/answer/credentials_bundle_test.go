package answer_test

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"encoding/pem"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

func TestCertificatePoolSkipsUnparseableAlternatives(t *testing.T) {
	good := authtest.NewCA(t, "bundle-good")
	malformed := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: []byte("not a certificate")})
	block, _ := pem.Decode(good.PEM)
	block.Headers = map[string]string{"Ignored": "header"}
	header := pem.EncodeToMemory(block)
	for _, row := range []struct {
		name   string
		bundle []byte
		valid  bool
	}{
		{"valid-before-malformed", append(append([]byte{}, good.PEM...), malformed...), true},
		{"valid-after-malformed", append(append([]byte{}, malformed...), good.PEM...), true},
		{"valid-beside-header", append(append([]byte{}, good.PEM...), header...), true},
		{"malformed-only", malformed, false},
		{"header-only", header, false},
	} {
		t.Run(row.name, func(t *testing.T) {
			baseline := x509.NewCertPool()
			if got := baseline.AppendCertsFromPEM(row.bundle); got != row.valid {
				t.Fatalf("baseline loaded=%v want=%v", got, row.valid)
			}
			pool, err := answer.CertificatePool("ca.pem", row.bundle, time.Now())
			if row.valid {
				if err != nil || !pool.Equal(baseline) {
					t.Fatalf("pool=%v err=%v; want the baseline pool", pool, err)
				}
			} else {
				if err == nil {
					t.Fatal("bundle without a loadable certificate accepted")
				}
				policy, check := answer.PolicyOf(err)
				if check != nil || policy.Exit != 78 || policy.Retryable {
					t.Fatalf("policy=%+v check=%v err=%v", policy, check, err)
				}
			}
		})
	}
}

// A header-bearing current certificate must not make an otherwise expired
// loadable bundle pass local date validation: AppendCertsFromPEM ignores it.
func TestCertificatePoolHeaderDoesNotMakeExpiredRootsCurrent(t *testing.T) {
	now := time.Now()
	good := authtest.NewCA(t, "current-header-only")
	block, _ := pem.Decode(good.PEM)
	block.Headers = map[string]string{"Ignored": "header"}
	header := pem.EncodeToMemory(block)
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	expired := *good.Cert
	expired.PublicKey = &key.PublicKey
	expired.NotBefore, expired.NotAfter = now.Add(-2*time.Hour), now.Add(-time.Hour)
	der, err := x509.CreateCertificate(rand.Reader, &expired, &expired, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	expiredPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: der})
	bundle := append(append([]byte{}, expiredPEM...), header...)
	baseline, onlyExpired := x509.NewCertPool(), x509.NewCertPool()
	if !baseline.AppendCertsFromPEM(bundle) || !onlyExpired.AppendCertsFromPEM(expiredPEM) || !baseline.Equal(onlyExpired) {
		t.Fatal("fixture must load only the expired root")
	}
	pool, err := answer.CertificatePool("ca.pem", bundle, now)
	if err == nil || pool != nil {
		t.Fatalf("header-bearing certificate rescued expired roots: pool=%v err=%v", pool, err)
	}
	policy, check := answer.PolicyOf(err)
	if check != nil || policy.Exit != 78 || policy.Retryable || policy.Retry != answer.Never {
		t.Fatalf("policy=%+v check=%v err=%v", policy, check, err)
	}
}
