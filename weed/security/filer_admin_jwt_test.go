package security

import (
	"context"
	"testing"
	"time"

	jwt "github.com/golang-jwt/jwt/v5"
)

func BenchmarkFilerAuthConnRequestContext(b *testing.B) {
	c := &filerAuthConn{source: FilerAdminToken}
	ctx := context.Background()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if _, err := c.requestContext(ctx, "/filer_pb.SeaweedFiler/CreateEntry"); err != nil {
				b.Fatal(err)
			}
		}
	})
}

func TestGenJwtForFilerAdminReusesSameSecondToken(t *testing.T) {
	keyA := SigningKey("0123456789abcdef0123456789abcdef")
	keyB := SigningKey("fedcba9876543210fedcba9876543210")
	for {
		start := time.Now().Unix()
		a1 := GenJwtForFilerAdmin(keyA, 10)
		b := GenJwtForFilerAdmin(keyB, 10)
		a2 := GenJwtForFilerAdmin(keyA, 10)
		if time.Now().Unix() != start {
			continue
		}
		if a1 == "" || a1 != a2 {
			t.Fatalf("tokens signed in one second differ: %q %q", a1, a2)
		}
		if a1 == b {
			t.Fatalf("tokens of different keys are the same")
		}
		for key, token := range map[string]EncodedJwt{string(keyA): a2, string(keyB): b} {
			claims := &SeaweedFilerAdminClaims{}
			parsed, err := jwt.ParseWithClaims(string(token), claims, func(*jwt.Token) (interface{}, error) { return []byte(key), nil })
			if err != nil || !parsed.Valid {
				t.Fatalf("token does not verify with its key: %v", err)
			}
			if got := claims.ExpiresAt.Unix(); got < start+9 || got > start+11 {
				t.Fatalf("expiry %d, want about %d", got, start+10)
			}
		}
		return
	}
}
