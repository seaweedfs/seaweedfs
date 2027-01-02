package credential

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/metadata"
)

func TestWithS3InternalAdminAuth_NoKey_NoOp(t *testing.T) {
	util.GetViper().Set("jwt.filer_signing.key", "")
	ctx, ttl := WithS3InternalAdminAuth(context.Background())
	if ttl != 0 {
		t.Fatalf("expected zero TTL without key, got %v", ttl)
	}
	md, ok := metadata.FromOutgoingContext(ctx)
	if ok && len(md.Get("authorization")) > 0 {
		t.Fatalf("expected no authorization metadata without key, got %v", md.Get("authorization"))
	}
}

func TestWithS3InternalAdminAuth_WithKey_AttachesBearer(t *testing.T) {
	const k = "propagation-test-signing-key"
	util.GetViper().Set("jwt.filer_signing.key", k)
	defer util.GetViper().Set("jwt.filer_signing.key", "")
	util.GetViper().Set("jwt.filer_signing.expires_after_seconds", 60)

	ctx, ttl := WithS3InternalAdminAuth(context.Background())
	if ttl != 60*time.Second {
		t.Fatalf("expected 60s TTL, got %v", ttl)
	}
	md, ok := metadata.FromOutgoingContext(ctx)
	if !ok {
		t.Fatal("expected outgoing metadata to be set")
	}
	headers := md.Get("authorization")
	if len(headers) != 1 {
		t.Fatalf("expected one authorization header, got %v", headers)
	}
	if !strings.HasPrefix(headers[0], security.BearerPrefix) {
		t.Fatalf("expected Bearer scheme, got %q", headers[0])
	}
	token := strings.TrimPrefix(headers[0], security.BearerPrefix)
	parsed, err := security.DecodeJwt(security.SigningKey(k), security.EncodedJwt(token), &security.SeaweedFilerAdminClaims{})
	if err != nil || parsed == nil || !parsed.Valid {
		t.Fatalf("attached token failed signature validation: %v", err)
	}
}

func TestWithS3InternalAdminAuth_ZeroExpiry_ZeroTTL(t *testing.T) {
	const k = "propagation-test-signing-key"
	util.GetViper().Set("jwt.filer_signing.key", k)
	defer util.GetViper().Set("jwt.filer_signing.key", "")
	util.GetViper().Set("jwt.filer_signing.expires_after_seconds", 0)

	_, ttl := WithS3InternalAdminAuth(context.Background())
	if ttl != 0 {
		t.Fatalf("expected zero TTL for no-expiry token, got %v", ttl)
	}
}

func TestWithS3InternalAdminAuth_ReplacesInheritedToken(t *testing.T) {
	const k = "propagation-test-signing-key"
	util.GetViper().Set("jwt.filer_signing.key", k)
	defer util.GetViper().Set("jwt.filer_signing.key", "")
	util.GetViper().Set("jwt.filer_signing.expires_after_seconds", 60)

	parent := metadata.NewOutgoingContext(context.Background(), metadata.Pairs(
		"authorization", security.BearerPrefix+"stale-token",
		"x-other", "kept",
	))
	ctx, _ := WithS3InternalAdminAuth(parent)
	md, _ := metadata.FromOutgoingContext(ctx)
	headers := md.Get("authorization")
	if len(headers) != 1 || headers[0] == security.BearerPrefix+"stale-token" {
		t.Fatalf("expected only the fresh token, got %v", headers)
	}
	if got := md.Get("x-other"); len(got) != 1 || got[0] != "kept" {
		t.Fatalf("expected other metadata to be kept, got %v", got)
	}
	parentMD, _ := metadata.FromOutgoingContext(parent)
	if got := parentMD.Get("authorization"); len(got) != 1 || got[0] != security.BearerPrefix+"stale-token" {
		t.Fatalf("parent metadata was modified: %v", got)
	}
}

// Anybody can have the master list an address as an S3 server.
func TestWithListedS3AdminAuth_TokenIsForTheListedServer(t *testing.T) {
	const k = "propagation-test-signing-key"
	util.GetViper().Set("jwt.filer_signing.key", k)
	defer util.GetViper().Set("jwt.filer_signing.key", "")
	util.GetViper().Set("jwt.filer_signing.expires_after_seconds", 60)

	ctx, ttl := WithListedS3AdminAuth(context.Background())
	if ttl != 60*time.Second {
		t.Fatalf("expected 60s TTL, got %v", ttl)
	}
	check := func(address string) error {
		md, _ := metadata.FromOutgoingContext(security.SignForPeer(ctx, address))
		return security.CheckGrpcAdminToken(metadata.NewIncomingContext(context.Background(), md), security.SigningKey(k))
	}
	security.ServePeerAddress("this-s3:18333")
	if err := check("this-s3:18333"); err != nil {
		t.Fatalf("the listed server refuses the token: %v", err)
	}
	if check("rogue:18333") == nil {
		t.Fatal("the token sent to another server is accepted here")
	}
}
