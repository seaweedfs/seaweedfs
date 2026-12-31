package security

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestLoadFilerJwtFromFile(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "security.toml")
	config := `
[jwt]
[jwt.filer_signing]
key = "side-write-key"
expires_after_seconds = 30
[jwt.filer_signing.read]
key = "side-read-key"
expires_after_seconds = 90
`
	if err := os.WriteFile(configFile, []byte(config), 0644); err != nil {
		t.Fatal(err)
	}

	provider, err := LoadFilerJwtFromFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	if provider == nil {
		t.Fatal("config with filer signing keys gave a nil provider")
	}

	for _, tc := range []struct {
		name     string
		isWrite  bool
		signedBy string
		otherKey string
		expires  int64
	}{
		{"read", false, "side-read-key", "side-write-key", 90},
		{"write", true, "side-write-key", "side-read-key", 30},
	} {
		t.Run(tc.name, func(t *testing.T) {
			before := time.Now()
			token := provider(tc.isWrite)
			after := time.Now()
			claims := &SeaweedFilerClaims{}
			if _, err := DecodeJwt(SigningKey(tc.signedBy), token, claims); err != nil {
				t.Fatalf("token does not validate against the %s key: %v", tc.name, err)
			}
			if claims.ExpiresAt == nil {
				t.Fatal("token never expires")
			}
			expiresIn := claims.ExpiresAt.Time
			if expiresIn.Before(before.Add(time.Duration(tc.expires-1)*time.Second)) || expiresIn.After(after.Add(time.Duration(tc.expires+1)*time.Second)) {
				t.Fatalf("token expires at %v, want %ds after %v", expiresIn, tc.expires, before)
			}
			if _, err := DecodeJwt(SigningKey(tc.otherKey), token, &SeaweedFilerClaims{}); err == nil {
				t.Fatal("token also validates against the other access level's key")
			}
		})
	}
}

func TestLoadFilerJwtFromFileWithoutKeys(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "security.toml")
	if err := os.WriteFile(configFile, []byte("[grpc.client]\n"), 0644); err != nil {
		t.Fatal(err)
	}

	provider, err := LoadFilerJwtFromFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	if provider != nil {
		t.Fatal("config without filer signing keys gave a provider")
	}
}

func TestLoadFilerJwtFromFileMissing(t *testing.T) {
	if _, err := LoadFilerJwtFromFile(filepath.Join(t.TempDir(), "none.toml")); err == nil {
		t.Fatal("missing config file loaded without error")
	}
}

func TestLoadFilerJwtFromFilePartialKeys(t *testing.T) {
	readFilerClientKeysEveryCall(t)
	configFile := filepath.Join(t.TempDir(), "security.toml")
	config := `
[jwt.filer_signing.read]
key = "side-read-key"
`
	if err := os.WriteFile(configFile, []byte(config), 0644); err != nil {
		t.Fatal(err)
	}

	globalDir := t.TempDir()
	savedDirectory := util.ConfigurationFileDirectory
	util.ConfigurationFileDirectory = util.DirectoryValueType(globalDir)
	t.Cleanup(func() { util.ConfigurationFileDirectory = savedDirectory })
	globalConfig := filepath.Join(globalDir, "security.toml")
	writeFilerSecurityToml(t, globalConfig, SigningKey(""), SigningKey("global-write-key"))

	provider, err := LoadFilerJwtFromFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	if provider == nil {
		t.Fatal("config with a filer signing key gave a nil provider")
	}

	if _, err := DecodeJwt(SigningKey("global-write-key"), provider(true), &SeaweedFilerClaims{}); err != nil {
		t.Fatalf("write token does not validate against the global write key: %v", err)
	}
	if _, err := DecodeJwt(SigningKey("side-read-key"), provider(false), &SeaweedFilerClaims{}); err != nil {
		t.Fatalf("read token does not validate against the side read key: %v", err)
	}

	// The level taken from the process-wide configuration follows its rotation.
	rotated := testSigningKey(t)
	writeFilerSecurityToml(t, globalConfig, SigningKey(""), rotated)
	if _, err := DecodeJwt(rotated, provider(true), &SeaweedFilerClaims{}); err != nil {
		t.Fatalf("write token does not validate against the rotated global write key: %v", err)
	}
}

func TestLoadFilerJwtFromFileEnvOverride(t *testing.T) {
	configFile := filepath.Join(t.TempDir(), "security.toml")
	config := `
[jwt.filer_signing]
key = "side-write-key"
[jwt.filer_signing.read]
key = "side-read-key"
`
	if err := os.WriteFile(configFile, []byte(config), 0644); err != nil {
		t.Fatal(err)
	}
	t.Setenv("WEED_JWT_FILER_SIGNING_READ_KEY", "env-read-key")

	provider, err := LoadFilerJwtFromFile(configFile)
	if err != nil {
		t.Fatal(err)
	}
	if provider == nil {
		t.Fatal("config with filer signing keys gave a nil provider")
	}

	if _, err := DecodeJwt(SigningKey("env-read-key"), provider(false), &SeaweedFilerClaims{}); err != nil {
		t.Fatalf("read token does not validate against the env override key: %v", err)
	}
	if _, err := DecodeJwt(SigningKey("side-write-key"), provider(true), &SeaweedFilerClaims{}); err != nil {
		t.Fatalf("write token does not validate against the side write key: %v", err)
	}
}

func writeFilerHTTPKeys(t *testing.T, path string, writeKey, readKey SigningKey) {
	t.Helper()
	contents := "[jwt.filer_signing]\nkey = \"" + string(writeKey) + "\"\n" +
		"[jwt.filer_signing.read]\nkey = \"" + string(readKey) + "\"\n"
	if err := os.WriteFile(path, []byte(contents), 0600); err != nil {
		t.Fatal(err)
	}
}

// checkFilerHTTPToken fails unless token is a filer HTTP token signed with
// key, not with other, that expires lifetime seconds from now.
func checkFilerHTTPToken(t *testing.T, token EncodedJwt, key, other SigningKey, lifetime int) {
	t.Helper()
	claims := &SeaweedFilerClaims{}
	if _, err := DecodeJwt(key, token, claims); err != nil || claims.ExpiresAt == nil {
		t.Fatalf("token does not validate against the expected key with an expiry: %v", err)
	}
	remaining := time.Until(claims.ExpiresAt.Time)
	if remaining < time.Duration(lifetime-2)*time.Second || remaining > time.Duration(lifetime)*time.Second {
		t.Fatalf("token expires in %v, want %ds", remaining, lifetime)
	}
	if _, err := DecodeJwt(other, token, &SeaweedFilerClaims{}); err == nil {
		t.Fatal("token also validates against the other key")
	}
}

// TestLoadFilerJwtFromFileFollowsRotation covers filer.sync -a.security and
// -b.security: the provider follows a key rotation in its file without a
// restart, and a file it can no longer read gives no token rather than the
// old key or another configuration's.
func TestLoadFilerJwtFromFileFollowsRotation(t *testing.T) {
	readFilerClientKeysEveryCall(t)
	path := filepath.Join(t.TempDir(), "security.toml")
	oldWrite, oldRead := testSigningKey(t), testSigningKey(t)
	newWrite, newRead := testSigningKey(t), testSigningKey(t)
	writeFilerHTTPKeys(t, path, oldWrite, oldRead)

	provider, err := LoadFilerJwtFromFile(path)
	if err != nil || provider == nil {
		t.Fatalf("got provider=%t err=%v, want a provider", provider != nil, err)
	}
	checkFilerHTTPToken(t, provider(true), oldWrite, newWrite, 10)
	checkFilerHTTPToken(t, provider(false), oldRead, newRead, 60)

	writeFilerHTTPKeys(t, path, newWrite, newRead)
	checkFilerHTTPToken(t, provider(true), newWrite, oldWrite, 10)
	checkFilerHTTPToken(t, provider(false), newRead, oldRead, 60)

	if err := os.WriteFile(path, []byte("[jwt.filer_signing\n"), 0600); err != nil {
		t.Fatal(err)
	}
	if provider(true) != "" || provider(false) != "" {
		t.Fatal("an unreadable file still gave a token")
	}
	writeFilerHTTPKeys(t, path, newWrite, newRead)
	checkFilerHTTPToken(t, provider(true), newWrite, oldWrite, 10)
	if err := os.Remove(path); err != nil {
		t.Fatal(err)
	}
	if provider(true) != "" || provider(false) != "" {
		t.Fatal("a removed file still gave a token")
	}
}
