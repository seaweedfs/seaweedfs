package openbao

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"slices"
	"testing"

	seaweedkms "github.com/seaweedfs/seaweedfs/weed/kms"
)

// recordTransit returns a provider and the paths of the requests it has sent.
func recordTransit(t *testing.T) (*OpenBaoKMSProvider, func() []string) {
	t.Helper()
	t.Setenv("VAULT_AGENT_ADDR", "")
	paths := make(chan string, 16)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		paths <- r.URL.EscapedPath()
		w.Header().Set("Content-Type", "application/json")
		json.NewEncoder(w).Encode(map[string]any{"data": map[string]any{
			"ciphertext": "vault:v1:c2VhbGVk",
			"plaintext":  base64.StdEncoding.EncodeToString(make([]byte, 32)),
			"type":       "aes256-gcm96",
		}})
	}))
	t.Cleanup(server.Close)
	provider, err := NewOpenBaoKMSProvider(mapConfig{"address": server.URL, "token": "token"})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { provider.Close() })
	return provider.(*OpenBaoKMSProvider), func() (sent []string) {
		for len(paths) > 0 {
			sent = append(sent, <-paths)
		}
		return sent
	}
}

func generate(p *OpenBaoKMSProvider, keyID string) error {
	_, err := p.GenerateDataKey(context.Background(), &seaweedkms.GenerateDataKeyRequest{KeyID: keyID, KeySpec: seaweedkms.KeySpecAES256})
	return err
}

func decrypt(t *testing.T, p *OpenBaoKMSProvider, keyID string) error {
	t.Helper()
	envelope, err := seaweedkms.CreateEnvelope("openbao", keyID, "vault:v1:c2VhbGVk", nil)
	if err != nil {
		t.Fatal(err)
	}
	resp, err := p.Decrypt(context.Background(), &seaweedkms.DecryptRequest{CiphertextBlob: envelope})
	if err == nil && resp.KeyID != keyID {
		t.Errorf("decrypted with key %q, want %q as stored", resp.KeyID, keyID)
	}
	return err
}

func describe(p *OpenBaoKMSProvider, keyID string) error {
	_, err := p.DescribeKey(context.Background(), &seaweedkms.DescribeKeyRequest{KeyID: keyID})
	return err
}

func TestKeyIDIsOneTransitKeyName(t *testing.T) {
	p, sent := recordTransit(t)
	for keyID, segment := range map[string]string{
		"my-key": "my-key", "my.key_1": "my.key_1", "a..b": "a..b", "...": "...",
		"%2e%2e%2fkeys": "%252e%252e%252fkeys", "k?list=true#x": "k%3Flist=true%23x",
	} {
		err := errors.Join(generate(p, keyID), decrypt(t, p, keyID), describe(p, keyID))
		want := []string{"/v1/transit/encrypt/" + segment, "/v1/transit/decrypt/" + segment, "/v1/transit/keys/" + segment}
		if got := sent(); err != nil || !slices.Equal(got, want) {
			t.Errorf("key %q: %v, sent %q, want %q", keyID, err, got, want)
		}
	}
	for _, keyID := range []string{
		".", "..", "../keys/other", "../../sys/health", "../../../../other", "a/b", "a/..", "/", `a\b`, `..\keys`,
		"alias/aws/s3", "other/../../encrypt/my-key",
	} {
		for call, err := range map[string]error{"encrypt": generate(p, keyID), "decrypt": decrypt(t, p, keyID), "keys": describe(p, keyID)} {
			var kmsErr *seaweedkms.KMSError
			if !errors.As(err, &kmsErr) || kmsErr.Code != seaweedkms.ErrCodeNotFoundException {
				t.Errorf("%s with key %q: %v, want %s", call, keyID, err, seaweedkms.ErrCodeNotFoundException)
			}
		}
		if got := sent(); len(got) != 0 {
			t.Errorf("key %q was sent to %q", keyID, got)
		}
	}
}

// Such IDs were cleaned to the key name when the object was written.
func TestStoredKeyIDOfOneNameStillDecrypts(t *testing.T) {
	p, sent := recordTransit(t)
	for _, keyID := range []string{"my-key/", "./my-key", "/my-key", "a/../my-key"} {
		if err := decrypt(t, p, keyID); err != nil {
			t.Errorf("decrypt with key %q: %v", keyID, err)
		}
		if got := sent(); !slices.Equal(got, []string{"/v1/transit/decrypt/my-key"}) {
			t.Errorf("key %q was sent to %q", keyID, got)
		}
		if err := generate(p, keyID); err == nil || len(sent()) != 0 {
			t.Errorf("a new data key was made under %q", keyID)
		}
	}
}
