package local

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/spf13/viper"
)

type mapConfig map[string]interface{}

func (c mapConfig) Get(key string) interface{}               { return c[key] }
func (c mapConfig) GetString(key string) string              { s, _ := c[key].(string); return s }
func (c mapConfig) GetBool(key string) bool                  { b, _ := c[key].(bool); return b }
func (c mapConfig) GetInt(key string) int                    { i, _ := c[key].(int); return i }
func (c mapConfig) GetStringSlice(key string) []string       { return nil }
func (c mapConfig) SetDefault(key string, value interface{}) {}

const (
	keyA = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
	keyB = "1f1e1d1c1b1a191817161514131211100f0e0d0c0b0a09080706050403020100"
)

var testContext = map[string]string{"aws:s3:arn": "arn:aws:s3:::bucket/object"}

func jsonConfig(t *testing.T, s string) mapConfig {
	t.Helper()
	s = strings.NewReplacer("KEY_A", keyA, "KEY_B", keyB).Replace(s)
	var c mapConfig
	if err := json.Unmarshal([]byte(s), &c); err != nil {
		t.Fatalf("parse %s: %v", s, err)
	}
	return c
}

func newProvider(t *testing.T, c mapConfig) kms.KMSProvider {
	t.Helper()
	p, err := NewLocalKMSProvider(c)
	if err != nil {
		t.Fatalf("NewLocalKMSProvider: %v", err)
	}
	return p
}

func wrap(t *testing.T, p kms.KMSProvider, keyID string) *kms.GenerateDataKeyResponse {
	t.Helper()
	resp, err := p.GenerateDataKey(context.Background(), &kms.GenerateDataKeyRequest{
		KeyID:             keyID,
		KeySpec:           kms.KeySpecAES256,
		EncryptionContext: testContext,
	})
	if err != nil {
		t.Fatalf("GenerateDataKey(%q): %v", keyID, err)
	}
	return resp
}

func hasCode(err error, code string) bool {
	var kmsErr *kms.KMSError
	return errors.As(err, &kmsErr) && kmsErr.Code == code
}

func unwrap(t *testing.T, p kms.KMSProvider, resp *kms.GenerateDataKeyResponse) []byte {
	t.Helper()
	out, err := p.Decrypt(context.Background(), &kms.DecryptRequest{
		CiphertextBlob:    resp.CiphertextBlob,
		EncryptionContext: testContext,
	})
	if err != nil {
		t.Fatalf("Decrypt: %v", err)
	}
	return out.Plaintext
}

func TestConfiguredKeySurvivesRestart(t *testing.T) {
	cfg := `{"keys": [{"key_id": "customer-a", "key_material": "KEY_A", "aliases": ["customer-a"]}]}`

	before := newProvider(t, jsonConfig(t, cfg))
	resp := wrap(t, before, "alias/customer-a")
	if resp.KeyID != "customer-a" {
		t.Fatalf("data key wrapped by %q, want customer-a", resp.KeyID)
	}
	plaintext := append([]byte(nil), resp.Plaintext...)
	before.Close()

	after := newProvider(t, jsonConfig(t, cfg))
	if got := unwrap(t, after, resp); !bytes.Equal(got, plaintext) {
		t.Fatal("a new provider from the same config unwrapped a different data key")
	}
}

func TestConfiguredKeysFromTOMLKeepTheirCase(t *testing.T) {
	v := viper.New()
	v.SetConfigType("toml")
	raw, _ := hex.DecodeString(keyB)
	toml := `
[kms.providers.local]
type = "local"

[[kms.providers.local.keys]]
key_id = "Customer-A"
key_material = "` + keyA + `"

[[kms.providers.local.keys]]
key_id = "Customer-B"
key_material = "` + base64.StdEncoding.EncodeToString(raw) + `"
aliases = ["Customer-B"]
`
	if err := v.ReadConfig(strings.NewReader(toml)); err != nil {
		t.Fatal(err)
	}
	providers := v.GetStringMap("kms")["providers"].(map[string]interface{})
	p := newProvider(t, mapConfig(providers["local"].(map[string]interface{})))

	fromSub, err := NewLocalKMSProvider(v.Sub("kms.providers.local"))
	if err != nil {
		t.Fatalf("NewLocalKMSProvider(viper): %v", err)
	}
	fromProxy, err := NewLocalKMSProvider(util.NewViperProxy(v.Sub("kms.providers.local")))
	if err != nil {
		t.Fatalf("NewLocalKMSProvider(proxy): %v", err)
	}

	for name, p := range map[string]kms.KMSProvider{"map": p, "viper": fromSub, "proxy": fromProxy} {
		id, err := p.GetKeyID(context.Background(), "Customer-A")
		if err != nil || id != "Customer-A" {
			t.Fatalf("%s: GetKeyID(Customer-A) = %q, %v", name, id, err)
		}
		if resp := wrap(t, p, "alias/Customer-B"); resp.KeyID != "Customer-B" {
			t.Fatalf("%s: alias/Customer-B names %q, want Customer-B", name, resp.KeyID)
		}
	}
}

func TestOnDemandWithKeysIsRejectedFromTOML(t *testing.T) {
	v := viper.New()
	v.SetConfigType("toml")
	toml := `
[kms.providers.local]
type = "local"
enableOnDemandCreate = true

[[kms.providers.local.keys]]
key_id = "a"
key_material = "` + keyA + `"
`
	if err := v.ReadConfig(strings.NewReader(toml)); err != nil {
		t.Fatal(err)
	}
	cfg := v.GetStringMap("kms")["providers"].(map[string]interface{})["local"].(map[string]interface{})

	manager := kms.GetKMSManager()
	const name = "local-toml-on-demand-test"
	if err := manager.AddKMSProvider(name, &kms.KMSConfig{Provider: "local", Config: cfg}); err == nil {
		manager.RemoveKMSProvider(name)
		t.Fatal("enableOnDemandCreate with keys accepted from TOML")
	}
}

func TestLookupsCreateNoKeys(t *testing.T) {
	lost := wrap(t, newProvider(t, jsonConfig(t, `{"enableOnDemandCreate": true}`)), "lost-key")
	p := newProvider(t, jsonConfig(t, `{"enableOnDemandCreate": true}`)).(*LocalKMSProvider)
	before := len(p.keys)

	ctx := context.Background()
	_, decryptErr := p.Decrypt(ctx, &kms.DecryptRequest{CiphertextBlob: lost.CiphertextBlob, EncryptionContext: testContext})
	_, describeErr := p.DescribeKey(ctx, &kms.DescribeKeyRequest{KeyID: "unknown"})
	_, keyIDErr := p.GetKeyID(ctx, "unknown")
	for name, err := range map[string]error{"Decrypt": decryptErr, "DescribeKey": describeErr, "GetKeyID": keyIDErr} {
		if !hasCode(err, kms.ErrCodeNotFoundException) {
			t.Errorf("%s of an unknown key = %v, want NotFoundException", name, err)
		}
	}
	if n := len(p.keys); n != before {
		t.Errorf("lookups of unknown keys added %d keys", n-before)
	}
}

type plainConfig struct{}

func (plainConfig) GetString(string) string                  { return "" }
func (plainConfig) GetBool(string) bool                      { return false }
func (plainConfig) GetInt(string) int                        { return 0 }
func (plainConfig) GetStringSlice(string) []string           { return nil }
func (plainConfig) SetDefault(key string, value interface{}) {}

func TestConfigWithoutKeyLookupIsRejected(t *testing.T) {
	if _, err := NewLocalKMSProvider(plainConfig{}); err == nil {
		t.Fatal("a configuration the keys can't be read from was accepted")
	}
}

func TestConfiguredKeysThroughKMSManager(t *testing.T) {
	cfg := jsonConfig(t, `{"keys": [{"key_id": "customer-a", "key_material": "KEY_A"}]}`)
	manager := kms.GetKMSManager()
	const name = "local-configured-keys-test"
	if err := manager.AddKMSProvider(name, &kms.KMSConfig{Provider: "local", Config: cfg}); err != nil {
		t.Fatal(err)
	}
	defer manager.RemoveKMSProvider(name)

	p, err := manager.GetKMSProviderByName(name)
	if err != nil {
		t.Fatal(err)
	}
	if resp := wrap(t, p, "customer-a"); resp.KeyID != "customer-a" {
		t.Fatalf("customer-a names %q", resp.KeyID)
	}
}

func TestHexAndBase64NameTheSameKey(t *testing.T) {
	raw, _ := hex.DecodeString(keyA)
	fromHex := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}]}`))
	fromBase64 := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "`+base64.StdEncoding.EncodeToString(raw)+`"}]}`))

	fromSecretFile := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A\n"}]}`))

	resp := wrap(t, fromHex, "a")
	if got := unwrap(t, fromBase64, resp); !bytes.Equal(got, resp.Plaintext) {
		t.Fatal("hex and base64 forms of the same material gave different keys")
	}
	if got := unwrap(t, fromSecretFile, resp); !bytes.Equal(got, resp.Plaintext) {
		t.Fatal("hex material ending in a newline gave a different key")
	}
}

func TestKeyMaterialFromTheEnvironment(t *testing.T) {
	// a Secret file's trailing newline comes through secretKeyRef too
	t.Setenv("SEAWEEDFS_TEST_KMS_MATERIAL", keyA+"\n")
	fromEnv := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS_TEST_KMS_MATERIAL}"}]}`))
	literal := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}]}`))

	resp := wrap(t, literal, "a")
	if got := unwrap(t, fromEnv, resp); !bytes.Equal(got, resp.Plaintext) {
		t.Fatal("material read from the environment gave a different key")
	}
}

func TestConfiguredKeysLeaveNoGeneratedFallback(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}]}`))

	for _, keyID := range []string{"", "unknown"} {
		_, err := p.GenerateDataKey(context.Background(), &kms.GenerateDataKeyRequest{
			KeyID:   keyID,
			KeySpec: kms.KeySpecAES256,
		})
		if !hasCode(err, kms.ErrCodeNotFoundException) {
			t.Errorf("GenerateDataKey(%q) = %v, want NotFoundException", keyID, err)
		}
	}
}

func TestConfiguredAWSS3AliasServesRequestsNamingNoKey(t *testing.T) {
	cfg := `{"keys": [{"key_id": "a", "key_material": "KEY_A"}, {"key_id": "b", "key_material": "KEY_B", "aliases": ["aws/s3"]}]}`
	p := newProvider(t, jsonConfig(t, cfg))

	for _, keyID := range []string{"", "alias/aws/s3"} {
		resp := wrap(t, p, keyID)
		if resp.KeyID != "b" {
			t.Errorf("GenerateDataKey(%q) wrapped by %q, want b", keyID, resp.KeyID)
		}
		if got := unwrap(t, newProvider(t, jsonConfig(t, cfg)), resp); !bytes.Equal(got, resp.Plaintext) {
			t.Errorf("GenerateDataKey(%q): a new provider from the same config unwrapped a different data key", keyID)
		}
	}
}

func TestKeyARNsResolve(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "customer-a", "key_material": "KEY_A", "aliases": ["a"]}]}`))
	desc, err := p.DescribeKey(context.Background(), &kms.DescribeKeyRequest{KeyID: "customer-a"})
	if err != nil {
		t.Fatal(err)
	}

	for _, keyID := range []string{desc.ARN, "arn:aws:kms:local:000000000000:alias/a"} {
		if resp := wrap(t, p, keyID); resp.KeyID != "customer-a" {
			t.Errorf("GenerateDataKey(%q) used key %q, want customer-a", keyID, resp.KeyID)
		}
	}
}

func TestKeysConfiguredAsARNs(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "arn:aws:kms:local:000000000000:key/a", "key_material": "KEY_A",
		"aliases": ["arn:aws:kms:local:000000000000:alias/aws/s3"]}]}`))

	for _, keyID := range []string{"", "a", "alias/aws/s3"} {
		resp := wrap(t, p, keyID)
		if resp.KeyID != "a" {
			t.Fatalf("GenerateDataKey(%q) used key %q, want a", keyID, resp.KeyID)
		}
		unwrap(t, p, resp)
	}
}

func TestEmptyKeyARNNamesNoKey(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": ["aws/s3"]}]}`))
	_, err := p.GenerateDataKey(context.Background(), &kms.GenerateDataKeyRequest{
		KeyID:   "arn:aws:kms:local:000000000000:key/",
		KeySpec: kms.KeySpecAES256,
	})
	if !hasCode(err, kms.ErrCodeNotFoundException) {
		t.Fatalf("GenerateDataKey of an ARN with no key ID = %v, want NotFoundException", err)
	}
}

func TestClosedKeyWrapsNothing(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}]}`)).(*LocalKMSProvider)
	key, err := p.getKey("a")
	if err != nil {
		t.Fatal(err)
	}
	p.Close()

	if blob, err := p.encryptDataKey(make([]byte, 32), key, testContext); err == nil {
		t.Fatalf("a key closed after its lookup wrapped a data key: %s", blob)
	}
}

func TestInvalidKeyConfig(t *testing.T) {
	short := base64.StdEncoding.EncodeToString(make([]byte, 16))
	t.Setenv("SEAWEEDFS_TEST_KMS_EMPTY", "")
	t.Setenv("SEAWEEDFS_TEST_KMS_SHORT", short)
	t.Setenv("SEAWEEDFS_TEST_KMS_MATERIAL", keyA)
	cases := map[string]string{
		"missing key_id":              `{"keys": [{"key_material": "KEY_A"}]}`,
		"alias as key_id":             `{"keys": [{"key_id": "alias/a", "key_material": "KEY_A"}]}`,
		"missing key_material":        `{"keys": [{"key_id": "a"}]}`,
		"short key_material":          `{"keys": [{"key_id": "a", "key_material": "` + short + `"}]}`,
		"64 characters, not hex":      `{"keys": [{"key_id": "a", "key_material": "` + strings.Repeat("g", 64) + `"}]}`,
		"not base64":                  `{"keys": [{"key_id": "a", "key_material": "not a key"}]}`,
		"duplicate key_id":            `{"keys": [{"key_id": "a", "key_material": "KEY_A"}, {"key_id": "a", "key_material": "KEY_B"}]}`,
		"alias of another key":        `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": ["x"]}, {"key_id": "b", "key_material": "KEY_B", "aliases": ["alias/x"]}]}`,
		"alias listed twice":          `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": ["x", "alias/x"]}]}`,
		"keys not a list":             `{"keys": {"a": "KEY_A"}}`,
		"aliases not strings":         `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": [1]}]}`,
		"empty alias":                 `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": [""]}]}`,
		"blank alias":                 `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": [" "]}]}`,
		"alias with spaces":           `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": ["x "]}]}`,
		"blank key_id":                `{"keys": [{"key_id": "  ", "key_material": "KEY_A"}]}`,
		"key_id with spaces":          `{"keys": [{"key_id": " a", "key_material": "KEY_A"}]}`,
		"key_id not a string":         `{"keys": [{"key_id": 1, "key_material": "KEY_A"}]}`,
		"material not a string":       `{"keys": [{"key_id": "a", "key_material": 1}]}`,
		"on-demand with keys":         `{"enableOnDemandCreate": true, "keys": [{"key_id": "a", "key_material": "KEY_A"}]}`,
		"empty keys":                  `{"keys": []}`,
		"material as key_id":          `{"keys": [{"key_id": "KEY_A"}]}`,
		"material as key_id, newline": `{"keys": [{"key_id": "KEY_A\n", "key_material": "KEY_B"}]}`,
		"key_id an empty ARN":         `{"keys": [{"key_id": "arn:aws:kms:local:000000000000:key/", "key_material": "KEY_A"}]}`,
		"alias a key ARN":             `{"keys": [{"key_id": "a", "key_material": "KEY_A", "aliases": ["arn:aws:kms:local:000000000000:key/b"]}]}`,
		"material as key_id, twice":   `{"keys": [{"key_id": "KEY_A", "key_material": "KEY_B"}, {"key_id": "KEY_A", "key_material": "KEY_B"}]}`,
		"material as alias, twice":    `{"keys": [{"key_id": "a", "key_material": "KEY_B", "aliases": ["KEY_A", "KEY_A"]}]}`,
		"material as alias key_id":    `{"keys": [{"key_id": "alias/KEY_A", "key_material": "KEY_B"}]}`,
		"unset variable":              `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS_TEST_KMS_UNSET}"}]}`,
		"empty variable":              `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS_TEST_KMS_EMPTY}"}]}`,
		"short variable":              `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS_TEST_KMS_SHORT}"}]}`,
		"malformed reference":         `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS-TEST-KMS-MATERIAL}"}]}`,
		"unclosed reference":          `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS_TEST_KMS_MATERIAL"}]}`,
		"variable and an unset one":   `{"keys": [{"key_id": "a", "key_material": "${SEAWEEDFS_TEST_KMS_MATERIAL}${SEAWEEDFS_TEST_KMS_UNSET}"}]}`,
	}
	for name, cfg := range cases {
		t.Run(name, func(t *testing.T) {
			_, err := NewLocalKMSProvider(jsonConfig(t, cfg))
			if err == nil {
				t.Fatal("config accepted")
			}
			if strings.Contains(err.Error(), keyA) || strings.Contains(err.Error(), keyB) {
				t.Fatalf("error carries key material: %v", err)
			}
		})
	}
}

func TestFailedLoadClearsLoadedKeys(t *testing.T) {
	p := &LocalKMSProvider{keys: make(map[string]*LocalKey)}
	if err := p.loadConfig(jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}, {"key_id": "b", "key_material": "typo"}]}`)); err == nil {
		t.Fatal("config accepted")
	}
	if len(p.keys) != 0 {
		t.Fatalf("a failed load left %d keys in the provider", len(p.keys))
	}
}

func TestRefusedKeyIsCleared(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}]}`)).(*LocalKMSProvider)
	material, _ := hex.DecodeString(keyB)
	if err := p.registerKey(newLocalKey("a", "", material, kms.KeyOriginExternal, nil)); err == nil {
		t.Fatal("a second key a was registered")
	}
	if !bytes.Equal(material, make([]byte, 32)) {
		t.Fatal("the refused key's material wasn't cleared")
	}
}

func TestCreateKeyKeepsConfiguredAliases(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "customer-a", "key_material": "KEY_A", "aliases": ["a"]}]}`)).(*LocalKMSProvider)
	if _, err := p.CreateKey("test", []string{"a"}); err == nil {
		t.Fatal("CreateKey took an alias of a configured key")
	}
	if resp := wrap(t, p, "alias/a"); resp.KeyID != "customer-a" {
		t.Fatalf("alias/a names %q, want customer-a", resp.KeyID)
	}
}

func TestCreateKeyWithIDRefusesTakenIDs(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "configured", "key_material": "KEY_A", "aliases": ["a"]}]}`)).(*LocalKMSProvider)
	if _, err := p.CreateKeyWithID("generated", "test"); err != nil {
		t.Fatal(err)
	}
	for _, keyID := range []string{"configured", "generated"} {
		if _, err := p.CreateKeyWithID(keyID, "test"); err == nil {
			t.Errorf("CreateKeyWithID took the key ID %q, which a key already has", keyID)
		}
	}
	if key, err := p.getKey("configured"); err != nil || key.Origin != kms.KeyOriginExternal {
		t.Fatalf("CreateKeyWithID replaced a configured key: %v", err)
	}
}

func TestOnDemandKeyIsNotReplaced(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"enableOnDemandCreate": true}`)).(*LocalKMSProvider)
	resp := wrap(t, p, "bucket-key")

	if _, err := p.createOnDemandKey("bucket-key"); err != nil {
		t.Fatal(err)
	}
	if got := unwrap(t, p, resp); !bytes.Equal(got, resp.Plaintext) {
		t.Fatal("a second create replaced the key a data key was wrapped under")
	}
}

func TestOnDemandAliasGetsAGeneratedKeyID(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"enableOnDemandCreate": true}`))
	for created, other := range map[string]string{
		"alias/bucket": "arn:aws:kms:local:000000000000:alias/bucket",
		"arn:aws:kms:local:000000000000:alias/bucket-arn": "alias/bucket-arn",
	} {
		resp := wrap(t, p, created)
		if strings.Contains(resp.KeyID, "bucket") {
			t.Fatalf("%s created a key whose ID is taken from the alias: %s", created, resp.KeyID)
		}
		if got := wrap(t, p, other).KeyID; got != resp.KeyID {
			t.Fatalf("%s names %s, want the key %s created, %s", other, got, created, resp.KeyID)
		}
	}
}

func TestCreateKeyAliases(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{}`)).(*LocalKMSProvider)
	created, err := p.CreateKey("test", []string{"arn:aws:kms:local:000000000000:alias/x"})
	if err != nil {
		t.Fatal(err)
	}
	if resp := wrap(t, p, "alias/x"); resp.KeyID != created.KeyID {
		t.Fatalf("alias/x names %s, want %s", resp.KeyID, created.KeyID)
	}
	for _, alias := range []string{"", " ", "alias/"} {
		if _, err := p.CreateKey("test", []string{alias}); err == nil {
			t.Errorf("CreateKey took the alias %q", alias)
		}
	}
}

func TestCreateKeyWithIDTakesAnARN(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{}`)).(*LocalKMSProvider)
	arn := "arn:aws:kms:local:000000000000:key/customer-a"
	if _, err := p.CreateKeyWithID(arn, "test"); err != nil {
		t.Fatal(err)
	}
	for _, keyID := range []string{arn, "customer-a"} {
		if got, err := p.GetKeyID(context.Background(), keyID); err != nil || got != "customer-a" {
			t.Errorf("GetKeyID(%q) = %q, %v, want customer-a", keyID, got, err)
		}
	}
	if _, err := p.CreateKeyWithID(arn[:strings.LastIndex(arn, "/")+1]+arn, "test"); err == nil {
		t.Error("CreateKeyWithID took an ARN of an ARN, which no request can name")
	}
}

func TestKeyARNNamesNoAlias(t *testing.T) {
	for _, cfg := range []string{
		`{"keys": [{"key_id": "customer-a", "key_material": "KEY_A", "aliases": ["a"]}]}`,
		`{"enableOnDemandCreate": true}`,
	} {
		p := newProvider(t, jsonConfig(t, cfg)).(*LocalKMSProvider)
		before := len(p.keys)
		_, err := p.GenerateDataKey(context.Background(), &kms.GenerateDataKeyRequest{
			KeyID:   "arn:aws:kms:local:000000000000:key/alias/a",
			KeySpec: kms.KeySpecAES256,
		})
		if !hasCode(err, kms.ErrCodeNotFoundException) {
			t.Fatalf("%s: GenerateDataKey of a key ARN spelling an alias = %v, want NotFoundException", cfg, err)
		}
		if len(p.keys) != before {
			t.Fatalf("%s: a key ARN spelling an alias created a key", cfg)
		}
	}
}

func TestOnDemandKeyByARN(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"enableOnDemandCreate": true}`))
	resp := wrap(t, p, "arn:aws:kms:local:000000000000:key/bucket-key")
	if resp.KeyID != "bucket-key" {
		t.Fatalf("on-demand key from an ARN has ID %q, want bucket-key", resp.KeyID)
	}
	if again := wrap(t, p, "bucket-key"); again.KeyID != "bucket-key" {
		t.Fatalf("GenerateDataKey(bucket-key) used key %q", again.KeyID)
	}
	unwrap(t, p, resp)
}

func TestDecryptKeepsAKeyARNTheCiphertextNames(t *testing.T) {
	arn := "arn:aws:kms:local:000000000000:key/a"
	material, err := decodeKeyMaterial(keyA)
	if err != nil {
		t.Fatal(err)
	}
	legacyKey := newLocalKey(arn, "", material, kms.KeyOriginExternal, nil)
	legacy := &LocalKMSProvider{keys: map[string]*LocalKey{arn: legacyKey}}
	legacyBlob, err := legacy.encryptDataKey(make([]byte, 32), legacyKey, testContext)
	if err != nil {
		t.Fatal(err)
	}

	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "`+arn+`", "key_material": "KEY_A"}]}`))
	for want, blob := range map[string][]byte{arn: legacyBlob, "a": wrap(t, p, arn).CiphertextBlob} {
		resp, err := p.Decrypt(context.Background(), &kms.DecryptRequest{CiphertextBlob: blob, EncryptionContext: testContext})
		if err != nil {
			t.Fatal(err)
		}
		if resp.KeyID != want {
			t.Errorf("Decrypt returned key %q, want %q", resp.KeyID, want)
		}
	}
}

func TestDecryptRejectsMismatchedContextKeyWithEmptyValue(t *testing.T) {
	p := newProvider(t, jsonConfig(t, `{"keys": [{"key_id": "a", "key_material": "KEY_A"}]}`))
	ctx := context.Background()

	encCtx := map[string]string{"tenant": ""}
	resp, err := p.GenerateDataKey(ctx, &kms.GenerateDataKeyRequest{
		KeyID:             "a",
		KeySpec:           kms.KeySpecAES256,
		EncryptionContext: encCtx,
	})
	if err != nil {
		t.Fatalf("GenerateDataKey: %v", err)
	}

	// Exact context must decrypt.
	out, err := p.Decrypt(ctx, &kms.DecryptRequest{
		CiphertextBlob:    resp.CiphertextBlob,
		EncryptionContext: map[string]string{"tenant": ""},
	})
	if err != nil {
		t.Fatalf("Decrypt with matching context: %v", err)
	}
	if !bytes.Equal(out.Plaintext, resp.Plaintext) {
		t.Fatal("Decrypt returned mismatched plaintext")
	}

	// Different keys with the same map length must be rejected even though the stored value is empty.
	for _, wrongCtx := range []map[string]string{
		{"other": "attacker"},
		{"other": ""},
	} {
		_, err = p.Decrypt(ctx, &kms.DecryptRequest{
			CiphertextBlob:    resp.CiphertextBlob,
			EncryptionContext: wrongCtx,
		})
		if !hasCode(err, kms.ErrCodeInvalidCiphertext) {
			t.Fatalf("Decrypt with mismatched context %v = %v, want InvalidCiphertextException", wrongCtx, err)
		}
	}
}
