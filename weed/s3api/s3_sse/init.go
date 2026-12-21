package s3_sse

import (
	"bytes"
	"encoding/hex"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ConfigGetter reads a setting the way util.GetViper() does: from
// security.toml, or from its WEED_* environment variable.
type ConfigGetter interface {
	GetString(key string) string
}

// NewSSES3KeyManagerFromConfig returns a private SSES3KeyManager loaded from
// s3.sse.kek or s3.sse.key in v (defaulting to util.GetViper()).
// Returns (nil, nil) when neither key is set: it never reads the legacy
// /etc/s3/sse_kek filer file and never touches GetSSES3KeyManager(), so
// gateways neither inherit S3's legacy KEK nor activate a key S3 rejected.
func NewSSES3KeyManagerFromConfig(v ConfigGetter) (*SSES3KeyManager, error) {
	if v == nil {
		v = util.GetViper()
	}
	if !HasExplicitSSES3Config(v) {
		return nil, nil
	}
	key, err := configuredKEK(v)
	if err != nil {
		return nil, err
	}
	km := NewSSES3KeyManager()
	km.superKey = bytes.Clone(key)
	return km, nil
}

// HasExplicitSSES3Config reports whether the SSE-S3 KEK is set in the
// configuration (s3.sse.kek or s3.sse.key), rather than left to the legacy
// filer KEK file.
func HasExplicitSSES3Config(v ConfigGetter) bool {
	return v.GetString(SSES3KEKConfigKey) != "" || v.GetString(SSES3KeyConfigKey) != ""
}

// configuredKEK returns the KEK that s3.sse.kek or s3.sse.key sets, or nil
// when neither is set.
func configuredKEK(v ConfigGetter) ([]byte, error) {
	cfgKEK := v.GetString(SSES3KEKConfigKey) // hex-encoded, drop-in for filer file
	cfgKey := v.GetString(SSES3KeyConfigKey) // any string, HKDF-derived
	switch {
	case cfgKEK != "" && cfgKey != "":
		return nil, fmt.Errorf("only one of %s and %s may be set, not both", SSES3KEKConfigKey, SSES3KeyConfigKey)
	case cfgKEK != "":
		key, err := hex.DecodeString(cfgKEK)
		if err != nil {
			return nil, fmt.Errorf("invalid %s: must be hex-encoded: %w", SSES3KEKConfigKey, err)
		}
		if len(key) != SSES3KeySize {
			return nil, fmt.Errorf("invalid %s: must be %d bytes (%d hex chars), got %d bytes",
				SSES3KEKConfigKey, SSES3KeySize, SSES3KeySize*2, len(key))
		}
		return key, nil
	case cfgKey != "":
		return deriveKeyFromSecret(cfgKey)
	}
	return nil, nil
}
