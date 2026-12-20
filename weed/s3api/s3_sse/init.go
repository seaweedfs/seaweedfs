package s3_sse

import (
	"bytes"
	"encoding/hex"
	"errors"
	"fmt"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/kms"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// ConfigGetter reads a setting the way util.GetViper() does: from
// security.toml, or from its WEED_* environment variable.
type ConfigGetter interface {
	GetString(key string) string
}

// InitOptions selects where Initialize takes the SSE keys from.
type InitOptions struct {
	// FilerClient reaches the filer that may hold the legacy KEK file
	// (/etc/s3/sse_kek). Only used with AllowFilerKEK.
	FilerClient filer_pb.FilerClient
	// AllowFilerKEK resolves the SSE-S3 KEK the way the S3 gateway does,
	// falling back to the legacy filer KEK file when neither s3.sse.kek nor
	// s3.sse.key is set. Without it the KEK must be set in the configuration
	// and the filer is never asked for it.
	AllowFilerKEK bool
	// LoadKMS loads the KMS providers of security.toml [kms] (or WEED_KMS_*),
	// for SSE-KMS decryption. A KMS that fails to load only logs a warning.
	LoadKMS bool
}

// InitResult reports which SSE modes Initialize turned on for the caller.
type InitResult struct {
	// SSES3 is true when an SSE-S3 KEK is configured according to InitOptions
	// (from s3.sse.kek / s3.sse.key, or also /etc/s3/sse_kek when
	// AllowFilerKEK is true).
	SSES3 bool
}

var initState struct {
	sync.Mutex
	fromFiler bool // the global key manager ran InitializeWithFiler
	kms       bool // KMS providers were loaded
}

// Initialize sets up the global SSE-S3 key manager, and the KMS providers
// with LoadKMS, so stored SSE objects can be decrypted. Without AllowFilerKEK,
// Initialize turns SSE-S3 on only when s3.sse.kek or s3.sse.key is explicitly
// set (leaving /etc/s3/sse_kek and any KEK S3 loaded from it untouched).
// Each filer/KMS part is set up once per process: a later call only adds what
// an earlier one left out, and a failed part is tried again by the next call.
func Initialize(opts InitOptions) (InitResult, error) {
	initState.Lock()
	defer initState.Unlock()

	var res InitResult
	km := GetSSES3KeyManager()
	if opts.AllowFilerKEK {
		if !initState.fromFiler {
			if err := km.InitializeWithFiler(opts.FilerClient); err != nil {
				return InitResult{}, err
			}
			initState.fromFiler = true
		}
		res.SSES3 = km.IsConfigured()
	} else {
		v := util.GetViper()
		if HasExplicitSSES3Config(v) {
			key, err := configuredKEK(v)
			if err != nil {
				return InitResult{}, err
			}
			if err := km.InstallConfiguredKEK(key); err != nil {
				return InitResult{}, err
			}
			res.SSES3 = true
		}
	}

	if opts.LoadKMS && !initState.kms {
		// KMS configuration is typically in the S3 config file, which callers
		// other than the S3 gateway do not load: take security.toml [kms] or
		// WEED_KMS_* environment variables.
		loader := kms.NewConfigLoader(util.GetViper())
		if err := loader.LoadConfigurations(); err != nil {
			glog.Warningf("KMS initialization from config failed: %v (SSE-KMS decryption will not be available)", err)
		} else {
			glog.V(0).Infof("KMS initialized from configuration")
		}
		initState.kms = true
	}
	return res, nil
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

// InstallConfiguredKEK makes key the KEK, unless another one is already
// loaded: the S3 gateway in the same process resolves its KEK from the same
// configuration, so a different one is an error rather than a silent switch.
func (km *SSES3KeyManager) InstallConfiguredKEK(key []byte) error {
	if len(key) != SSES3KeySize {
		return errors.New("SSE-S3 KEK must be 32 bytes")
	}
	km.initMu.Lock()
	defer km.initMu.Unlock()
	km.mu.Lock()
	defer km.mu.Unlock()
	if len(km.superKey) > 0 && !bytes.Equal(km.superKey, key) {
		return fmt.Errorf("SSE-S3 KEK from %s/%s differs from the one already loaded in this process", SSES3KEKConfigKey, SSES3KeyConfigKey)
	}
	km.superKey = bytes.Clone(key)
	return nil
}
