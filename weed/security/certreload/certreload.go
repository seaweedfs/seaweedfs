// Package certreload provides a reloadable PEM certificate provider for
// both TLS servers (weed/security) and TLS clients
// (weed/util/http/client). It re-reads cert/key/CA files on a timer and
// can be forced to reload immediately (e.g. on SIGHUP) without restarting
// the process.
//
// Lives in its own subpackage because weed/security already imports
// weed/util/http/client (for LoadHTTPClientFromFile).
package certreload

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"fmt"
	"os"
	"time"

	"google.golang.org/grpc/credentials/tls/certprovider"
)

// RefreshIntervalEnv names an environment variable that overrides the
// refresh cadence. Accepts any time.ParseDuration value (e.g. "30m",
// "500ms"). Primarily a hook for integration tests that need rotation
// to complete in seconds, but also useful in production when paired
// with short-lived certs (e.g. Vault-issued).
const RefreshIntervalEnv = "WEED_TLS_CERT_REFRESH_INTERVAL"

// DefaultRefreshInterval is the cadence at which the provider re-reads
// cert/key files from disk. The hot path (KeyMaterial() on each TLS
// handshake) returns the cached material, so it stays cheap.
//
// 5 hours matches the prior constant used for gRPC mTLS. Resolved once
// at process start from RefreshIntervalEnv if set.
var DefaultRefreshInterval = resolveRefreshInterval(5 * time.Hour)

func resolveRefreshInterval(fallback time.Duration) time.Duration {
	if s := os.Getenv(RefreshIntervalEnv); s != "" {
		if d, err := time.ParseDuration(s); err == nil && d > 0 {
			return d
		}
	}
	return fallback
}

// NewServerGetCertificate returns a callback suitable for
// tls.Config.GetCertificate. It reloads certFile and keyFile from disk
// on each refresh tick, and immediately on SIGHUP, so rotated certs
// (e.g. from k8s cert-manager) are picked up without a restart. Caller
// should Close() the returned provider at shutdown.
func NewServerGetCertificate(certFile, keyFile string) (func(*tls.ClientHelloInfo) (*tls.Certificate, error), certprovider.Provider, error) {
	return newServerGetCertificate(certFile, keyFile, DefaultRefreshInterval)
}

func newServerGetCertificate(certFile, keyFile string, refresh time.Duration) (func(*tls.ClientHelloInfo) (*tls.Certificate, error), certprovider.Provider, error) {
	provider, err := newProvider(certFile, keyFile, refresh)
	if err != nil {
		return nil, nil, err
	}
	get := func(hello *tls.ClientHelloInfo) (*tls.Certificate, error) {
		// KeyMaterial reads the files on first use; later calls return the
		// cached material until the next refresh.
		ctx := context.Background()
		if hello != nil {
			ctx = hello.Context()
		}
		return current(ctx, provider, certFile)
	}
	return get, provider, nil
}

// NewClientGetCertificate returns a callback suitable for
// tls.Config.GetClientCertificate. Fires per TLS handshake, so long-lived
// HTTPS clients (FUSE mount, backup, filer→volume, etc.) pick up rotated
// client mTLS certs as pooled connections recycle, and immediately after
// a SIGHUP.
func NewClientGetCertificate(certFile, keyFile string) (func(*tls.CertificateRequestInfo) (*tls.Certificate, error), certprovider.Provider, error) {
	return newClientGetCertificate(certFile, keyFile, DefaultRefreshInterval)
}

func newClientGetCertificate(certFile, keyFile string, refresh time.Duration) (func(*tls.CertificateRequestInfo) (*tls.Certificate, error), certprovider.Provider, error) {
	provider, err := newProvider(certFile, keyFile, refresh)
	if err != nil {
		return nil, nil, err
	}
	get := func(cri *tls.CertificateRequestInfo) (*tls.Certificate, error) {
		ctx := context.Background()
		if cri != nil {
			ctx = cri.Context()
		}
		return current(ctx, provider, certFile)
	}
	return get, provider, nil
}

func newProvider(certFile, keyFile string, refresh time.Duration) (certprovider.Provider, error) {
	if certFile == "" || keyFile == "" {
		return nil, fmt.Errorf("both certFile and keyFile are required")
	}
	provider, err := NewProvider(Options{
		CertFile:        certFile,
		KeyFile:         keyFile,
		RefreshDuration: refresh,
	})
	if err != nil {
		return nil, fmt.Errorf("certreload.NewProvider: %w", err)
	}
	return provider, nil
}

func current(ctx context.Context, provider certprovider.Provider, certFile string) (*tls.Certificate, error) {
	km, err := provider.KeyMaterial(ctx)
	if err != nil {
		return nil, err
	}
	if km == nil || len(km.Certs) == 0 {
		return nil, fmt.Errorf("no TLS key material available for %s", certFile)
	}
	cert := km.Certs[0]
	return &cert, nil
}

// AttachReloadingClientCAs configures base.ClientCAs and base.GetConfigForClient
// from a reloadable CA bundle so HTTPS servers pick up rotated client CAs on
// each refresh tick and on SIGHUP. It validates and loads caFile eagerly so a
// missing or invalid CA file fails at startup. Caller should Close() the
// returned provider at shutdown.
func AttachReloadingClientCAs(base *tls.Config, caFile string) (certprovider.Provider, error) {
	return attachReloadingClientCAs(base, caFile, DefaultRefreshInterval)
}

func attachReloadingClientCAs(base *tls.Config, caFile string, refresh time.Duration) (certprovider.Provider, error) {
	provider, km, err := newRootProvider(caFile, refresh)
	if err != nil {
		return nil, err
	}
	base.ClientCAs = km.Roots
	prev := base.GetConfigForClient
	base.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		ctx := context.Background()
		if hello != nil {
			ctx = hello.Context()
		}
		km, err := provider.KeyMaterial(ctx)
		if err != nil {
			return nil, err
		}
		var cfg *tls.Config
		if prev != nil {
			cfg, err = prev(hello)
			if err != nil {
				return nil, err
			}
		}
		if cfg == nil {
			cfg = base.Clone()
		} else {
			cfg = cfg.Clone()
		}
		cfg.GetConfigForClient = nil
		cfg.ClientCAs = km.Roots
		return cfg, nil
	}
	return provider, nil
}

// NewClientVerifyConnection returns a tls.Config.VerifyConnection callback
// backed by a reloadable CA bundle. Callers must set InsecureSkipVerify=true
// on the tls.Config so crypto/tls delegates verification to this callback
// (see the standard library crypto/tls VerifyConnection example). It validates
// and loads caFile eagerly at startup. Caller should Close() the returned
// provider at shutdown.
func NewClientVerifyConnection(caFile string) (func(tls.ConnectionState) error, certprovider.Provider, error) {
	return newClientVerifyConnection(caFile, DefaultRefreshInterval)
}

func newClientVerifyConnection(caFile string, refresh time.Duration) (func(tls.ConnectionState) error, certprovider.Provider, error) {
	provider, _, err := newRootProvider(caFile, refresh)
	if err != nil {
		return nil, nil, err
	}
	verify := func(cs tls.ConnectionState) error {
		if len(cs.PeerCertificates) == 0 {
			return fmt.Errorf("no peer certificates presented")
		}
		km, err := provider.KeyMaterial(context.Background())
		if err != nil {
			return err
		}
		opts := x509.VerifyOptions{
			DNSName:       cs.ServerName,
			Intermediates: x509.NewCertPool(),
			Roots:         km.Roots,
		}
		for _, cert := range cs.PeerCertificates[1:] {
			opts.Intermediates.AddCert(cert)
		}
		_, err = cs.PeerCertificates[0].Verify(opts)
		return err
	}
	return verify, provider, nil
}

func newRootProvider(caFile string, refresh time.Duration) (certprovider.Provider, *certprovider.KeyMaterial, error) {
	if caFile == "" {
		return nil, nil, fmt.Errorf("caFile is required")
	}
	provider, err := NewProvider(Options{
		RootFile:        caFile,
		RefreshDuration: refresh,
	})
	if err != nil {
		return nil, nil, fmt.Errorf("certreload.NewProvider: %w", err)
	}
	km, err := provider.KeyMaterial(context.Background())
	if err != nil {
		provider.Close()
		return nil, nil, err
	}
	return provider, km, nil
}
