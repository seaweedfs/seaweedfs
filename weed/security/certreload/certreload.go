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
	"fmt"
	"os"
	"slices"
	"strings"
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
// each refresh tick and on SIGHUP. A missing or invalid caFile fails here, at
// startup. Caller should Close() the returned provider at shutdown.
// It replaces a GetConfigForClient that base has.
func AttachReloadingClientCAs(base *tls.Config, caFile string) (certprovider.Provider, error) {
	return attachReloadingClientCAs(base, caFile, DefaultRefreshInterval)
}

func attachReloadingClientCAs(base *tls.Config, caFile string, refresh time.Duration) (certprovider.Provider, error) {
	provider, km, err := newRootProvider(caFile, refresh)
	if err != nil {
		return nil, err
	}
	base.ClientCAs = km.Roots
	if len(base.NextProtos) == 0 {
		// http.Server adds its protocols to its own copy of the config, which
		// the per-handshake config does not come from.
		base.NextProtos = httpServerProtos()
	}
	base.GetConfigForClient = func(hello *tls.ClientHelloInfo) (*tls.Config, error) {
		km, err := provider.KeyMaterial(hello.Context())
		if err != nil {
			return nil, err
		}
		cfg := base.Clone()
		cfg.GetConfigForClient = nil
		cfg.ClientCAs = km.Roots
		return cfg, nil
	}
	return provider, nil
}

// httpServerProtos are the protocols http.Server offers. It closes a connection
// that negotiated h2 when GODEBUG turned HTTP/2 off.
func httpServerProtos() []string {
	if slices.Contains(strings.Split(os.Getenv("GODEBUG"), ","), "http2server=0") {
		return []string{"http/1.1"}
	}
	return []string{"h2", "http/1.1"}
}

// NewRootProvider returns a provider of the CA certificates in caFile. A missing
// or invalid file fails here instead of at the first handshake. Caller should
// Close() the provider at shutdown.
func NewRootProvider(caFile string) (certprovider.Provider, error) {
	provider, _, err := newRootProvider(caFile, DefaultRefreshInterval)
	return provider, err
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
