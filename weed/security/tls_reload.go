package security

import (
	"crypto/tls"

	"github.com/seaweedfs/seaweedfs/weed/security/certreload"
	"google.golang.org/grpc/credentials/tls/certprovider"
)

// NewReloadingServerCertificate returns a GetCertificate callback for
// tls.Config.GetCertificate, backed by a refreshing pem provider so
// rotated certs (e.g. from Kubernetes cert-manager) are picked up
// without a restart.
//
// Thin wrapper over certreload; the shared implementation lives in the
// subpackage so both server TLS (this package) and HTTP client TLS
// (weed/util/http/client) can use it without an import cycle.
func NewReloadingServerCertificate(certFile, keyFile string) (func(*tls.ClientHelloInfo) (*tls.Certificate, error), certprovider.Provider, error) {
	return certreload.NewServerGetCertificate(certFile, keyFile)
}

// AttachReloadingClientCAs configures base.ClientCAs and
// base.GetConfigForClient to reload caFile on timer and on SIGHUP.
func AttachReloadingClientCAs(base *tls.Config, caFile string) (certprovider.Provider, error) {
	return certreload.AttachReloadingClientCAs(base, caFile)
}

// NewReloadingClientTLSHTTP returns a server mTLS config whose ClientCAs
// reload from clientCertFile on timer and on SIGHUP.
func NewReloadingClientTLSHTTP(clientCertFile string) (*tls.Config, certprovider.Provider, error) {
	cfg := &tls.Config{
		ClientAuth: tls.RequireAndVerifyClientCert,
	}
	provider, err := certreload.AttachReloadingClientCAs(cfg, clientCertFile)
	if err != nil {
		return nil, nil, err
	}
	return cfg, provider, nil
}
