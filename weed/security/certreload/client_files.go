package certreload

import (
	"crypto/tls"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// ClientCertificateFromFiles returns a callback for tls.Config.GetClientCertificate that
// reads the pair again at each handshake, for clients that keep their connections and
// have no place to Close() a provider. A pair that cannot be read fails here, and later
// the last good one stays in use. As with tls.Config.Certificates, a server that does
// not accept the certificate gets none.
func ClientCertificateFromFiles(certFile, keyFile string) (func(*tls.CertificateRequestInfo) (*tls.Certificate, error), error) {
	first, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return nil, err
	}
	var last atomic.Pointer[tls.Certificate]
	last.Store(&first)
	return func(request *tls.CertificateRequestInfo) (*tls.Certificate, error) {
		var cert *tls.Certificate
		if read, err := tls.LoadX509KeyPair(certFile, keyFile); err != nil {
			glog.Warningf("certreload: keep the last certificate of %s: %v", certFile, err)
			cert = last.Load()
		} else {
			cert = &read
			last.Store(cert)
		}
		if err := request.SupportsCertificate(cert); err != nil {
			glog.V(1).Infof("certreload: %s is not sent: %v", certFile, err)
			return new(tls.Certificate), nil
		}
		return cert, nil
	}, nil
}
