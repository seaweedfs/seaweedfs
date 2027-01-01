package security

import (
	"crypto/tls"
	"time"
)

// ClientCertificateEnd returns when the verified client certificate of a connection
// stops being valid, or the zero time if there is none. TLS checks that only when the
// connection is opened. The certificates of one chain have to be valid together.
func ClientCertificateEnd(state *tls.ConnectionState) (end time.Time) {
	if state == nil {
		return end
	}
	for _, chain := range state.VerifiedChains {
		var chainEnd time.Time
		for i, cert := range chain {
			if i == 0 || cert.NotAfter.Before(chainEnd) {
				chainEnd = cert.NotAfter
			}
		}
		if chainEnd.After(end) {
			end = chainEnd
		}
	}
	return end
}
