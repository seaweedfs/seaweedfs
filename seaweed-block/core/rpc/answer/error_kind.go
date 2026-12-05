package answer

import (
	"context"
	"crypto/x509"
	"errors"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"io"
	"net"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// ErrorKind translates a concrete transport error to a registry key. It
// deliberately has no output code, retry flag, cure or exit decision.
func ErrorKind(err error) (Kind, bool) {
	var recorded *failure
	if errors.As(err, &recorded) {
		return recorded.kind, recorded.kind.Name != ""
	}
	if errors.Is(err, ErrLocalCredential) {
		return Credential, true
	}
	if errors.Is(err, ErrLocalConfiguration) {
		return Configuration, true
	}
	var httpFailure *httpStatusFailure
	if errors.As(err, &httpFailure) {
		return httpStatusKind(httpFailure.status), true
	}
	if remote, ok := status.FromError(err); ok {
		if remote.Code() == codes.FailedPrecondition && lifecycleclient.Reason(err) == lifecycleclient.ReasonRestoreSourceNotOwn {
			return Guard("restore_source_not_own"), true
		}
		switch remote.Code() {
		case codes.InvalidArgument, codes.FailedPrecondition, codes.NotFound, codes.AlreadyExists, codes.PermissionDenied, codes.Unauthenticated, codes.Unimplemented, codes.DataLoss:
			return rpcKindKey(remote.Code()), true
		}
	}
	var authority x509.UnknownAuthorityError
	if errors.As(err, &authority) {
		return Trust, true
	}
	var hostname x509.HostnameError
	if errors.As(err, &hostname) {
		return Name, true
	}
	var invalid x509.CertificateInvalidError
	if errors.As(err, &invalid) {
		return Certificate, true
	}
	if errors.Is(err, context.Canceled) {
		return Canceled, true
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return Timeout, true
	}
	var address *net.AddrError
	var syntax *net.ParseError
	if errors.As(err, &address) || errors.As(err, &syntax) {
		return Configuration, true
	}
	var dns *net.DNSError
	if errors.As(err, &dns) {
		return DNS, true
	}
	var timed net.Error
	if errors.As(err, &timed) && timed.Timeout() {
		return Timeout, true
	}
	var network *net.OpError
	if errors.As(err, &network) {
		// crypto/tls reports TCP alerts as net.OpError with an unexported
		// tls.alert (tls.AlertError is exported for QUIC). Translate only
		// this structured remote-alert boundary and its exact finite names,
		// never arbitrary gRPC/HTTP diagnostic text. In TLS 1.3 this alert
		// may arrive on the first read after the client wrote its request.
		if network.Op == "remote error" && network.Err != nil {
			switch network.Err.Error() {
			case "tls: bad certificate", "tls: unsupported certificate", "tls: revoked certificate",
				"tls: expired certificate", "tls: unknown certificate", "tls: unknown certificate authority",
				"tls: certificate unobtainable", "tls: bad certificate status response",
				"tls: bad certificate hash value", "tls: certificate required":
				return Certificate, true
			}
		}
		return Connection, true
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return Connection, true
	}
	if remote, ok := status.FromError(err); ok && remote.Code() > codes.OK && remote.Code() <= codes.Unauthenticated {
		return rpcKindKey(remote.Code()), true
	}
	return Kind{}, false
}

// DefiniteAnswer reports a typed server refusal, never a transport guess.
func DefiniteAnswer(err error) bool {
	kind, _ := ErrorKind(err)
	if isDomainKind(kind) {
		return true
	}
	switch kind.Name {
	case "rpc/InvalidArgument", "rpc/FailedPrecondition", "rpc/NotFound", "rpc/AlreadyExists", "rpc/PermissionDenied", "rpc/Unauthenticated", "rpc/Unimplemented", "rpc/DataLoss",
		"http/400", "http/401", "http/403", "http/404", "http/405", "http/406", "http/409", "http/410", "http/412", "http/413", "http/415", "http/422", "http/428", "http/501":
		return true
	}
	return false
}

func rpcKindKey(code codes.Code) Kind {
	switch code {
	case codes.Unavailable:
		return Connection
	case codes.DeadlineExceeded:
		return Timeout
	case codes.Canceled:
		return Canceled
	}
	return Kind{Name: "rpc/" + code.String()}
}
