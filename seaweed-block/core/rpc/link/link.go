// Package link builds every gRPC link between seaweed-block processes and to
// SeaweedFS: one dial helper and one server builder, so transport security
// and call authorization have a single place to be added. Today a link is
// plaintext, exactly as before this package existed, and a server runs only
// the interceptors its caller passes (none by default).
package link

import (
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"

	"google.golang.org/grpc"
	"google.golang.org/grpc/backoff"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
)

// Dial opens a lazy client connection to target with plaintext transport
// credentials; opts follow (a later option overrides an earlier one).
func Dial(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	all := make([]grpc.DialOption, 0, len(opts)+1)
	all = append(all, grpc.WithTransportCredentials(insecure.NewCredentials()))
	all = append(all, answer.ClientOptions()...)
	all = append(all, observeClientTLS(opts)...)
	conn, err := grpc.NewClient(target, all...)
	if err != nil {
		return nil, answer.LocalConfiguration(err)
	}
	return conn, nil
}

// DialWith opens a lazy client connection to target with exactly opts: the
// caller supplies the transport credentials (no default is added). It is the
// one place a link with caller-chosen options is built.
func DialWith(target string, opts ...grpc.DialOption) (*grpc.ClientConn, error) {
	conn, err := grpc.NewClient(target, append(answer.ClientOptions(), observeClientTLS(opts)...)...)
	if err != nil {
		return nil, answer.LocalConfiguration(err)
	}
	return conn, nil
}

// FilerReconnect caps the base pause between a filer link's connection attempts
// at 2 s; gRPC's jitter of 20 % comes on top, so a pause is at most 2.4 s. It
// bounds the pause, not the time to a working link. A volume process keeps one link through an outage of the store; with
// gRPC's default (max 120 s) its calls would go on failing with the old error
// for up to about two minutes after the filer is back. Only the pause changes:
// calls still fail at once while the link is down, the jitter keeps many
// volumes from connecting together, and the connect timeout stays gRPC's 20 s,
// for a store that is slow to answer.
func FilerReconnect() grpc.DialOption {
	b := backoff.DefaultConfig
	b.MaxDelay = 2 * time.Second
	return grpc.WithConnectParams(grpc.ConnectParams{Backoff: b, MinConnectTimeout: 20 * time.Second})
}

// ServerConfig is a server's interceptor chain; the zero value has none.
type ServerConfig struct {
	Unary  []grpc.UnaryServerInterceptor
	Stream []grpc.StreamServerInterceptor
}

// NewServer builds a gRPC server whose calls pass through cfg's interceptors,
// in order; opts follow. It accepts the pings of MasterReconnect: by default
// gRPC allows one in 5 min and closes the connection after a few more, with the
// calls that are waiting on it.
func NewServer(cfg ServerConfig, opts ...grpc.ServerOption) *grpc.Server {
	all := make([]grpc.ServerOption, 0, len(opts)+3)
	all = append(all, grpc.KeepaliveEnforcementPolicy(keepalive.EnforcementPolicy{MinTime: 5 * time.Second}))
	if len(cfg.Unary) > 0 {
		all = append(all, grpc.ChainUnaryInterceptor(cfg.Unary...))
	}
	if len(cfg.Stream) > 0 {
		all = append(all, grpc.ChainStreamInterceptor(cfg.Stream...))
	}
	all = append(all, opts...)
	return grpc.NewServer(all...)
}

// MasterReconnect caps the reconnect back-off of a long-lived link to
// blockmaster. A volume process waits for an unreachable master instead of
// exiting, so one channel can live through a long outage; with gRPC's default
// back-off (base 1 s, x1.6, jitter 0.2, max 120 s: grpc@v1.80.0
// backoff/backoff.go:48-51) the first call after the master returns could lag
// by up to two minutes. Capped at 2 s, the lag stays about 2 s. The connect
// timeout must be set: WithConnectParams otherwise makes it equal to the
// back-off step (dialoptions.go:313-314), too short for a TLS handshake.
//
// It also gives up a connection on which blockmaster does not answer. Nothing
// closes one when a network drops packets without a word, or when blockmaster
// moved to another node behind its service address. TCP goes on with it for
// about 15 min, sending again at pauses that double up to 2 min, while a new
// connection would be answered at once. With the keepalive, Linux ends it once
// what was sent has not been acknowledged for 5 s; when nothing was sent, a
// ping goes out after 10 s of silence.
func MasterReconnect() []grpc.DialOption {
	return []grpc.DialOption{
		grpc.WithConnectParams(grpc.ConnectParams{
			Backoff:           backoff.Config{BaseDelay: time.Second, Multiplier: 1.6, Jitter: 0.2, MaxDelay: 2 * time.Second},
			MinConnectTimeout: 5 * time.Second,
		}),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{Time: 10 * time.Second, Timeout: 5 * time.Second}),
	}
}
