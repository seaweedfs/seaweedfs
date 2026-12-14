package answer

import (
	"context"
	"crypto/x509"
	"errors"
	"fmt"
	"google.golang.org/grpc/balancer"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/resolver"
	"net"
	"strings"
	"testing"

	"google.golang.org/grpc/connectivity"
)

func TestPeerCertificateProofRequiresEveryFreshCompletedAttempt(t *testing.T) {
	for _, row := range []struct {
		name                      string
		completed, nonCertificate uint64
		state                     connectivity.State
		generation                uint64
		want                      Kind
	}{
		{"fresh-cert", 4, 0, connectivity.TransientFailure, 1, Trust},
		{"cached-cert", 2, 0, connectivity.TransientFailure, 1, Connection},
		{"network-then-cert-in-same-call", 4, 3, connectivity.TransientFailure, 1, Connection},
		{"network-before-call-then-fresh-cert", 4, 1, connectivity.TransientFailure, 1, Trust},
		{"attempt-in-flight", 4, 0, connectivity.Connecting, 1, Connection},
		{"resolver-changed", 4, 0, connectivity.TransientFailure, 2, Connection},
	} {
		t.Run(row.name, func(t *testing.T) {
			pool := &peerPool{generation: row.generation, peers: map[string]*peerAttempt{"peer-a": {peer: "peer-a", attempt: 3, completed: row.completed, nonCertificate: row.nonCertificate, state: row.state, kind: Trust, cause: errors.New("certificate rejected"), singleAddress: true}}}
			got := pool.observe(2, 1)
			if got.kind != row.want {
				t.Fatalf("proof authorized wrong class: got=%v want=%v cause=%v", got.kind, row.want, got.cause)
			}
		})
	}
}

func TestPeerDiagnosticTruncationNeverAuthorizesTerminalClassification(t *testing.T) {
	pool := &peerPool{generation: 1, peers: map[string]*peerAttempt{}}
	for i := 0; i < maxPeerDiagnostics; i++ {
		name := fmt.Sprintf("a-%02d", i)
		pool.peers[name] = &peerAttempt{peer: name, attempt: 3, completed: 4, state: connectivity.TransientFailure, kind: Trust, cause: errors.New("certificate rejected"), singleAddress: true}
	}
	pool.peers["z-network"] = &peerAttempt{peer: "z-network", attempt: 3, completed: 4, nonCertificate: 4, state: connectivity.TransientFailure, kind: Connection, cause: errors.New("dial refused"), singleAddress: true}
	got := pool.observe(2, 1)
	if got.kind != Connection || !strings.Contains(got.cause.Error(), "1 more peer causes omitted") {
		t.Fatalf("diagnostic cap weakened proof: %v %v", got.kind, got.cause)
	}
}

type heldNotificationClientConn struct {
	balancer.ClientConn
	deliver func(balancer.SubConnState)
}

func (cc *heldNotificationClientConn) NewSubConn(_ []resolver.Address, opts balancer.NewSubConnOptions) (balancer.SubConn, error) {
	cc.deliver = opts.StateListener
	return nil, nil
}

type rejectingCredentials struct {
	credentials.TransportCredentials
	cause error
}

func (c *rejectingCredentials) ClientHandshake(context.Context, string, net.Conn) (net.Conn, credentials.AuthInfo, error) {
	return nil, nil, c.cause
}

func TestDelayedPeerNotificationCannotRefreshAnOldTLSFailure(t *testing.T) {
	for _, name := range []string{"failure-before-call", "failure-during-call", "unobserved-failure"} {
		t.Run(name, func(t *testing.T) {
			pool := &peerPool{generation: 1, peers: map[string]*peerAttempt{"peer-a": {peer: "peer-a"}}}
			cc := &heldNotificationClientConn{}
			observer := &evidenceClientConn{ClientConn: cc, pool: pool}
			if _, err := observer.NewSubConn([]resolver.Address{{Addr: "peer-a"}}, balancer.NewSubConnOptions{}); err != nil {
				t.Fatal(err)
			}
			// The TLS boundary fails first; its two balancer notifications remain
			// queued until after the next RPC starts, exactly as async delivery may.
			cause := error(x509.UnknownAuthorityError{Cert: &x509.Certificate{}})
			wrapped, _ := ObserveCredentials(&rejectingCredentials{cause: cause})
			started := attemptSequence.Load()
			_, _, failure := wrapped.ClientHandshake(context.Background(), "peer-a", nil)
			if name == "failure-before-call" {
				started = attemptSequence.Load()
			}
			if name == "unobserved-failure" {
				failure = cause
			}
			cc.deliver(balancer.SubConnState{ConnectivityState: connectivity.Connecting})
			cc.deliver(balancer.SubConnState{ConnectivityState: connectivity.TransientFailure, ConnectionError: failure})
			got := pool.observe(started, 1)
			want := Connection
			if name == "failure-during-call" {
				want = Trust
			}
			if got.kind != want {
				t.Fatalf("notification relabeled failure: got=%v want=%v cause=%v", got.kind, want, got.cause)
			}
		})
	}
}
