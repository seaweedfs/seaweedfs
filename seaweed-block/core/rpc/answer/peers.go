package answer

import (
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc/balancer"
	_ "google.golang.org/grpc/balancer/pickfirst"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/serviceconfig"
)

const observedPickFirst = "answer_pick_first"
const maxPeerDiagnostics = 8

var attemptSequence atomic.Uint64

type peerAttempt struct {
	peer                               string
	attempt, completed, nonCertificate uint64
	state                              connectivity.State
	kind                               Kind
	cause                              error
	singleAddress                      bool
}
type peerPool struct {
	mu         sync.Mutex
	generation uint64
	ambiguous  bool
	plaintext  bool
	peers      map[string]*peerAttempt
}
type dialObservation struct {
	kind  Kind
	cause error
}

type evidenceBuilder struct{ inner balancer.Builder }

func init()                            { balancer.Register(evidenceBuilder{inner: balancer.Get("pick_first")}) }
func (b evidenceBuilder) Name() string { return observedPickFirst }
func (b evidenceBuilder) ParseConfig(raw json.RawMessage) (serviceconfig.LoadBalancingConfig, error) {
	if parser, ok := b.inner.(balancer.ConfigParser); ok {
		return parser.ParseConfig(raw)
	}
	return nil, nil
}
func (b evidenceBuilder) Build(cc balancer.ClientConn, opts balancer.BuildOptions) balancer.Balancer {
	creds := opts.DialCreds
	if creds == nil && opts.CredsBundle != nil {
		creds = opts.CredsBundle.TransportCredentials()
	}
	pool := &peerPool{peers: map[string]*peerAttempt{}, plaintext: creds != nil && creds.Info().SecurityProtocol == "insecure"}
	delegate := b.inner.Build(&evidenceClientConn{ClientConn: cc, pool: pool}, opts)
	return &evidenceBalancer{Balancer: delegate, pool: pool}
}

type evidenceBalancer struct {
	balancer.Balancer
	pool *peerPool
}

func peerKey(addr resolver.Address) string {
	if addr.ServerName != "" {
		return addr.Addr + " (TLS name " + addr.ServerName + ")"
	}
	return addr.Addr
}

func (b *evidenceBalancer) UpdateClientConnState(state balancer.ClientConnState) error {
	peers := map[string]bool{}
	ambiguous := false
	add := func(addr resolver.Address) {
		key := peerKey(addr)
		if peers[key] {
			ambiguous = true
		}
		peers[key] = true
	}
	if len(state.ResolverState.Endpoints) > 0 {
		for _, endpoint := range state.ResolverState.Endpoints {
			for _, addr := range endpoint.Addresses {
				add(addr)
			}
		}
	} else {
		for _, addr := range state.ResolverState.Addresses {
			add(addr)
		}
	}
	b.pool.mu.Lock()
	b.pool.generation++
	b.pool.ambiguous = ambiguous
	for peer := range b.pool.peers {
		if !peers[peer] {
			delete(b.pool.peers, peer)
		}
	}
	for peer := range peers {
		if b.pool.peers[peer] == nil {
			b.pool.peers[peer] = &peerAttempt{peer: peer}
		}
	}
	b.pool.mu.Unlock()
	return b.Balancer.UpdateClientConnState(state)
}

type evidenceClientConn struct {
	balancer.ClientConn
	pool *peerPool
}

func (cc *evidenceClientConn) NewSubConn(addrs []resolver.Address, opts balancer.NewSubConnOptions) (balancer.SubConn, error) {
	listener := opts.StateListener
	peer := ""
	if len(addrs) == 1 {
		peer = peerKey(addrs[0])
	}
	cc.pool.mu.Lock()
	item := &peerAttempt{peer: peer, singleAddress: len(addrs) == 1}
	if previous := cc.pool.peers[peer]; previous != nil {
		item.nonCertificate = previous.nonCertificate
		cc.pool.peers[peer] = item
	}
	cc.pool.mu.Unlock()
	// A multi-address SubConn hides which address failed. It can never
	// support an all-peers certificate proof; preserve the delegate unchanged.
	opts.StateListener = func(state balancer.SubConnState) {
		cc.pool.mu.Lock()
		if cc.pool.peers[peer] == item {
			item.singleAddress = len(addrs) == 1
			if state.ConnectivityState == connectivity.Connecting {
				item.attempt = 0 // notification delivery is not attempt-start evidence
				item.completed = 0
				item.cause = nil
				item.kind = Kind{}
			}
			if state.ConnectivityState == connectivity.TransientFailure {
				item.completed = attemptSequence.Add(1)
				item.cause = connectionOrigin(state.ConnectionError)
				item.kind, _ = ErrorKind(item.cause)
				var actual *attemptFailure
				if errors.As(item.cause, &actual) && actual.started > 0 && actual.completed >= actual.started {
					item.attempt, item.completed = actual.started, actual.completed
				}
				if !certificateKind(item.kind) {
					item.nonCertificate = item.completed
				}
			}
			if state.ConnectivityState != connectivity.Shutdown {
				item.state = state.ConnectivityState
			}
		}
		cc.pool.mu.Unlock()
		if listener != nil {
			listener(state)
		}
	}
	return cc.ClientConn.NewSubConn(addrs, opts)
}
func (cc *evidenceClientConn) UpdateState(state balancer.State) {
	cc.pool.mu.Lock()
	generation := cc.pool.generation
	cc.pool.mu.Unlock()
	state.Picker = &evidencePicker{Picker: state.Picker, pool: cc.pool, generation: generation}
	cc.ClientConn.UpdateState(state)
}

type evidencePicker struct {
	balancer.Picker
	pool       *peerPool
	generation uint64 // immutable generation that produced this delegate picker
}

func (p *evidencePicker) Pick(info balancer.PickInfo) (balancer.PickResult, error) {
	rpc, _ := info.Ctx.Value(rpcEvidenceKey{}).(*rpcEvidence)
	if rpc != nil {
		generation := p.generation
		if rpc.peerPool.CompareAndSwap(nil, p.pool) {
			rpc.peerGeneration.Store(generation)
		}
	}
	result, err := p.Picker.Pick(info)
	if rpc != nil && err != nil && !errors.Is(err, balancer.ErrNoSubConnAvailable) {
		generation := rpc.peerGeneration.Load()
		if rpc.peerPool.Load() != p.pool {
			generation = 0
		}
		rpc.dial.Store(p.pool.observe(rpc.started, generation))
	}
	return result, err
}
func certificateKind(kind Kind) bool { return kind == Certificate || kind == Trust || kind == Name }
func connectionOrigin(err error) error {
	// gRPC's transport ConnectionError exposes its typed Origin publicly
	// through this method, although its concrete package is internal.
	if source, ok := err.(interface{ Origin() error }); ok {
		if cause := source.Origin(); cause != nil {
			return cause
		}
	}
	return err
}
func (pool *peerPool) observe(started, generation uint64) *dialObservation {
	pool.mu.Lock()
	defer pool.mu.Unlock()
	all := len(pool.peers) > 0 && pool.generation == generation && !pool.ambiguous
	kind := Certificate
	hasTrust, hasName := false, false
	var localKind Kind
	names := make([]string, 0, maxPeerDiagnostics)
	for peer, item := range pool.peers {
		if len(names) < maxPeerDiagnostics {
			names = append(names, peer)
			sort.Strings(names)
		} else if peer < names[len(names)-1] {
			names[len(names)-1] = peer
			sort.Strings(names)
		}
		if !item.singleAddress || item.attempt <= started || item.completed <= started || item.nonCertificate > started || item.state != connectivity.TransientFailure || !certificateKind(item.kind) {
			all = false
		}
		hasTrust = hasTrust || item.kind == Trust
		hasName = hasName || item.kind == Name
		if pool.generation == generation && item.attempt > started && item.completed > started && (item.kind == Credential || item.kind == Configuration) {
			localKind = item.kind
		}
	}
	sort.Strings(names)
	descriptions := make([]string, 0, maxPeerDiagnostics)
	for _, peer := range names {
		if len(descriptions) == maxPeerDiagnostics {
			break
		}
		item := pool.peers[peer]
		cause := "attempt not yet proven complete"
		if item.cause != nil {
			cause = item.cause.Error()
		}
		descriptions = append(descriptions, fmt.Sprintf("peer %s attempt %d: %s", peer, item.attempt, cause))
	}
	if len(pool.peers) > len(descriptions) {
		descriptions = append(descriptions, fmt.Sprintf("%d more peer causes omitted", len(pool.peers)-len(descriptions)))
	}
	if hasTrust {
		kind = Trust
	} else if hasName {
		kind = Name
	}
	if !all {
		kind = Connection
	}
	if localKind.Name != "" {
		kind = localKind
	}
	if kind == Connection && pool.plaintext {
		kind = PlaintextConnection
	}
	return &dialObservation{kind: kind, cause: errors.New(strings.Join(descriptions, "; "))}
}
