package integration

import (
	"context"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"google.golang.org/grpc/resolver"
)

// nodeRefreshInterval is how often the gateway asks the masters for the live brokers and filers.
var nodeRefreshInterval = 10 * time.Second

const brokerDirectoryScheme = "mqbrokers"

// brokerDirectory holds the live brokers and resolves them for the gateway's gRPC
// connections: each connection uses one broker and moves to another when it is lost.
type brokerDirectory struct {
	mu        sync.Mutex
	addresses []string
	conns     map[*brokerDirectoryConn]struct{}
}

func newBrokerDirectory(addresses []string) *brokerDirectory {
	return &brokerDirectory{addresses: addresses, conns: make(map[*brokerDirectoryConn]struct{})}
}

func (d *brokerDirectory) target() string {
	return brokerDirectoryScheme + ":///brokers"
}

func (d *brokerDirectory) list() []string {
	d.mu.Lock()
	defer d.mu.Unlock()
	return slices.Clone(d.addresses)
}

// set replaces the brokers. An empty list is ignored: masters that just restarted list
// no broker yet, and dropping the known ones would cut connections that still work.
func (d *brokerDirectory) set(addresses []string) {
	if len(addresses) == 0 {
		return
	}
	addresses = slices.Sorted(slices.Values(addresses))
	d.mu.Lock()
	defer d.mu.Unlock()
	if slices.Equal(addresses, slices.Sorted(slices.Values(d.addresses))) {
		return
	}
	glog.V(0).Infof("kafka gateway brokers changed from %v to %v", d.addresses, addresses)
	d.addresses = addresses
	for conn := range d.conns {
		conn.update(addresses)
	}
}

// keepRefreshed follows brokers joining and leaving until ctx ends.
func (d *brokerDirectory) keepRefreshed(ctx context.Context, interval time.Duration, discover func() ([]string, error)) {
	keepNodesRefreshed(ctx, "brokers", interval, discover, d.set)
}

// keepNodesRefreshed gives set what discover lists, every interval until ctx ends.
func keepNodesRefreshed[T any](ctx context.Context, nodeType string, interval time.Duration, discover func() ([]T, error), set func([]T)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		nodes, err := discover()
		if err != nil {
			glog.V(1).Infof("refresh %s: %v", nodeType, err)
			continue
		}
		set(nodes)
	}
}

// Build implements resolver.Builder.
func (d *brokerDirectory) Build(_ resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (resolver.Resolver, error) {
	conn := &brokerDirectoryConn{directory: d, cc: cc}
	d.mu.Lock()
	defer d.mu.Unlock()
	d.conns[conn] = struct{}{}
	conn.update(d.addresses)
	return conn, nil
}

// Scheme implements resolver.Builder.
func (d *brokerDirectory) Scheme() string {
	return brokerDirectoryScheme
}

type brokerDirectoryConn struct {
	directory *brokerDirectory
	cc        resolver.ClientConn
}

func (c *brokerDirectoryConn) update(addresses []string) {
	state := resolver.State{}
	for _, address := range addresses {
		// ServerName keeps TLS verifying the broker, not the made-up target name
		state.Addresses = append(state.Addresses, resolver.Address{Addr: address, ServerName: address})
	}
	if err := c.cc.UpdateState(state); err != nil {
		glog.V(1).Infof("update brokers to %v: %v", addresses, err)
	}
}

func (c *brokerDirectoryConn) ResolveNow(resolver.ResolveNowOptions) {}

func (c *brokerDirectoryConn) Close() {
	c.directory.mu.Lock()
	defer c.directory.mu.Unlock()
	delete(c.directory.conns, c)
}
