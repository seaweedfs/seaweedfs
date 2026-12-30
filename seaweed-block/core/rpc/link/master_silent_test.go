package link

import (
	"context"
	"net"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"
)

// lossyConn loses what is written once lost is set, without an error.
type lossyConn struct {
	net.Conn
	lost atomic.Bool
}

func (c *lossyConn) Write(b []byte) (int, error) {
	if c.lost.Load() {
		return len(b), nil
	}
	return c.Conn.Write(b)
}

// The connection to blockmaster goes silent: nothing closes it, and a new one
// is answered. The link must move to a new one by itself.
func TestASilentConnectionToBlockmasterIsMadeAgain(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := bufconn.Listen(1 << 16)
		srv := NewServer(ServerConfig{})
		healthpb.RegisterHealthServer(srv, health.NewServer())
		go func() { _ = srv.Serve(l) }()
		defer srv.Stop()
		var made []*lossyConn // gRPC dials one at a time
		dial := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			c, err := l.DialContext(ctx)
			if err != nil {
				return nil, err
			}
			made = append(made, &lossyConn{Conn: c})
			return made[len(made)-1], nil
		})
		conn, err := DialMaster("passthrough:///blockmaster", nil, append(MasterReconnect(), dial)...)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		heartbeat := func() error {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			_, err := healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			return err
		}
		if err := heartbeat(); err != nil {
			t.Fatal(err)
		}
		made[0].lost.Store(true)
		silent := time.Now()
		for err = heartbeat(); err != nil && time.Since(silent) < 10*time.Minute; err = heartbeat() {
		}
		if after := time.Since(silent); err != nil || after > 17*time.Second || len(made) != 2 {
			t.Fatalf("answered %v after the connection went silent, over connection %d: %v; want within 17 s, over the second", after, len(made), err)
		}
	})
}

// Blockmaster takes long over a call and sends nothing meanwhile: the pings must
// not make it close the connection.
func TestASlowCallToBlockmasterIsNotCutOff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		l := bufconn.Listen(1 << 16)
		slow := func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, handler grpc.UnaryHandler) (any, error) {
			select {
			case <-time.After(5 * time.Minute):
				return handler(ctx, req)
			case <-ctx.Done():
				return nil, ctx.Err()
			}
		}
		srv := NewServer(ServerConfig{Unary: []grpc.UnaryServerInterceptor{slow}}, ConnectionAge(MasterConnectionAge))
		healthpb.RegisterHealthServer(srv, health.NewServer())
		go func() { _ = srv.Serve(l) }()
		defer srv.Stop()
		dial := grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) { return l.DialContext(ctx) })
		conn, err := DialMaster("passthrough:///blockmaster", nil, append(MasterReconnect(), dial)...)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()
		began := time.Now()
		if _, err := healthpb.NewHealthClient(conn).Check(t.Context(), &healthpb.HealthCheckRequest{}); err != nil {
			t.Fatalf("the call failed after %v: %v", time.Since(began), err)
		}
	})
}
