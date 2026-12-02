package command

import (
	"context"
	"net"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestS3MqBrokerFlagDefaults(t *testing.T) {
	for name, want := range map[string]string{
		"mq.broker":      "false",
		"mq.broker.port": "17777",
	} {
		flag := cmdS3.Flag.Lookup(name)
		if flag == nil {
			t.Fatalf("weed s3 does not expose -%s", name)
		}
		if flag.DefValue != want {
			t.Errorf("-%s default = %q, want %q", name, flag.DefValue, want)
		}
	}
}

// withMqBrokerTLS sets or clears grpc.msg_broker cert and key for the test.
func withMqBrokerTLS(t *testing.T, on bool) {
	t.Helper()
	v := util.GetViper()
	cert, key := "", ""
	if on {
		cert, key = "/etc/seaweedfs/broker.crt", "/etc/seaweedfs/broker.key"
	}
	v.Set("grpc.msg_broker.cert", cert)
	v.Set("grpc.msg_broker.key", key)
	t.Cleanup(func() {
		v.Set("grpc.msg_broker.cert", "")
		v.Set("grpc.msg_broker.key", "")
	})
}

// The cases the flag of weed s3, weed server and weed filer share.
var mqBrokerDefaultCases = []struct {
	name               string
	tls, value, passed bool
	want               bool
}{
	{"unset with TLS", true, false, false, true},
	{"unset without TLS", false, false, false, false},
	{"explicit true without TLS", false, true, true, true},
	{"explicit false with TLS", true, false, true, false},
}

func TestS3MqBrokerStartsByDefaultOnlyWithTLS(t *testing.T) {
	for _, tc := range mqBrokerDefaultCases {
		t.Run(tc.name, func(t *testing.T) {
			withMqBrokerTLS(t, tc.tls)
			if got := wantsMqBrokerBesideS3("mq.broker", tc.value, tc.passed); got != tc.want {
				t.Errorf("weed s3 runs broker %v, want %v", got, tc.want)
			}
		})
	}
}

func TestS3BrokerBesideAdvertisesGatewayAddress(t *testing.T) {
	detected := util.DetectedHostAddress()
	for _, tc := range []struct {
		name, ip, bindIp  string
		wantIp            string
		wantLocalhostPeer bool
	}{
		{"defaults bind everywhere and advertise the detected address", "", "", detected, true},
		{"explicit bind is advertised and pinned", "", "10.0.0.5", "10.0.0.5", false},
		{"advertised ip wins over a wildcard bind", "s3.example.com", "0.0.0.0", "s3.example.com", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ip, bindIp, dc := tc.ip, tc.bindIp, "dc1"
			s3opt := &S3Options{ip: &ip, bindIp: &bindIp, dataCenter: &dc}
			b := s3opt.brokerBeside(&MessageQueueBrokerOptions{})
			if *b.ip != tc.wantIp {
				t.Errorf("broker ip = %q, want %q", *b.ip, tc.wantIp)
			}
			if *b.ipBind != tc.bindIp {
				t.Errorf("broker ip.bind = %q, want %q", *b.ipBind, tc.bindIp)
			}
			if *b.listenOnLocalhost != tc.wantLocalhostPeer {
				t.Errorf("broker listenOnLocalhost = %v, want %v", *b.listenOnLocalhost, tc.wantLocalhostPeer)
			}
			if *b.dataCenter != "dc1" || *b.rack != "" || *b.logFlushInterval != defaultMqBrokerLogFlushInterval {
				t.Errorf("broker dc/rack/flush = %q/%q/%d", *b.dataCenter, *b.rack, *b.logFlushInterval)
			}
			// startS3Server rewrites an empty -ip.bind; the broker keeps its copy.
			bindIp = "0.0.0.0"
			if *b.ipBind != tc.bindIp {
				t.Errorf("broker ip.bind followed the gateway's rewrite to %q", *b.ipBind)
			}
		})
	}
}

// startMqBroker hands the broker the masters and filer group the gateway read
// from its filer, and ties it to the gateway's shutdown.
func startTestGatewayBroker(t *testing.T, port int) *MessageQueueBrokerOptions {
	t.Helper()
	savedClients, savedClusterCtx := miniClients, MiniClusterCtx
	t.Cleanup(func() { miniClients, MiniClusterCtx = savedClients, savedClusterCtx })
	clusterCtx, stopCluster := context.WithCancel(context.Background())
	t.Cleanup(stopCluster)
	MiniClusterCtx = clusterCtx
	resetMiniClients()

	filer := "127.0.0.1:2"
	b := testBrokerOptions(port)
	s3opt := &S3Options{filer: &filer, shutdownCtx: miniClientsCtx(), mqBroker: b}
	s3opt.startMqBroker([]pb.ServerAddress{"127.0.0.1:1"}, "group1")
	if _, ok := b.masters["127.0.0.1:1"]; !ok || len(b.masters) != 1 || *b.filerGroup != "group1" {
		t.Fatalf("broker masters %v filerGroup %q, want the filer's", b.masters, *b.filerGroup)
	}
	return b
}

func waitMiniClientsDrained(t *testing.T, within time.Duration) bool {
	t.Helper()
	clients := miniClients
	drained := make(chan struct{})
	go func() {
		clients.wg.Wait()
		close(drained)
	}()
	select {
	case <-drained:
		return true
	case <-time.After(within):
		return false
	}
}

func TestS3GatewaySurvivesBrokerThatFailsToStart(t *testing.T) {
	b := startTestGatewayBroker(t, holdPort(t))
	// startMqBroker returned and the process, gateway included, is still here.
	if b.bound.Load() {
		t.Error("broker on an occupied port reported bound")
	}
	if address := b.boundAddress(); address != "" {
		t.Errorf("broker on an occupied port has address %q", address)
	}
	if !waitMiniClientsDrained(t, 5*time.Second) {
		t.Fatal("broker on an occupied port did not return")
	}
}

// A bad grpc.msg_broker TLS config used to exit the process from inside the
// broker; the gateway must log it and keep serving.
func TestS3GatewaySurvivesBrokerTLSConfigError(t *testing.T) {
	v := util.GetViper()
	v.Set("grpc.msg_broker.cert", "/nonexistent/broker.crt")
	t.Cleanup(func() { v.Set("grpc.msg_broker.cert", "") })

	port := freePort(t)
	b := startTestGatewayBroker(t, port)
	if b.bound.Load() {
		t.Error("broker with a bad TLS config reported bound")
	}
	if !waitMiniClientsDrained(t, 5*time.Second) {
		t.Fatal("broker with a bad TLS config did not return")
	}
	l, err := net.Listen("tcp", pb.NewServerAddress("127.0.0.1", port, 0).String())
	if err != nil {
		t.Fatalf("broker port %d left bound after the TLS error: %v", port, err)
	}
	l.Close()
}

func TestS3GatewayBrokerStopsWithGateway(t *testing.T) {
	b := startTestGatewayBroker(t, freePort(t))
	if !b.bound.Load() {
		t.Fatal("broker not bound once startMqBroker returned")
	}
	if want := pb.ServerAddress(util.JoinHostPort(*b.ip, *b.port)); b.boundAddress() != want {
		t.Fatalf("bound address %q, want %q", b.boundAddress(), want)
	}
	if waitMiniClientsDrained(t, 300*time.Millisecond) {
		t.Fatal("broker returned before the gateway shut down")
	}
	triggerMiniClientsShutdown(10 * time.Second)
	if !waitMiniClientsDrained(t, time.Second) {
		t.Fatal("broker still running after the gateway shut down")
	}
}

func TestS3GatewayWithoutMastersSkipsBroker(t *testing.T) {
	filer := "127.0.0.1:2"
	b := testBrokerOptions(holdPort(t))
	b.masters = nil
	s3opt := &S3Options{filer: &filer, mqBroker: b}
	s3opt.startMqBroker(nil, "")
	if b.masters != nil {
		t.Fatal("broker was started without masters")
	}
}

func gatewayWithBroker(httpPort, grpcPort, brokerPort int) *S3Options {
	filer, empty, zero := "127.0.0.1:2", "", 0
	return &S3Options{
		filer: &filer, port: &httpPort, portGrpc: &grpcPort, portHttps: &zero,
		portIceberg: &zero, portLance: &zero, tlsPrivateKey: &empty,
		mqBroker: testBrokerOptions(brokerPort),
	}
}

func TestS3DefaultBrokerYieldsToGatewayPorts(t *testing.T) {
	brokerPort := freePort(t)
	for _, tc := range []struct {
		name               string
		httpPort, grpcPort int
	}{
		{"-port whose derived gRPC port is the broker's", brokerPort - 10000, 0},
		{"-port.grpc on the broker port", 8333, brokerPort},
		{"-port on the broker port", brokerPort, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s3opt := gatewayWithBroker(tc.httpPort, tc.grpcPort, brokerPort)
			if err := s3opt.checkMqBrokerPort("mq.broker.port", false); err != nil {
				t.Fatalf("default broker port clash returned %v, want the broker skipped", err)
			}
			if s3opt.mqBroker != nil {
				t.Fatal("broker kept a port the gateway binds")
			}
			// Nothing binds for the skipped broker, so the gateway still gets its port.
			s3opt.startMqBroker([]pb.ServerAddress{"127.0.0.1:1"}, "")
			l, err := net.Listen("tcp", pb.NewServerAddress("127.0.0.1", brokerPort, 0).String())
			if err != nil {
				t.Fatalf("gateway port %d taken: %v", brokerPort, err)
			}
			l.Close()
		})
	}
}

func TestS3ExplicitBrokerPortClashIsRejected(t *testing.T) {
	for _, s3opt := range []*S3Options{
		gatewayWithBroker(7777, 0, 17777),
		gatewayWithBroker(8333, 17777, 17777),
	} {
		if err := s3opt.checkMqBrokerPort("mq.broker.port", true); err == nil {
			t.Errorf("explicit -mq.broker.port on gateway port of %d/%d was accepted", *s3opt.port, *s3opt.portGrpc)
		}
	}
}

func TestS3BrokerPortOffTheGatewayIsKept(t *testing.T) {
	s3opt := gatewayWithBroker(8333, 0, 17777)
	if err := s3opt.checkMqBrokerPort("mq.broker.port", true); err != nil || s3opt.mqBroker == nil {
		t.Fatalf("broker on a free port dropped: %v", err)
	}
}
