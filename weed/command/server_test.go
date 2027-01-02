package command

import (
	"math"
	"strconv"
	"strings"
	"testing"
	"time"

	flag "github.com/seaweedfs/seaweedfs/weed/util/fla9"
)

func TestServerFilerDisableHttpFlag(t *testing.T) {
	flag := cmdServer.Flag.Lookup("filer.disableHttp")
	if flag == nil {
		t.Fatal("weed server does not expose -filer.disableHttp")
	}
	if flag.DefValue != "false" {
		t.Fatalf("-filer.disableHttp default = %q, want false", flag.DefValue)
	}
}

func TestServerGatewayDataCenterFlags(t *testing.T) {
	for _, name := range []string{"s3.dataCenter", "sftp.dataCenter"} {
		flag := cmdServer.Flag.Lookup(name)
		if flag == nil {
			t.Fatalf("weed server does not expose -%s", name)
		}
		if flag.DefValue != "" {
			t.Fatalf("-%s default = %q, want empty", name, flag.DefValue)
		}
	}
}

// weed filer, weed server and weed mini run the gateway of weed s3. They take
// its options as -s3.*, or share one of their own.
func TestS3OptionsOfCommandsThatRunTheGateway(t *testing.T) {
	setByTheCommand := map[string]bool{"filer": true, "localFilerSocket": true}
	for _, command := range []*Command{cmdFiler, cmdServer, cmdMini} {
		cmdS3.Flag.VisitAll(func(f *flag.Flag) {
			if setByTheCommand[f.Name] || strings.HasPrefix(f.Usage, "deprecated") {
				return
			}
			if command.Flag.Lookup("s3."+f.Name) != nil || command.Flag.Lookup(f.Name) != nil {
				return
			}
			t.Errorf("weed %s does not take -s3.%s", command.Name(), f.Name)
		})
	}
}

func TestServerStartsAtMostOneMqBroker(t *testing.T) {
	for _, tc := range []struct {
		name                           string
		s3, broker, passed, agent, tls bool
		wantStandalone, wantBesideS3   bool
	}{
		{name: "nothing", tls: true},
		{name: "-s3 with TLS", s3: true, tls: true, wantBesideS3: true},
		{name: "-s3 without TLS", s3: true},
		{name: "-s3 -mq.broker=false with TLS", s3: true, passed: true, tls: true},
		{name: "-s3 -mq.broker without TLS", s3: true, broker: true, passed: true, wantStandalone: true},
		{name: "-mq.broker", broker: true, passed: true, wantStandalone: true},
		{name: "-mq.broker=false", passed: true, tls: true},
		{name: "-s3 -mq.agent", s3: true, agent: true, tls: true, wantStandalone: true},
		{name: "-s3 -mq.agent -mq.broker=false", s3: true, passed: true, agent: true, tls: true, wantStandalone: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withMqBrokerTLS(t, tc.tls)
			// runServer turns -mq.agent into -mq.broker before deciding.
			broker := tc.broker || tc.agent
			besideS3 := serverRunsMqBrokerBesideS3(tc.s3, broker, tc.passed)
			if broker != tc.wantStandalone || besideS3 != tc.wantBesideS3 {
				t.Fatalf("standalone %v beside S3 %v, want %v %v", broker, besideS3, tc.wantStandalone, tc.wantBesideS3)
			}
			if broker && besideS3 {
				t.Fatal("two brokers would start")
			}
		})
	}
}

// weed server -s3 -filer.port.public=17777, which -s3 turns the filer on for.
func TestServerDefaultBrokerYieldsToFilerPublicPort(t *testing.T) {
	startFiler, publicPort := *isStartingFiler, *filerOptions.publicPort
	t.Cleanup(func() { *isStartingFiler, *filerOptions.publicPort = startFiler, publicPort })
	*isStartingFiler, *filerOptions.publicPort = true, 17777

	s3opt := gatewayWithBroker(8333, 0, 17777)
	if err := s3opt.checkMqBrokerPort("mq.broker.port", false, serverPortsBesideS3()...); err != nil || s3opt.mqBroker != nil {
		t.Fatalf("default broker on the filer public port: err %v, broker kept %v", err, s3opt.mqBroker != nil)
	}
	s3opt = gatewayWithBroker(8333, 0, 17777)
	if err := s3opt.checkMqBrokerPort("mq.broker.port", true, serverPortsBesideS3()...); err == nil {
		t.Fatal("explicit -mq.broker.port on the filer public port was accepted")
	}
}

func TestServerDefaultBrokerYieldsToVolumeGrpcPort(t *testing.T) {
	volumePort, volumeGrpcPort, startVolume := *serverOptions.v.port, *serverOptions.v.portGrpc, *isStartingVolumeServer
	t.Cleanup(func() {
		*serverOptions.v.port, *serverOptions.v.portGrpc, *isStartingVolumeServer = volumePort, volumeGrpcPort, startVolume
	})
	*serverOptions.v.port, *serverOptions.v.portGrpc, *isStartingVolumeServer = 7777, 0, true

	s3opt := gatewayWithBroker(8333, 0, 17777)
	if err := s3opt.checkMqBrokerPort("mq.broker.port", false, serverPortsBesideS3()...); err != nil || s3opt.mqBroker != nil {
		t.Fatalf("default broker on the volume gRPC port: err %v, broker kept %v", err, s3opt.mqBroker != nil)
	}
	s3opt = gatewayWithBroker(8333, 0, 17777)
	if err := s3opt.checkMqBrokerPort("mq.broker.port", true, serverPortsBesideS3()...); err == nil {
		t.Fatal("explicit -mq.broker.port on the volume gRPC port was accepted")
	}

	publicPort := *serverOptions.v.publicPort
	t.Cleanup(func() { *serverOptions.v.publicPort = publicPort })
	*serverOptions.v.port, *serverOptions.v.publicPort = 8080, 17777
	s3opt = gatewayWithBroker(8333, 0, 17777)
	if err := s3opt.checkMqBrokerPort("mq.broker.port", false, serverPortsBesideS3()...); err != nil || s3opt.mqBroker != nil {
		t.Fatalf("default broker on the volume public port: err %v, broker kept %v", err, s3opt.mqBroker != nil)
	}
}

func TestServerMqBrokerFlagDefaults(t *testing.T) {
	for name, want := range map[string]string{
		"mq.broker":      "false",
		"mq.broker.port": "17777",
	} {
		flag := cmdServer.Flag.Lookup(name)
		if flag == nil {
			t.Fatalf("weed server does not expose -%s", name)
		}
		if flag.DefValue != want {
			t.Errorf("-%s default = %q, want %q", name, flag.DefValue, want)
		}
	}
}

func TestIdleTimeoutSeconds(t *testing.T) {
	if got := idleTimeoutSeconds(nil); got != 10*time.Second {
		t.Fatalf("idleTimeoutSeconds(nil) = %v, want 10s", got)
	}
	zero, neg, five := 0, -3, 5
	for _, tc := range []struct {
		name    string
		seconds *int
		want    time.Duration
	}{
		{"zero disables", &zero, 0},
		{"negative disables", &neg, 0},
		{"positive converts", &five, 5 * time.Second},
	} {
		if got := idleTimeoutSeconds(tc.seconds); got != tc.want {
			t.Errorf("%s: idleTimeoutSeconds = %v, want %v", tc.name, got, tc.want)
		}
	}
	// Only 64-bit int can exceed the clamp threshold.
	if strconv.IntSize == 64 {
		huge := math.MaxInt
		want := time.Duration(math.MaxInt64/int64(time.Second)) * time.Second
		if got := idleTimeoutSeconds(&huge); got != want {
			t.Errorf("huge clamps: idleTimeoutSeconds = %v, want %v", got, want)
		}
	}
}

// -volume.disk lists one type per data folder; the list itself names no disk.
func TestEmbeddedFilerDiskTypeIsThatOfOneFolder(t *testing.T) {
	for _, c := range [][3]string{
		{"", "", ""},
		{"", "ssd", "ssd"},
		{"", "ssd,hdd", "ssd"},
		{"nvme", "ssd,hdd", "nvme"},
	} {
		if got := *embeddedFilerDiskType(&c[0], &c[1]); got != c[2] {
			t.Errorf("-filer.disk=%q -volume.disk=%q: filer writes to %q, want %q", c[0], c[1], got, c[2])
		}
	}
}
