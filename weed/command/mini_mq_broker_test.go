package command

import (
	"net"
	"strconv"
	"strings"
	"testing"
)

func TestMqBrokerDefaultPortBelowEphemeralFloor(t *testing.T) {
	if defaultMqBrokerPort >= linuxEphemeralPortFloor {
		t.Fatalf("default broker port %d must stay below the ephemeral floor %d", defaultMqBrokerPort, linuxEphemeralPortFloor)
	}
	for _, c := range []struct {
		name string
		cmd  *Command
		flag string
	}{
		{"mini", cmdMini, "mq.broker.port"},
		{"s3", cmdS3, "mq.broker.port"},
		{"server", cmdServer, "mq.broker.port"},
		{"mq.broker", cmdMqBroker, "port"},
	} {
		flag := c.cmd.Flag.Lookup(c.flag)
		if flag == nil {
			t.Fatalf("%s: flag -%s not registered", c.name, c.flag)
		}
		if flag.DefValue != strconv.Itoa(defaultMqBrokerPort) {
			t.Errorf("%s -%s default = %s, want %d", c.name, c.flag, flag.DefValue, defaultMqBrokerPort)
		}
	}
	if flag := cmdMini.Flag.Lookup("mq.broker"); flag == nil || flag.DefValue != "true" {
		t.Fatalf("mini -mq.broker should default to true, got %v", flag)
	}
}

func TestMiniRunsMqBrokerOnlyBesideS3(t *testing.T) {
	// Mini keeps its broker on by default without grpc.msg_broker TLS.
	withMqBrokerTLS(t, false)
	oldS3, oldBroker := *miniEnableS3, *miniEnableMqBroker
	defer func() { *miniEnableS3, *miniEnableMqBroker = oldS3, oldBroker }()
	for _, tc := range []struct {
		s3, broker, want bool
	}{
		{true, true, true},
		{true, false, false},
		{false, true, false},
		{false, false, false},
	} {
		*miniEnableS3, *miniEnableMqBroker = tc.s3, tc.broker
		if got := miniRunsMqBroker(); got != tc.want {
			t.Errorf("-s3=%v -mq.broker=%v: runs broker %v, want %v", tc.s3, tc.broker, got, tc.want)
		}
	}
}

// The broker port takes part in mini's port layout, so it cannot silently
// share a port with another mini service.
func TestMiniMqBrokerPortJoinsPortLayout(t *testing.T) {
	oldS3, oldBroker, oldS3Port, oldBrokerPort, oldVector, oldFlags := *miniEnableS3, *miniEnableMqBroker, *miniS3Options.port, *miniMqBrokerOptions.port, *miniVector, explicitFlags
	defer func() {
		*miniEnableS3, *miniEnableMqBroker, *miniS3Options.port, *miniMqBrokerOptions.port, *miniVector, explicitFlags = oldS3, oldBroker, oldS3Port, oldBrokerPort, oldVector, oldFlags
	}()
	*miniEnableS3, *miniEnableMqBroker, *miniVector = true, true, false
	*miniS3Options.port = 8333
	*miniMqBrokerOptions.port = 8333
	explicitFlags = map[string]bool{"s3.port": true, "mq.broker.port": true}
	err := ensureAllPortsAvailableOnIP("127.0.0.1", false)
	if err == nil || !strings.Contains(err.Error(), "shared by explicit flags s3.port and mq.broker.port") {
		t.Fatalf("broker port conflict not rejected: %v", err)
	}
}

func TestMiniExplicitS3GrpcPortIsReservedFromBroker(t *testing.T) {
	saved := []*int{miniMasterOptions.port, miniFilerOptions.port, miniOptions.v.port, miniS3Options.port,
		miniS3Options.portGrpc, miniS3Options.portIceberg, miniS3Options.portLance, miniMqBrokerOptions.port}
	values := make([]int, len(saved))
	for i, p := range saved {
		values[i] = *p
	}
	oldS3, oldBroker, oldVector, oldWebDav, oldFlags := *miniEnableS3, *miniEnableMqBroker, *miniVector, *miniEnableWebDAV, explicitFlags
	defer func() {
		for i, p := range saved {
			*p = values[i]
		}
		*miniEnableS3, *miniEnableMqBroker, *miniVector, *miniEnableWebDAV, explicitFlags = oldS3, oldBroker, oldVector, oldWebDav, oldFlags
	}()
	*miniEnableS3, *miniEnableMqBroker, *miniVector, *miniEnableWebDAV = true, true, false, false
	*miniS3Options.portIceberg, *miniS3Options.portLance = 0, 0
	port := freePort(t)
	*miniS3Options.portGrpc, *miniMqBrokerOptions.port = port, port
	explicitFlags = map[string]bool{"s3.port.grpc": true, "mq.broker.port": true}
	err := ensureAllPortsAvailableOnIP("127.0.0.1", false)
	if err == nil || !strings.Contains(err.Error(), "mq.broker.port") {
		t.Fatalf("explicit broker port on the explicit S3 gRPC port not rejected: %v", err)
	}
}

// The filer's HTTP port is taken, so it moves; its old derived gRPC port is
// also the explicit S3 gRPC port, which must stay reserved from the broker.
func TestMiniMovedFilerKeepsExplicitS3GrpcPortReserved(t *testing.T) {
	saved := []*int{miniMasterOptions.port, miniFilerOptions.port, miniFilerOptions.portGrpc, miniOptions.v.port, miniS3Options.port,
		miniS3Options.portGrpc, miniS3Options.portIceberg, miniS3Options.portLance, miniMqBrokerOptions.port}
	values := make([]int, len(saved))
	for i, p := range saved {
		values[i] = *p
	}
	oldS3, oldBroker, oldVector, oldWebDav, oldFlags := *miniEnableS3, *miniEnableMqBroker, *miniVector, *miniEnableWebDAV, explicitFlags
	defer func() {
		for i, p := range saved {
			*p = values[i]
		}
		*miniEnableS3, *miniEnableMqBroker, *miniVector, *miniEnableWebDAV, explicitFlags = oldS3, oldBroker, oldVector, oldWebDav, oldFlags
	}()
	var held net.Listener
	filerPort := 0
	for p := 20000; p < 30000 && held == nil; p += 7 {
		l, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(p))
		if err != nil {
			continue
		}
		if probe, err := net.Listen("tcp", "127.0.0.1:"+strconv.Itoa(p+GrpcPortOffset)); err == nil {
			probe.Close()
			held, filerPort = l, p
		} else {
			l.Close()
		}
	}
	if held == nil {
		t.Skip("no free port pair")
	}
	defer held.Close()
	*miniEnableS3, *miniEnableMqBroker, *miniVector, *miniEnableWebDAV = true, true, false, false
	*miniS3Options.portIceberg, *miniS3Options.portLance = 0, 0
	*miniFilerOptions.port, *miniFilerOptions.portGrpc = filerPort, 0
	*miniS3Options.portGrpc, *miniMqBrokerOptions.port = filerPort+GrpcPortOffset, filerPort+GrpcPortOffset
	explicitFlags = map[string]bool{"s3.port.grpc": true, "mq.broker.port": true}
	err := ensureAllPortsAvailableOnIP("127.0.0.1", false)
	if err == nil || !strings.Contains(err.Error(), "mq.broker.port") {
		t.Fatalf("explicit broker port on the explicit S3 gRPC port not rejected after the filer moved: %v", err)
	}
}

func TestMiniListsMqBrokerOnlyWhenRunning(t *testing.T) {
	oldS3, oldBroker, oldIp, oldPort := *miniEnableS3, *miniEnableMqBroker, *miniIp, *miniMqBrokerOptions.port
	defer func() {
		*miniEnableS3, *miniEnableMqBroker, *miniIp, *miniMqBrokerOptions.port = oldS3, oldBroker, oldIp, oldPort
		miniMqBrokerOptions.bound.Store(false)
	}()
	*miniIp, *miniMqBrokerOptions.port = "127.0.0.1", 17777
	hasRow := func() bool {
		for _, s := range miniStartupServices() {
			if s == "MQ Broker" {
				return true
			}
		}
		return false
	}
	for _, tc := range []struct {
		name              string
		s3, broker, bound bool
		wantRow           bool
		wantAddr          string
	}{
		{"running", true, true, true, true, "127.0.0.1:17777"},
		{"failed to bind", true, true, false, true, ""},
		{"turned off", true, false, false, false, ""},
		{"no S3", false, true, false, false, ""},
	} {
		*miniEnableS3, *miniEnableMqBroker = tc.s3, tc.broker
		miniMqBrokerOptions.bound.Store(tc.bound)
		if got := hasRow(); got != tc.wantRow {
			t.Errorf("%s: progress row %v, want %v", tc.name, got, tc.wantRow)
		}
		if got := miniMqBrokerAddress(); got != tc.wantAddr {
			t.Errorf("%s: banner address %q, want %q", tc.name, got, tc.wantAddr)
		}
	}
}
