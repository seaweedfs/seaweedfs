package tests

import (
	"fmt"
	"os/exec"
	"strings"
	"testing"
)

const security = "global.seaweedfs.enableSecurity=true"

type brokerGateway struct {
	name     string
	settings []string
	kind     string
	object   string
	prefix   string
	broker   string
	port     string
}

var brokerGateways = []brokerGateway{
	{"s3", []string{"s3.enabled=true"}, "Deployment", "vector-test-seaweedfs-s3", "", "s3.mqBroker", "s3.mqBrokerPort"},
	{"filer.s3", []string{"filer.s3.enabled=true"}, "StatefulSet", "vector-test-seaweedfs-filer", "s3.", "filer.s3.mqBroker", "filer.s3.mqBrokerPort"},
	{"allInOne", []string{"allInOne.enabled=true", "allInOne.s3.enabled=true"}, "Deployment", "vector-test-seaweedfs-all-in-one", "", "allInOne.s3.mqBroker", "allInOne.s3.mqBrokerPort"},
}

func firstContainer(workload map[string]interface{}) map[string]interface{} {
	return workload["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})["containers"].([]interface{})[0].(map[string]interface{})
}

// brokerFlags returns the broker flags of the workload's first container.
func brokerFlags(workload map[string]interface{}) []string {
	container := firstContainer(workload)
	var words []string
	for _, key := range []string{"command", "args"} {
		if list, ok := container[key].([]interface{}); ok {
			for _, word := range list {
				words = append(words, strings.Fields(word.(string))...)
			}
		}
	}
	var flags []string
	for _, word := range words {
		if strings.Contains(word, "mq.broker") {
			flags = append(flags, word)
		}
	}
	return flags
}

func namedPort(ports []interface{}, name, field string) int {
	for _, port := range ports {
		if p := port.(map[string]interface{}); p["name"] == name {
			return p[field].(int)
		}
	}
	return 0
}

func policyAllows(policy map[string]interface{}, want int) bool {
	rules, _ := policy["spec"].(map[string]interface{})["ingress"].([]interface{})
	for _, rule := range rules {
		ports, _ := rule.(map[string]interface{})["ports"].([]interface{})
		for _, port := range ports {
			if port.(map[string]interface{})["port"] == want {
				return true
			}
		}
	}
	return false
}

// checkBroker asserts the flags, that the broker port is declared and
// admitted exactly when the broker runs, so a broker that runs with its port
// blocked fails, and that no Service ever carries it.
func checkBroker(t *testing.T, gateway brokerGateway, label string, settings []string, wantFlags []string, wantPort int) {
	t.Helper()
	_, documents := render(t, append(append([]string{"networkPolicy.enabled=true"}, gateway.settings...), settings...)...)
	label = fmt.Sprintf("%s %s", gateway.name, label)

	workload := findDocument(documents, gateway.kind, gateway.object)
	if workload == nil {
		t.Fatalf("%s: no %s %s", label, gateway.kind, gateway.object)
	}
	if got := brokerFlags(workload); strings.Join(got, " ") != strings.Join(wantFlags, " ") {
		t.Errorf("%s: broker flags %q, want %q", label, got, wantFlags)
	}

	containerPorts, _ := firstContainer(workload)["ports"].([]interface{})
	if got := namedPort(containerPorts, "swfs-mq-broker", "containerPort"); got != wantPort {
		t.Errorf("%s: containerPort %d, want %d", label, got, wantPort)
	}

	// Clients find brokers through the master and dial the pod, so a Service
	// port would only publish the broker through a LoadBalancer or NodePort.
	for _, document := range documents {
		if document["kind"] != "Service" {
			continue
		}
		for _, port := range document["spec"].(map[string]interface{})["ports"].([]interface{}) {
			p := port.(map[string]interface{})
			if p["name"] == "swfs-mq-broker" || p["port"] == 17777 || p["targetPort"] == 17777 || (wantPort != 0 && (p["port"] == wantPort || p["targetPort"] == wantPort)) {
				t.Errorf("%s: Service %v carries the broker port: %v", label, document["metadata"].(map[string]interface{})["name"], p)
			}
		}
	}

	policy := findDocument(documents, "NetworkPolicy", gateway.object)
	if policy == nil {
		t.Fatalf("%s: no NetworkPolicy %s", label, gateway.object)
	}
	if wantPort != 0 && !policyAllows(policy, wantPort) {
		t.Errorf("%s: NetworkPolicy does not admit broker port %d", label, wantPort)
	}
	for _, port := range []int{17777, 18887} {
		if port != wantPort && policyAllows(policy, port) {
			t.Errorf("%s: NetworkPolicy admits %d with no broker on it", label, port)
		}
	}
}

func TestMqBrokerModes(t *testing.T) {
	for _, gateway := range brokerGateways {
		on := "-" + gateway.prefix + "mq.broker=true"
		off := "-" + gateway.prefix + "mq.broker=false"
		port := "-" + gateway.prefix + "mq.broker.port=18887"
		cases := []struct {
			label     string
			settings  []string
			wantFlags []string
			wantPort  int
		}{
			{"auto without security", nil, nil, 0},
			{"auto with security", []string{security}, nil, 17777},
			{"auto with security, custom port", []string{security, gateway.port + "=18887"}, []string{port}, 18887},
			{"auto without security, custom port", []string{gateway.port + "=18887"}, nil, 0},
			{"true", []string{gateway.broker + "=true"}, []string{on}, 17777},
			{"true, custom port", []string{gateway.broker + "=true", gateway.port + "=18887"}, []string{on, port}, 18887},
			{"false with security", []string{security, gateway.broker + "=false"}, []string{off}, 0},
			{"true, port 0", []string{gateway.broker + "=true", gateway.port + "=0"}, []string{off}, 0},
		}
		for _, c := range cases {
			checkBroker(t, gateway, c.label, c.settings, c.wantFlags, c.wantPort)
		}
	}
}

func TestMqBrokerAllInOneInherits(t *testing.T) {
	allInOne := brokerGateways[2]
	cases := []struct {
		label     string
		settings  []string
		wantFlags []string
		wantPort  int
	}{
		{"null inherits s3.mqBroker=true", []string{"s3.mqBroker=true"}, []string{"-mq.broker=true"}, 17777},
		{"null inherits s3.mqBroker=false", []string{security, "s3.mqBroker=false"}, []string{"-mq.broker=false"}, 0},
		{"explicit auto overrides s3.mqBroker=false", []string{security, "s3.mqBroker=false", "allInOne.s3.mqBroker=auto"}, nil, 17777},
		{"null inherits s3.mqBrokerPort", []string{security, "s3.mqBrokerPort=18887"}, []string{"-mq.broker.port=18887"}, 18887},
		{"explicit port overrides s3.mqBrokerPort=0", []string{security, "s3.mqBrokerPort=0", "allInOne.s3.mqBrokerPort=18887"}, []string{"-mq.broker.port=18887"}, 18887},
	}
	for _, c := range cases {
		checkBroker(t, allInOne, c.label, c.settings, c.wantFlags, c.wantPort)
	}
}

func TestMqBrokerTLSOnlyWithSecurity(t *testing.T) {
	for _, secured := range []bool{false, true} {
		// filer JWT signing writes security.toml without enableSecurity
		settings := []string{"s3.enabled=true", "global.seaweedfs.securityConfig.jwtSigning.filerWrite=true"}
		if secured {
			settings = append(settings, security)
		}
		_, documents := render(t, settings...)
		secret := findDocument(documents, "Secret", "vector-test-seaweedfs-security-config")
		if secret == nil {
			t.Fatalf("security %v: no security config Secret", secured)
		}
		toml := secret["stringData"].(map[string]interface{})["security.toml"].(string)
		section := "[grpc.msg_broker]\ncert = \"/usr/local/share/ca-certificates/client/tls.crt\"\nkey  = \"/usr/local/share/ca-certificates/client/tls.key\""
		if got := strings.Contains(toml, section); got != secured {
			t.Errorf("security %v: [grpc.msg_broker] with the client cert present = %v\n%s", secured, got, toml)
		}
		if !secured && strings.Contains(toml, "[grpc.msg_broker]") {
			t.Errorf("[grpc.msg_broker] written without enableSecurity")
		}
	}
}

func TestMqBrokerRejectsUnknownValue(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	output, err := exec.Command("helm", "template", "test", "..", "--set", "s3.enabled=true", "--set", "s3.mqBroker=yes").CombinedOutput()
	if err == nil || !strings.Contains(string(output), `s3.mqBroker must be auto, true or false, not "yes"`) {
		t.Fatalf("s3.mqBroker=yes accepted: %v %s", err, output)
	}
}
