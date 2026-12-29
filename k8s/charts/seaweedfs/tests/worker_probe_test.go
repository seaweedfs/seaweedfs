package tests

import (
	"os/exec"
	"strings"
	"testing"
)

func TestWorkerProbesWithoutMetricsPort(t *testing.T) {
	if _, err := exec.LookPath("helm"); err != nil {
		t.Skip("helm is not installed")
	}
	const worker = "worker.enabled=true,worker.adminServer=admin:12535,worker.metricsPort=0"
	for _, c := range []struct {
		settings string
		want     string
	}{
		{"worker.readinessProbe.enabled=false", "worker.livenessProbe.httpGet.port"},
		{
			"worker.livenessProbe.enabled=false,worker.readinessProbe.httpGet=null,worker.readinessProbe.tcpSocket.port=metrics",
			"worker.readinessProbe.tcpSocket.port",
		},
	} {
		output, err := exec.Command("helm", "template", "test", "..", "--set", worker, "--set", c.settings).CombinedOutput()
		if err == nil {
			t.Errorf("expected %s to require worker.metricsPort", c.want)
		} else if !strings.Contains(string(output), "worker.metricsPort") || !strings.Contains(string(output), c.want) {
			t.Errorf("expected error naming worker.metricsPort and %s, got %s", c.want, output)
		}
	}

	// The chart renders httpGet when both handlers are configured.
	render(t, worker, "worker.readinessProbe.enabled=false",
		"worker.livenessProbe.httpGet.port=8080", "worker.livenessProbe.tcpSocket.port=metrics")
}
