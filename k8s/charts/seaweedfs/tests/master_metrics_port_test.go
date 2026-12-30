package tests

import (
	"slices"
	"testing"
)

// The master always serves -metricsPort, and its Service always exposes it, so
// the container declares the port whether or not chart monitoring is enabled.
func TestMasterMetricsContainerPort(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings []string
		want     int
	}{
		{"monitoring disabled", nil, 9327},
		{"monitoring enabled", []string{"global.seaweedfs.monitoring.enabled=true"}, 9327},
		{"custom port", []string{"master.metricsPort=9400"}, 9400},
		{"metrics port unset", []string{"master.metricsPort=0"}, 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, c.settings...)
			master := findDocument(documents, "StatefulSet", "vector-test-seaweedfs-master")
			if master == nil {
				t.Fatal("no master StatefulSet")
			}
			ports, _ := firstContainer(master)["ports"].([]interface{})
			if got := namedPort(ports, "metrics", "containerPort"); got != c.want {
				t.Fatalf("metrics containerPort %d, want %d", got, c.want)
			}
			declared := slices.ContainsFunc(ports, func(port interface{}) bool {
				return port.(map[string]interface{})["name"] == "metrics"
			})
			if declared != (c.want != 0) {
				t.Fatalf("metrics port declared: %v, want %v", declared, c.want != 0)
			}
		})
	}
}
