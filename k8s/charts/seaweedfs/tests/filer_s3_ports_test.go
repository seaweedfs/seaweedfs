package tests

import (
	"slices"
	"testing"
)

// The s3 Service and Ingress follow the ports of whichever gateway serves S3.
func TestS3PortsFollowTheGateway(t *testing.T) {
	for _, c := range []struct {
		name        string
		settings    []string
		ports       []int
		ingressPort int
	}{
		{"on filer", []string{"filer.s3.enabled=true", "filer.s3.port=9000", "filer.s3.httpsPort=9443", "global.seaweedfs.enableSecurity=true"}, []int{9000, 9443}, 9000},
		{"on filer without security", []string{"filer.s3.enabled=true", "filer.s3.port=9000", "filer.s3.httpsPort=9443"}, []int{9000}, 9000},
		{"standalone next to all-in-one", []string{"allInOne.enabled=true", "s3.enabled=true", "s3.port=9001"}, []int{9001}, 9001},
		{"standalone", []string{"s3.enabled=true", "s3.port=9001", "s3.httpsPort=9444", "filer.s3.enabled=true", "filer.s3.port=9000", "filer.s3.httpsPort=9443"}, []int{9001, 9444}, 9001},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, append([]string{"s3.ingress.enabled=true", "s3.metricsPort=0", "s3.lancePort=0"}, c.settings...)...)
			service := findDocument(documents, "Service", "vector-test-seaweedfs-s3")
			ingress := findDocument(documents, "Ingress", "ingress-vector-test-seaweedfs-s3")
			if service == nil || ingress == nil {
				t.Fatal("no s3 Service or Ingress")
			}
			var ports []int
			for _, port := range service["spec"].(map[string]interface{})["ports"].([]interface{}) {
				ports = append(ports, port.(map[string]interface{})["port"].(int))
			}
			if !slices.Equal(ports, c.ports) {
				t.Errorf("service ports %v, want %v", ports, c.ports)
			}
			path := ingress["spec"].(map[string]interface{})["rules"].([]interface{})[0].(map[string]interface{})["http"].(map[string]interface{})["paths"].([]interface{})[0].(map[string]interface{})
			backend := path["backend"].(map[string]interface{})["service"].(map[string]interface{})
			if port := backend["port"].(map[string]interface{})["number"]; port != c.ingressPort || backend["name"] != "vector-test-seaweedfs-s3" {
				t.Errorf("ingress backend %v port %v, want vector-test-seaweedfs-s3 port %d", backend["name"], port, c.ingressPort)
			}
		})
	}
}
