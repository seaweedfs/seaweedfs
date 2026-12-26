package tests

import "testing"

// The default endpoint is one the release's s3 Service listens on.
func TestCosiEndpoint(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings []string
		want     string
	}{
		{"standalone", []string{"s3.enabled=true"}, "http://vector-test-seaweedfs-s3.default.svc:8333"},
		{"standalone port", []string{"s3.enabled=true", "s3.port=9001", "filer.s3.enabled=true"}, "http://vector-test-seaweedfs-s3.default.svc:9001"},
		{"standalone https", []string{"s3.enabled=true", "s3.httpsPort=8443", "global.seaweedfs.enableSecurity=true"}, "https://vector-test-seaweedfs-s3.default.svc:8443"},
		{"https port without security", []string{"s3.enabled=true", "s3.httpsPort=8443"}, "http://vector-test-seaweedfs-s3.default.svc:8333"},
		{"on filer", []string{"filer.s3.enabled=true", "filer.s3.port=9000"}, "http://vector-test-seaweedfs-s3.default.svc:9000"},
		{"on filer https", []string{"filer.s3.enabled=true", "filer.s3.httpsPort=443", "global.seaweedfs.enableSecurity=true"}, "https://vector-test-seaweedfs-filer.default.svc:443"},
		{"on filer https port without security", []string{"filer.s3.enabled=true", "filer.s3.httpsPort=8443"}, "http://vector-test-seaweedfs-s3.default.svc:8333"},
		{"ingress", []string{"s3.enabled=true", "s3.ingress.enabled=true", "s3.ingress.host=s3.example.com"}, "https://s3.example.com"},
		{"own", []string{"s3.enabled=true", "cosi.endpoint=https://own.example.com"}, "https://own.example.com"},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, append([]string{"cosi.enabled=true"}, c.settings...)...)
			driver := findDocument(documents, "Deployment", "vector-test-seaweedfs-objectstorage-provisioner")
			if driver == nil {
				t.Fatal("no cosi Deployment")
			}
			got := ""
			for _, env := range firstContainer(driver)["env"].([]interface{}) {
				if e := env.(map[string]interface{}); e["name"] == "ENDPOINT" {
					got, _ = e["value"].(string)
				}
			}
			if got != c.want {
				t.Fatalf("ENDPOINT %s, want %s", got, c.want)
			}
		})
	}
}
