package tests

import "testing"

// Under a URL prefix admin serves /metrics only below it.
func TestAdminServiceMonitorPath(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings []string
		want     interface{}
	}{
		{"root", nil, nil},
		{"urlPrefix", []string{"admin.urlPrefix=/adm"}, "/adm/metrics"},
		{"urlPrefix with slashes", []string{"admin.urlPrefix=adm/"}, "/adm/metrics"},
		{"ingress path", []string{"admin.ingress.enabled=true", "admin.ingress.path=/seaweedfs-admin/"}, "/seaweedfs-admin/metrics"},
	} {
		t.Run(c.name, func(t *testing.T) {
			settings := append([]string{"admin.enabled=true", "admin.secret.adminPassword=pw", "global.seaweedfs.monitoring.enabled=true",
				"admin.readinessProbe.enabled=false", "admin.livenessProbe.enabled=false"}, c.settings...)
			_, documents := render(t, settings...)
			monitor := findDocument(documents, "ServiceMonitor", "vector-test-seaweedfs-admin")
			if monitor == nil {
				t.Fatal("no admin ServiceMonitor")
			}
			endpoint := monitor["spec"].(map[string]interface{})["endpoints"].([]interface{})[0].(map[string]interface{})
			if endpoint["path"] != c.want {
				t.Fatalf("path %v, want %v", endpoint["path"], c.want)
			}
		})
	}
}
