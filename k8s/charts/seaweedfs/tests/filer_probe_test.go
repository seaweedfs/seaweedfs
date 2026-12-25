package tests

import "testing"

// With -disableHttp the filer answers GET / with 404, so only the port can be probed.
func TestFilerProbes(t *testing.T) {
	for _, c := range []struct {
		name     string
		settings []string
		handler  string
		port     int
	}{
		{"default", nil, "httpGet", 8888},
		{"disableHttp", []string{"filer.disableHttp=true", "filer.port=8889"}, "tcpSocket", 8889},
		{"own tcpSocket", []string{"filer.disableHttp=true", "filer.readinessProbe.tcpSocket.port=18888", "filer.livenessProbe.tcpSocket.port=18888"}, "tcpSocket", 18888},
	} {
		t.Run(c.name, func(t *testing.T) {
			_, documents := render(t, c.settings...)
			filer := findDocument(documents, "StatefulSet", "vector-test-seaweedfs-filer")
			if filer == nil {
				t.Fatal("no filer StatefulSet")
			}
			for _, name := range []string{"readinessProbe", "livenessProbe"} {
				probe := firstContainer(filer)[name].(map[string]interface{})
				handler, ok := probe[c.handler].(map[string]interface{})
				if !ok || handler["port"] != c.port {
					t.Errorf("%s: want %s on %d, got %v", name, c.handler, c.port, probe)
				}
			}
		})
	}
}
