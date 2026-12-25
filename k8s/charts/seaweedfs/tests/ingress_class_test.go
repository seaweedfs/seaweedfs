package tests

import "testing"

// The API server rejects ingressClassName: "", so an unset class is left out
// and the cluster's default class applies.
func TestIngressWithoutClassName(t *testing.T) {
	for _, c := range []struct{ name, values, ingress string }{
		{"master", "master.ingress", "ingress-vector-test-seaweedfs-master"},
		{"s3", "s3.ingress", "ingress-vector-test-seaweedfs-s3"},
	} {
		t.Run(c.name, func(t *testing.T) {
			for _, className := range []string{"", "nginx"} {
				settings := []string{"s3.enabled=true", c.values + ".enabled=true"}
				if className != "" {
					settings = append(settings, c.values+".className="+className)
				}
				_, documents := render(t, settings...)
				ingress := findDocument(documents, "Ingress", c.ingress)
				if ingress == nil {
					t.Fatal("no ingress")
				}
				got, set := ingress["spec"].(map[string]interface{})["ingressClassName"]
				if set != (className != "") || (set && got != className) {
					t.Fatalf("className %q: ingressClassName %q, present %v", className, got, set)
				}
			}
		})
	}
}
