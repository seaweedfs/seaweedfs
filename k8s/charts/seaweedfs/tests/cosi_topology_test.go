package tests

import "testing"

func TestCosiTopologySpreadConstraints(t *testing.T) {
	_, documents := render(t, "cosi.enabled=true", "cosi.topologySpreadConstraints=- maxSkew: 1")
	driver := findDocument(documents, "Deployment", "vector-test-seaweedfs-objectstorage-provisioner")
	if driver == nil {
		t.Fatal("no cosi Deployment")
	}
	spec := driver["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})
	constraints, ok := spec["topologySpreadConstraints"].([]interface{})
	if !ok || len(constraints) != 1 || constraints[0].(map[string]interface{})["maxSkew"] != 1 {
		t.Fatalf("topologySpreadConstraints %v", spec["topologySpreadConstraints"])
	}
}
