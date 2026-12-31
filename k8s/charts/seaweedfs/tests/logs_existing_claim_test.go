package tests

import (
	"strings"
	"testing"
)

// s3 and sftp take logs.type existingClaim like worker and admin: the claim is
// mounted at /logs and weed writes its logs there instead of to stderr.
func TestLogsExistingClaim(t *testing.T) {
	for _, component := range []string{"s3", "sftp"} {
		t.Run(component, func(t *testing.T) {
			_, documents := render(t, component+".enabled=true", component+".logs.type=existingClaim", component+".logs.claimName=my-logs")
			workload := findDocument(documents, "Deployment", "vector-test-seaweedfs-"+component)
			if workload == nil {
				t.Fatalf("no %s Deployment", component)
			}
			container := firstContainer(workload)
			command := ""
			for _, part := range container["command"].([]interface{}) {
				command += part.(string) + " "
			}
			if !strings.Contains(command, "-logdir=/logs") {
				t.Errorf("command has no -logdir=/logs: %s", command)
			}
			mounted := false
			mounts, _ := container["volumeMounts"].([]interface{})
			for _, m := range mounts {
				if m.(map[string]interface{})["name"] == "logs" {
					mounted = true
				}
			}
			if !mounted {
				t.Error("logs volume is not mounted")
			}
			claim := ""
			volumes, _ := workload["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})["volumes"].([]interface{})
			for _, v := range volumes {
				volume := v.(map[string]interface{})
				if volume["name"] == "logs" {
					if pvc, ok := volume["persistentVolumeClaim"].(map[string]interface{}); ok {
						claim, _ = pvc["claimName"].(string)
					}
				}
			}
			if claim != "my-logs" {
				t.Errorf("logs volume claim %q, want my-logs", claim)
			}
		})
	}
}
