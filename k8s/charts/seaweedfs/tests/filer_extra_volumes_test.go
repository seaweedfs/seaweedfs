package tests

import "testing"

func TestFilerExtraVolumes(t *testing.T) {
	for _, tc := range []struct {
		name, volumes, mounts, want string
	}{
		{"lists", `[{"name":"{{ .Release.Name }}","emptyDir":{"medium":"Memory"}}]`, `[{"name":"{{ .Release.Name }}","mountPath":"/tmp"}]`, "vector-test"},
		{"strings", `"- name: {{ .Release.Name }}\n  emptyDir:\n    medium: Memory"`, `"- name: {{ .Release.Name }}\n  mountPath: /tmp"`, "vector-test"},
		{"empty lists", `[]`, `[]`, "seaweedfs-tmp"},
		{"empty strings", `""`, `""`, "seaweedfs-tmp"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, docs := renderWithArgs(t,
				"--set", "filer.containerSecurityContext.enabled=true,filer.containerSecurityContext.readOnlyRootFilesystem=true",
				"--set-json", "filer.extraVolumes="+tc.volumes,
				"--set-json", "filer.extraVolumeMounts="+tc.mounts)
			filer := findDocument(docs, "StatefulSet", "vector-test-seaweedfs-filer")
			if filer == nil {
				t.Fatal("no filer StatefulSet")
			}
			spec := filer["spec"].(map[string]interface{})["template"].(map[string]interface{})["spec"].(map[string]interface{})
			var volumes, mounts int
			for _, item := range spec["volumes"].([]interface{}) {
				v := item.(map[string]interface{})
				if v["name"] == "seaweedfs-tmp" || v["name"] == "vector-test" {
					volumes++
					if v["name"] != tc.want || v["emptyDir"] == nil {
						t.Errorf("unexpected temporary volume: %v", v)
					}
				}
			}
			for _, item := range firstContainer(filer)["volumeMounts"].([]interface{}) {
				m := item.(map[string]interface{})
				if m["mountPath"] == "/tmp" {
					mounts++
					if m["name"] != tc.want {
						t.Errorf("unexpected /tmp mount: %v", m)
					}
				}
			}
			if volumes != 1 || mounts != 1 {
				t.Errorf("want one temporary volume and mount, got %d and %d", volumes, mounts)
			}
		})
	}
}
