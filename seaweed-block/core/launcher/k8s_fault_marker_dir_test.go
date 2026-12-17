package launcher

import (
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// The generated blockvolume passes --fault-marker-dir, the
// node's own /var/lib/sw-block/faults (hostPath on the node's root disk,
// DirectoryOrCreate), mounted at the same path and handed to the image's
// user (65532) by a root init container before the holder starts, for
// every rendered shape.
func TestK8sRendererGivesTheBlockVolumeItsFaultMarkerDirectory(t *testing.T) {
	const dir = "/var/lib/sw-block/faults"
	for name, cfg := range map[string]K8sRenderConfig{
		"default":        {MasterAddr: "m:9333"},
		"state hostPath": {MasterAddr: "m:9333", StateHostPathBase: "/var/lib/sw-block/run"},
		"master TLS":     {MasterAddr: "m:9333", MasterTLSSecretPrefix: "sw-block-node-tls"},
	} {
		t.Run(name, func(t *testing.T) {
			manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), cfg)
			if err != nil {
				t.Fatal(err)
			}
			for _, m := range manifests {
				var d blockVolumeDeployment
				if err := yaml.Unmarshal(m.YAML, &d); err != nil {
					t.Fatal(err)
				}
				pod := d.Spec.Template.Spec
				main := pod.Containers[0]
				if !slices.Contains(main.Args, "--fault-marker-dir="+dir) {
					t.Fatalf("%s: blockvolume args %v lack --fault-marker-dir=%s", m.Name, main.Args, dir)
				}
				vol := mountedVolume(main, dir)
				if vol == "" {
					t.Fatalf("%s: the blockvolume container does not mount %s:\n%s", m.Name, dir, m.YAML)
				}
				var host *hostPath
				for _, v := range pod.Volumes {
					if v.Name == vol {
						host = v.HostPath
					}
				}
				if host == nil || host.Path != dir || host.Type != "DirectoryOrCreate" {
					t.Fatalf("%s: volume %q is not the node's %s (hostPath, DirectoryOrCreate): %+v", m.Name, vol, dir, host)
				}
				owned := false
				for _, c := range pod.InitContainers {
					if mountedVolume(c, dir) == vol && c.SecurityContext != nil && c.SecurityContext.RunAsUser != nil && *c.SecurityContext.RunAsUser == 0 &&
						strings.Contains(strings.Join(c.Args, " "), "chown 65532:65532 \""+dir+"\"") {
						owned = true
					}
				}
				if !owned {
					t.Fatalf("%s: no root init container hands %s to 65532:\n%s", m.Name, dir, m.YAML)
				}
			}
		})
	}
}
