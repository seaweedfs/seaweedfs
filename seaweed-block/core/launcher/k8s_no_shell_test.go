package launcher

import (
	"slices"
	"strings"
	"testing"

	"gopkg.in/yaml.v3"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
)

// Every container of a generated holder pod starts one of our own programs
// directly, from the one image: the image may have no shell. The first ones
// prepare one directory each.
func TestK8sRendererNeedsNoShellInTheImage(t *testing.T) {
	const image, onHost, owner = "registry.example/block:v1", "/srv/block/volumes", "65532:65532"
	locks := []string{"prepare-dir", "--base", durable.HostVolumeLockDir, "--path", durable.HostVolumeLockDir, "--owner", owner, "--mode", "0700"}
	for _, c := range []struct {
		name, protocol, transport, state string
		asRoot                           bool
	}{
		{name: "iSCSI", protocol: "iscsi", state: onHost},
		{name: "NVMe over TCP", protocol: "nvme", transport: "tcp", state: onHost},
		{name: "NVMe over RDMA, as root", protocol: "nvme", transport: "rdma", state: onHost, asRoot: true},
		{name: "ephemeral state", protocol: "iscsi"},
	} {
		t.Run(c.name, func(t *testing.T) {
			plan := sampleWorkloadPlan()
			plan.Protocol, plan.NVMeTransport = c.protocol, c.transport
			manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333", Image: image, StateHostPathBase: c.state, ExternalNVMe: c.asRoot})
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
				if s := main.SecurityContext; c.asRoot != (s != nil && s.RunAsUser != nil && *s.RunAsUser == 0) {
					t.Fatalf("%s: the volume runs as %+v", m.Name, s)
				}
				for _, c := range slices.Concat(pod.InitContainers, pod.Containers) {
					if c.Image != image {
						t.Errorf("%s: container %s has the image %s", m.Name, c.Name, c.Image)
					}
					if len(c.Command) != 1 || !strings.HasPrefix(c.Command[0], "/usr/local/bin/") {
						t.Errorf("%s: container %s starts %q, not a program of ours", m.Name, c.Name, c.Command)
					}
				}
				want := map[string][]string{"lock-permissions": locks}
				if c.state != "" {
					i := slices.IndexFunc(main.Args, func(a string) bool { return strings.HasPrefix(a, "--durable-root=") })
					root := strings.TrimPrefix(main.Args[i], "--durable-root=")
					want["state-permissions"] = []string{"prepare-dir", "--base", stateMountPath, "--path", root, "--owner", owner}
				}
				if len(pod.InitContainers) != len(want) {
					t.Errorf("%s: %d first containers, want %d", m.Name, len(pod.InitContainers), len(want))
				}
				for _, first := range pod.InitContainers {
					if !slices.Equal(first.Command, []string{"/usr/local/bin/sw-block"}) || !slices.Equal(first.Args, want[first.Name]) {
						t.Errorf("%s: container %s runs %q %q, want sw-block %q", m.Name, first.Name, first.Command, first.Args, want[first.Name])
					}
				}
			}
		})
	}
}
