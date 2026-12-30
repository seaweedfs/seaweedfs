package launcher

import (
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"gopkg.in/yaml.v3"
)

// mountedVolume returns the pod volume c mounts at mountPath ("" when none).
func mountedVolume(c container, mountPath string) string {
	for _, m := range c.VolumeMounts {
		if m.MountPath == mountPath {
			return m.Name
		}
	}
	return ""
}

// The generated blockvolume runs as the image's user (65532) and takes its
// host volume lock in durable.HostVolumeLockDir, so the pod must give it
// that directory: the node's own (one lock per node, whichever pod runs the
// volume) and owned by 65532 before the container starts, for every
// rendered shape.
func TestK8sRendererGivesTheBlockVolumeItsHostLockDirectory(t *testing.T) {
	for name, cfg := range map[string]K8sRenderConfig{
		"default":         {MasterAddr: "m:9333"},
		"state hostPath":  {MasterAddr: "m:9333", StateHostPathBase: "/var/lib/sw-block/run"},
		"master TLS":      {MasterAddr: "m:9333", MasterTLSSecretPrefix: "sw-block-node-tls"},
		"PVC owner":       {MasterAddr: "m:9333", OwnerReferenceToPVC: true},
		"external iSCSI":  {MasterAddr: "m:9333", ExternalISCSI: true, ISCSICHAP: CHAPSecretRef{Name: "chap"}},
		"status endpoint": {MasterAddr: "m:9333", EnableStatus: true},
	} {
		t.Run(name, func(t *testing.T) {
			plan := sampleWorkloadPlan()
			if cfg.ExternalISCSI {
				for i := range plan.Replicas {
					plan.Replicas[i].DataAddr = "10.0.0.1:9201"
					plan.Replicas[i].CtrlAddr = "10.0.0.1:9101"
				}
			}
			manifests, err := RenderBlockVolumeDeployments(plan, cfg)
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
				lockVol := mountedVolume(main, durable.HostVolumeLockDir)
				if lockVol == "" {
					t.Fatalf("%s: the blockvolume container has no %s; it exits at start (lock directory unavailable):\n%s", m.Name, durable.HostVolumeLockDir, m.YAML)
				}
				var host *hostPath
				for _, v := range pod.Volumes {
					if v.Name == lockVol {
						host = v.HostPath
					}
				}
				if host == nil || host.Path != durable.HostVolumeLockDir || host.Type != "DirectoryOrCreate" {
					t.Fatalf("%s: lock volume %q is not the node's %s (hostPath, DirectoryOrCreate): %+v", m.Name, lockVol, durable.HostVolumeLockDir, host)
				}
				owned := false
				for _, c := range pod.InitContainers {
					if mountedVolume(c, durable.HostVolumeLockDir) == lockVol && c.SecurityContext != nil && c.SecurityContext.RunAsUser != nil && *c.SecurityContext.RunAsUser == 0 &&
						strings.Contains(strings.Join(c.Args, " "), "prepare-dir --base "+durable.HostVolumeLockDir+" --path "+durable.HostVolumeLockDir+" --owner 65532:65532") {
						owned = true
					}
				}
				if !owned {
					t.Fatalf("%s: no root init container hands %s to 65532 (the kubelet creates it as root):\n%s", m.Name, durable.HostVolumeLockDir, m.YAML)
				}
			}
		})
	}
}

// With state on the node (hostPath), each generated holder pod is pinned to
// the node of its replica, so a restart or reschedule finds its state.
func TestK8sRendererPinsAHostPathHolderToItsNode(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Replicas[0].KubernetesNodeName = "node-a"
	plan.Replicas[1].KubernetesNodeName = "node-b"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333", StateHostPathBase: "/var/lib/sw-block/k8s"})
	if err != nil {
		t.Fatal(err)
	}
	for i, m := range manifests {
		var d blockVolumeDeployment
		if err := yaml.Unmarshal(m.YAML, &d); err != nil {
			t.Fatal(err)
		}
		if got := d.Spec.Template.Spec.NodeSelector["kubernetes.io/hostname"]; got != plan.Replicas[i].KubernetesNodeName {
			t.Fatalf("%s pinned to %q, want its replica's node %q", m.Name, got, plan.Replicas[i].KubernetesNodeName)
		}
	}
}
