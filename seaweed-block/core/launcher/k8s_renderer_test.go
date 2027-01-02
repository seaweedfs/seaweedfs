package launcher

import (
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

func TestG15d_K8sRenderer_RendersBlockVolumeDeploymentArgs(t *testing.T) {
	plan := sampleWorkloadPlan()
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		Namespace:       "kube-system",
		Image:           "sw-block:local",
		MasterAddr:      "blockmaster.kube-system.svc.cluster.local:9333",
		DurableRootBase: "/var/lib/sw-block",
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	if len(manifests) != 2 {
		t.Fatalf("manifest count=%d want 2", len(manifests))
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"kind: Deployment",
		"name: sw-blockvolume-pvc-a-r1",
		"type: Recreate",
		"hostNetwork: true",
		"dnsPolicy: ClusterFirstWithHostNet",
		"- /usr/local/bin/blockvolume",
		"mountPath: /var/lib/sw-block",
		"name: state",
		"emptyDir: {}",
		"--master=blockmaster.kube-system.svc.cluster.local:9333",
		"--volume-id=pvc-a",
		"--replica-id=r1",
		"--durable-root=/var/lib/sw-block/pvc-a/r1",
		"--durable-impl=walstore",
		"--recovery-mode=dual-lane",
		"--replication-ack=best-effort",
		"sw-block.seaweedfs.com/volume: pvc-a",
		"--iscsi-listen=127.0.0.1:3260",
		"--iscsi-iqn=iqn.test:pvc-a",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	for _, forbidden := range []string{
		"--nvme-listen=",
		"--nvme-subsysnqn=",
		"--nvme-ns=",
		"--durable-wal-multiblock-records",
		"--durable-wal-recovery-test-disable-flusher",
	} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("iscsi manifest must not contain %q:\n%s", forbidden, raw)
		}
	}
	if strings.Contains(raw, "--status-addr=") {
		t.Fatalf("status endpoint must be opt-in for generated manifests:\n%s", raw)
	}
}

func TestPhase150_K8sRenderer_RendersWALMultiBlockOptIn(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:           "m:9333",
		WALMultiBlockRecords: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	if !strings.Contains(raw, "--durable-wal-multiblock-records") {
		t.Fatalf("manifest missing wal multiblock opt-in:\n%s", raw)
	}
}

func TestPhase152_K8sRenderer_RendersWALRecoveryTestDisableFlusherOptIn(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:                    "m:9333",
		WALRecoveryTestDisableFlusher: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	if !strings.Contains(raw, "--durable-wal-recovery-test-disable-flusher") {
		t.Fatalf("manifest missing recovery-test disable-flusher opt-in:\n%s", raw)
	}
}

// The removed experimental engines are refused with the advice an operator
// acts on; no manifest selects them.
func TestK8sRendererRefusesRemovedEngines(t *testing.T) {
	for _, impl := range []string{"smartwal", "parallel-walstore"} {
		manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
			MasterAddr:  "m:9333",
			DurableImpl: impl,
		})
		var removed *durable.RemovedEngineError
		if !errors.As(err, &removed) || string(removed.Engine) != impl || removed.Path != "" || !strings.Contains(err.Error(), durable.RemovedEngineAdvice) {
			t.Fatalf("DurableImpl %q: err=%v, want the typed removed-engine refusal", impl, err)
		}
		if manifests != nil {
			t.Fatalf("DurableImpl %q: %d manifests rendered with the refusal; want none", impl, len(manifests))
		}
	}
}

func TestPhase34_K8sRendererRejectsUnknownDurableImpl(t *testing.T) {
	_, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:  "m:9333",
		DurableImpl: "maybe",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "durable impl") {
		t.Fatalf("error=%v", err)
	}
}

func TestG15d_K8sRenderer_RF2UsesDistinctNamesAndPorts(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{MasterAddr: "m:9333"})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	if manifests[0].Name == manifests[1].Name {
		t.Fatalf("duplicate names: %q", manifests[0].Name)
	}
	if !strings.Contains(string(manifests[1].YAML), "--iscsi-listen=127.0.0.1:3261") {
		t.Fatalf("second manifest missing port 3261:\n%s", manifests[1].YAML)
	}
}

func TestMountedFailover_K8sRendererCanRenderSyncQuorumAckProfile(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:     "m:9333",
		ReplicationAck: "sync-quorum",
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	for _, manifest := range manifests {
		raw := string(manifest.YAML)
		if !strings.Contains(raw, "--replication-ack=sync-quorum") {
			t.Fatalf("manifest %s missing sync-quorum ack profile:\n%s", manifest.Name, raw)
		}
	}
}

func TestMountedFailover_K8sRendererRejectsInvalidAckProfile(t *testing.T) {
	_, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:     "m:9333",
		ReplicationAck: "maybe",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "replication ack") {
		t.Fatalf("error=%v", err)
	}
}

func TestG15d_K8sRenderer_SameNodeLoopbackPlacementContract(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:   "m:9333",
		EnableStatus: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"hostNetwork: true",
		"kubernetes.io/hostname: m02",
		"--data-addr=10.0.0.1:9201",
		"--ctrl-addr=10.0.0.1:9101",
		"--iscsi-listen=127.0.0.1:3260",
		"--status-addr=127.0.0.1:23260",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("same-node placement contract missing %q:\n%s", want, raw)
		}
	}
}

func TestMountedFailover_K8sRendererUsesKubernetesNodeNameForScheduling(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Replicas[0].ServerID = "m02-r1"
	plan.Replicas[0].KubernetesNodeName = "m02"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333"})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--server-id=m02-r1",
		"kubernetes.io/hostname: m02",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "kubernetes.io/hostname: m02-r1") {
		t.Fatalf("scheduler node selector must use Kubernetes node name, not logical server id:\n%s", raw)
	}
}

func TestG15d_K8sRenderer_ManifestsAreSafeToConcatenate(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{MasterAddr: "m:9333"})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	var combined strings.Builder
	for _, manifest := range manifests {
		raw := string(manifest.YAML)
		if !strings.HasPrefix(raw, "---\n") {
			t.Fatalf("manifest %s missing YAML document separator:\n%s", manifest.Name, raw)
		}
		combined.WriteString(raw)
	}
	if got := strings.Count(combined.String(), "\nkind: Deployment\n"); got != len(manifests) {
		t.Fatalf("deployment document count=%d want %d:\n%s", got, len(manifests), combined.String())
	}
}

func TestG15d_K8sRenderer_CanUseHostPathStateVolume(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:        "m:9333",
		DurableRootBase:   "/var/lib/sw-block/",
		StateHostPathBase: "/var/lib/sw-block/test-run/",
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"hostPath:",
		"path: /var/lib/sw-block/test-run",
		"type: DirectoryOrCreate",
		"initContainers:",
		"name: state-permissions",
		"runAsUser: 0",
		"- /var/lib/sw-block/pvc-a/r1\n",
		"mountPath: /var/lib/sw-block",
		"--durable-root=/var/lib/sw-block/pvc-a/r1",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "emptyDir:") {
		t.Fatalf("hostPath state volume must not render emptyDir:\n%s", raw)
	}
}

func TestG15d_K8sRenderer_DurableHostPathPreservesOwnerRefAndStatus(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:          "blockmaster.kube-system.svc.cluster.local:9333",
		DurableRootBase:     "/var/lib/sw-block",
		StateHostPathBase:   "/var/lib/sw-block/testops-run",
		OwnerReferenceToPVC: true,
		EnableStatus:        true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"namespace: kube-system",
		"sw-block.seaweedfs.com/pvc-name: demo-pvc",
		"sw-block.seaweedfs.com/pvc-uid: uid-123",
		"hostPath:",
		"path: /var/lib/sw-block/testops-run",
		"type: DirectoryOrCreate",
		"mountPath: /var/lib/sw-block",
		"--durable-root=/var/lib/sw-block/pvc-a/r1",
		"--status-addr=127.0.0.1:23260",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "emptyDir:") {
		t.Fatalf("durable owner-ref manifest must not render emptyDir:\n%s", raw)
	}
}

func TestG15d_K8sRenderer_RejectsHostPathWithDifferentContainerDurableRoot(t *testing.T) {
	_, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:        "m:9333",
		DurableRootBase:   "/tmp/sw-block",
		StateHostPathBase: "/var/lib/sw-block/test-run",
	})
	if err == nil {
		t.Fatal("expected error")
	}
	if !strings.Contains(err.Error(), "state hostPath requires durable root base") {
		t.Fatalf("error=%v", err)
	}
}

func TestG15d_K8sRenderer_RendersNVMeBlockVolumeArgs(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333"})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--nvme-listen=127.0.0.1:4420",
		"--nvme-subsysnqn=nqn.test:pvc-a",
		"--nvme-ns=1",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	for _, forbidden := range []string{
		"--iscsi-listen=",
		"--iscsi-iqn=",
		"--nvme-max-h2c-data-length=",
	} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("nvme manifest must not contain %q:\n%s", forbidden, raw)
		}
	}
}

func TestPhase141_K8sRenderer_RendersNVMeMaxH2CCandidate(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:           "m:9333",
		NVMeMaxH2CDataLength: 65536,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	if !strings.Contains(raw, "--nvme-max-h2c-data-length=65536") {
		t.Fatalf("manifest missing NVMe H2C candidate:\n%s", raw)
	}
}

func TestPhase106_K8sRenderer_ExternalNVMeUsesNodeAddress(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:   "m:9333",
		ExternalNVMe: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--allow-external-nvme-bind",
		"--nvme-listen=10.0.0.1:4420",
		"--nvme-subsysnqn=nqn.test:pvc-a",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	for _, forbidden := range []string{
		"--nvme-listen=127.0.0.1:4420",
		"--allow-external-iscsi-bind",
		"--iscsi-listen=",
	} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("external nvme manifest must not contain %q:\n%s", forbidden, raw)
		}
	}
}

func TestPhase165_K8sRenderer_NVMERDMAUsesExternalPrivilegedKernelTarget(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	plan.NVMeTransport = "rdma"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr: "m:9333", ExternalNVMe: true, NVMeMaxH2CDataLength: 32768,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--nvme-transport=rdma", "--nvme-listen=10.0.0.1:4420", "privileged: true", "runAsUser: 0",
		"mountPath: /dev", "mountPath: /sys/kernel/config", "mountPath: /lib/modules", "path: /sys/kernel/config",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("RDMA manifest missing %q:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "--nvme-max-h2c-data-length") {
		t.Fatalf("RDMA manifest contains TCP-only H2C tuning:\n%s", raw)
	}
}

func TestPhase165_K8sRenderer_NVMERDMARequiresExternalAddressing(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	plan.NVMeTransport = "rdma"
	_, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333"})
	if err == nil || !strings.Contains(err.Error(), "requires external NVMe") {
		t.Fatalf("error=%v want external NVMe requirement", err)
	}
}

func TestPhase165_K8sRenderer_TCPDoesNotGainRDMAPrivileges(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333", ExternalNVMe: true})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	if !strings.Contains(raw, "--nvme-transport=tcp") {
		t.Fatalf("TCP manifest missing explicit transport:\n%s", raw)
	}
	for _, forbidden := range []string{"privileged: true", "mountPath: /sys/kernel/config", "mountPath: /lib/modules"} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("TCP manifest unexpectedly contains %q:\n%s", forbidden, raw)
		}
	}
}

func TestPhase106_K8sRenderer_ExternalNVMeRejectsLoopbackNodeAddress(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	plan.Replicas[0].DataAddr = "127.0.0.1:19101"
	_, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:   "m:9333",
		ExternalNVMe: true,
	})
	if err == nil {
		t.Fatal("RenderBlockVolumeDeployments succeeded; want loopback external endpoint rejected")
	}
	if !strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("error = %q, want non-loopback requirement", err)
	}
}

func TestG15d_K8sRenderer_CanOptIntoBlockVolumeStatusEndpoint(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:   "m:9333",
		EnableStatus: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	if !strings.Contains(string(manifests[0].YAML), "--status-addr=127.0.0.1:23260") {
		t.Fatalf("first manifest missing status addr:\n%s", manifests[0].YAML)
	}
	if !strings.Contains(string(manifests[1].YAML), "--status-addr=127.0.0.1:23261") {
		t.Fatalf("second manifest missing distinct status addr:\n%s", manifests[1].YAML)
	}
}

func TestG15d_K8sRenderer_StatusEndpointRejectsPortOverflow(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Replicas[0].ISCSIListenPort = 60000
	_, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:   "m:9333",
		EnableStatus: true,
	})
	if err == nil {
		t.Fatal("expected status port overflow error")
	}
	if !strings.Contains(err.Error(), "overflows TCP port range") {
		t.Fatalf("error=%v", err)
	}
}

func TestG15d_K8sRenderer_RequiresMasterAddr(t *testing.T) {
	_, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestG15d_K8sRenderer_CanAttachPVCOwnerReference(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:          "m:9333",
		OwnerReferenceToPVC: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"namespace: kube-system",
		"sw-block.seaweedfs.com/pvc-namespace: default",
		"sw-block.seaweedfs.com/pvc-name: demo-pvc",
		"sw-block.seaweedfs.com/pvc-uid: uid-123",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
}

func TestK8sRendererPutsNoOwnerReferenceAcrossNamespaces(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{MasterAddr: "m:9333", OwnerReferenceToPVC: true})
	if err != nil {
		t.Fatal(err)
	}
	for _, m := range manifests {
		if strings.Contains(string(m.YAML), "ownerReferences:") {
			t.Fatalf("%s: an ownerReference cannot cross namespaces", m.Name)
		}
	}
}

func TestG15d_K8sRenderer_PVCOwnerReferenceRequiresKubernetesMetadata(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.PVCUID = ""
	_, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:          "m:9333",
		OwnerReferenceToPVC: true,
	})
	if err == nil {
		t.Fatal("expected error")
	}
}

func TestG15d_K8sRenderer_CanWireCHAPSecret(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr: "m:9333",
		ISCSICHAP: CHAPSecretRef{
			Name: "sw-block-iscsi-chap",
		},
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"name: SW_BLOCK_ISCSI_CHAP_USERNAME",
		"name: SW_BLOCK_ISCSI_CHAP_SECRET",
		"name: sw-block-iscsi-chap",
		"key: chapUsername",
		"key: chapSecret",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	for _, forbidden := range []string{
		"--iscsi-chap-username=$(SW_BLOCK_ISCSI_CHAP_USERNAME)",
		"--iscsi-chap-secret=$(SW_BLOCK_ISCSI_CHAP_SECRET)",
	} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("manifest must not put CHAP secret material in process args %q:\n%s", forbidden, raw)
		}
	}
}

func TestNodeLoss_K8sRenderer_ExternalISCSIRequiresCHAP(t *testing.T) {
	_, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:    "m:9333",
		ExternalISCSI: true,
	})
	if err == nil {
		t.Fatal("RenderBlockVolumeDeployments succeeded; want CHAP requirement")
	}
	if !strings.Contains(err.Error(), "external iSCSI requires CHAP") {
		t.Fatalf("error = %q, want CHAP requirement", err)
	}
}

func TestNodeLoss_K8sRenderer_ExternalISCSIUsesNodeAddress(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:    "m:9333",
		ExternalISCSI: true,
		ISCSICHAP: CHAPSecretRef{
			Name: "sw-block-iscsi-chap",
		},
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--allow-external-iscsi-bind",
		"--iscsi-listen=10.0.0.1:3260",
		"name: SW_BLOCK_ISCSI_CHAP_USERNAME",
		"name: SW_BLOCK_ISCSI_CHAP_SECRET",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
	if strings.Contains(raw, "--iscsi-listen=127.0.0.1:3260") {
		t.Fatalf("external iSCSI must not render loopback listen:\n%s", raw)
	}
}

func TestNodeLoss_K8sRenderer_ExternalISCSIRejectsLoopbackNodeAddress(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Replicas[0].DataAddr = "127.0.0.1:19101"
	_, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:    "m:9333",
		ExternalISCSI: true,
		ISCSICHAP: CHAPSecretRef{
			Name: "sw-block-iscsi-chap",
		},
	})
	if err == nil {
		t.Fatal("RenderBlockVolumeDeployments succeeded; want loopback external endpoint rejected")
	}
	if !strings.Contains(err.Error(), "non-loopback") {
		t.Fatalf("error = %q, want non-loopback requirement", err)
	}
}

func TestNodeLoss_K8sRenderer_ExternalStatusRequiresExternalFrontend(t *testing.T) {
	_, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:     "m:9333",
		EnableStatus:   true,
		ExternalStatus: true,
	})
	if err == nil {
		t.Fatal("RenderBlockVolumeDeployments succeeded; want external status guard")
	}
	if !strings.Contains(err.Error(), "external status requires an external block frontend") {
		t.Fatalf("error = %q, want external status guard", err)
	}
}

func TestPhase106_K8sRenderer_ExternalStatusCanUseExternalNVMe(t *testing.T) {
	plan := sampleWorkloadPlan()
	plan.Protocol = "nvme"
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr:     "m:9333",
		EnableStatus:   true,
		ExternalNVMe:   true,
		ExternalStatus: true,
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--status-addr=10.0.0.1:24420",
		"--allow-external-status-bind",
		"--allow-external-nvme-bind",
		"--nvme-listen=10.0.0.1:4420",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
}

func TestNodeLoss_K8sRenderer_ExternalStatusUsesNodeAddress(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{
		MasterAddr:     "m:9333",
		EnableStatus:   true,
		ExternalISCSI:  true,
		ExternalStatus: true,
		ISCSICHAP: CHAPSecretRef{
			Name: "sw-block-iscsi-chap",
		},
	})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := string(manifests[0].YAML)
	for _, want := range []string{
		"--status-addr=10.0.0.1:23260",
		"--allow-external-status-bind",
		"--allow-external-iscsi-bind",
		"--iscsi-listen=10.0.0.1:3260",
	} {
		if !strings.Contains(raw, want) {
			t.Fatalf("manifest missing %q:\n%s", want, raw)
		}
	}
}

func TestG15d_K8sRenderer_OutputIsNotAuthorityShaped(t *testing.T) {
	manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{MasterAddr: "m:9333"})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	raw := strings.ToLower(string(manifests[0].YAML))
	for _, forbidden := range []string{"epoch", "endpointversion", "assignment", "primary", "ready", "healthy"} {
		if strings.Contains(raw, forbidden) {
			t.Fatalf("manifest must not contain authority-shaped word %q:\n%s", forbidden, raw)
		}
	}
}

func sampleWorkloadPlan() lifecycle.BlockVolumeWorkloadPlan {
	return lifecycle.BlockVolumeWorkloadPlan{
		VolumeID:     "pvc-a",
		SizeBytes:    1 << 20,
		Protocol:     "iscsi",
		PVCName:      "demo-pvc",
		PVCNamespace: "default",
		PVCUID:       "uid-123",
		Replicas: []lifecycle.BlockVolumeReplicaWorkload{
			{
				ServerID:           "m02",
				PoolID:             "pool-a",
				ReplicaID:          "r1",
				Source:             lifecycle.PlacementSourceBlankPool,
				DataAddr:           "10.0.0.1:9201",
				CtrlAddr:           "10.0.0.1:9101",
				ISCSIListenPort:    3260,
				ISCSIQualifiedName: "iqn.test:pvc-a",
				NVMeListenPort:     4420,
				NVMeSubsystemNQN:   "nqn.test:pvc-a",
				NVMeNSID:           1,
			},
			{
				ServerID:           "m02",
				PoolID:             "pool-b",
				ReplicaID:          "r2",
				Source:             lifecycle.PlacementSourceBlankPool,
				DataAddr:           "10.0.0.1:9202",
				CtrlAddr:           "10.0.0.1:9102",
				ISCSIListenPort:    3261,
				ISCSIQualifiedName: "iqn.test:pvc-a",
				NVMeListenPort:     4421,
				NVMeSubsystemNQN:   "nqn.test:pvc-a",
				NVMeNSID:           1,
			},
		},
	}
}

// With a master TLS Secret prefix, each volume mounts its own server's node
// certificate and dials blockmaster with it; an id that cannot name a Secret,
// and external status, are refused.
func TestK8sRenderer_MasterTLSMountsTheServersNodeSecret(t *testing.T) {
	plan := sampleWorkloadPlan()
	manifests, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333", MasterTLSSecretPrefix: "sw-block-node-tls"})
	if err != nil {
		t.Fatalf("RenderBlockVolumeDeployments: %v", err)
	}
	for i, m := range manifests {
		raw := string(m.YAML)
		for _, want := range []string{
			"secretName: sw-block-node-tls-" + plan.Replicas[i].ServerID,
			"mountPath: /etc/sw-block/master-tls",
			"--master-tls-cert=/etc/sw-block/master-tls/tls.crt",
			"--master-tls-key=/etc/sw-block/master-tls/tls.key",
			"--master-ca=/etc/sw-block/master-tls/ca.crt",
		} {
			if !strings.Contains(raw, want) {
				t.Fatalf("manifest %s missing %q:\n%s", m.Name, want, raw)
			}
		}
	}
	plain, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{MasterAddr: "m:9333"})
	if err != nil || strings.Contains(string(plain[0].YAML), "master-tls") {
		t.Fatalf("without a prefix the manifest must carry no master TLS: %v\n%s", err, plain[0].YAML)
	}

	for _, id := range []string{"Node_A", "a..b", "a.-b", "a-.b", "a.", strings.Repeat("a", 64)} {
		bad := sampleWorkloadPlan()
		bad.Replicas[0].ServerID = id
		if _, err := RenderBlockVolumeDeployments(bad, K8sRenderConfig{MasterAddr: "m:9333", MasterTLSSecretPrefix: "sw-block-node-tls"}); err == nil || !strings.Contains(err.Error(), "not a valid Kubernetes name") {
			t.Fatalf("server id %q: %v, want refused", id, err)
		}
	}
	good := sampleWorkloadPlan()
	good.Replicas[0].ServerID = "node-a.rack1"
	if _, err := RenderBlockVolumeDeployments(good, K8sRenderConfig{MasterAddr: "m:9333", MasterTLSSecretPrefix: "sw-block-node-tls"}); err != nil {
		t.Fatalf("server id node-a.rack1: %v, want accepted", err)
	}
	if _, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{
		MasterAddr: "m:9333", MasterTLSSecretPrefix: "sw-block-node-tls",
		EnableStatus: true, ExternalISCSI: true, ExternalStatus: true, ISCSICHAP: CHAPSecretRef{Name: "chap"},
	}); err == nil || !strings.Contains(err.Error(), "external status") {
		t.Fatalf("external status with master TLS: %v, want refused", err)
	}
}

func TestReplicaToleratesAFullDiskOnlyInASystemClass(t *testing.T) {
	const (
		all    = "tolerations: - operator: Exists"
		noDisk = "tolerations: - operator: Exists effect: NoExecute - key: node.kubernetes.io/memory-pressure operator: Exists effect: NoSchedule"
	)
	for class, want := range map[string]string{
		"system-node-critical":    all + " priorityClassName: system-node-critical",
		"system-cluster-critical": all + " priorityClassName: system-cluster-critical",
		"mine":                    noDisk + " priorityClassName: mine",
		"":                        noDisk,
	} {
		manifests, err := RenderBlockVolumeDeployments(sampleWorkloadPlan(), K8sRenderConfig{MasterAddr: "blockmaster:9333", PriorityClassName: class})
		if err != nil {
			t.Fatal(err)
		}
		if got := strings.Join(strings.Fields(string(manifests[0].YAML)), " "); !strings.HasSuffix(got, want) {
			t.Errorf("class %q: manifest does not end with %q:\n%s", class, want, got)
		}
	}
}
