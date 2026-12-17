package ops

import (
	"context"
	"fmt"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/launcher"
)

// The Helm chart runs every holder Deployment in the release namespace, while
// PVCs are in the applications' namespaces.

const (
	holderNSPVCList   = "kubectl -n default get pvc -o json"
	holderNSPVList    = "kubectl get pv -o json"
	holderNSAppList   = "kubectl -n default get deploy -l app=sw-blockvolume -o json"
	holderNSChartList = "kubectl -n kube-system get deploy -l app=sw-blockvolume -o json"
	holderNSNone      = `{"items":[]}`
)

func holderNSDeployments(items ...string) string {
	return `{"items":[` + strings.Join(items, ",") + `]}`
}

func holderNSDeployment(namespace, volumeID, annotations string) string {
	return fmt.Sprintf(`{"metadata":{"name":"sw-blockvolume-%[2]s-r1","namespace":%[1]q,"annotations":{%[3]s},"labels":{"app":"sw-blockvolume","sw-block.seaweedfs.com/volume":%[2]q,"sw-block.seaweedfs.com/replica":"r1"}},"spec":{"template":{"spec":{"containers":[{"name":"blockvolume","args":["--server-id=m02","--volume-id=%[2]s","--replica-id=r1","--iscsi-listen=127.0.0.1:3260"]}]}}},"status":{"replicas":1,"readyReplicas":1}}`,
		namespace, volumeID, annotations)
}

func holderNSPV(volumeID, claimNamespace, claim string) string {
	return fmt.Sprintf(`{"metadata":{"name":%[1]q},"spec":{"claimRef":{"namespace":%[2]q,"name":%[3]q,"uid":"uid"},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":%[1]q}}}`,
		volumeID, claimNamespace, claim)
}

func collectHolderNS(t *testing.T, holderNamespace string, outputs map[string]string) (VolumeInventory, error) {
	t.Helper()
	return NewKubernetesVolumeInventoryCollector(KubernetesInventoryConfig{
		Namespace:       "default",
		HolderNamespace: holderNamespace,
		ProductRevision: "product-rev",
		RunCommand:      fixtureKubectl(outputs),
	}).Collect(context.Background())
}

func holderNSVolumeIDs(inventory VolumeInventory) []string {
	ids := make([]string, 0, len(inventory.Volumes))
	for _, volume := range inventory.Volumes {
		ids = append(ids, volume.VolumeID)
	}
	return ids
}

func TestKubernetesInventoryCollector_FindsHoldersInTheHolderNamespace(t *testing.T) {
	inventory, err := collectHolderNS(t, "kube-system", map[string]string{
		holderNSPVCList:   singlePVCListJSON,
		holderNSPVList:    holderNSDeployments(holderNSPV("pvc-a", "default", "app-a")),
		holderNSAppList:   holderNSNone,
		holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-a", "")),
	})
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if len(inventory.Volumes) != 1 || inventory.Volumes[0].ObservedReplicas != 1 || inventory.Volumes[0].Namespace != "default" {
		t.Fatalf("volumes=%+v, want pvc-a of namespace default with one observed replica", inventory.Volumes)
	}
	if containsString(inventory.Volumes[0].Issues, "generated_deployment_missing") {
		t.Fatalf("a serving volume is reported without its holder: %v", inventory.Volumes[0].Issues)
	}
}

func TestKubernetesInventoryCollector_HolderInThePVCNamespaceIsStillFound(t *testing.T) {
	inventory, err := collectHolderNS(t, "kube-system", map[string]string{
		holderNSPVCList:   singlePVCListJSON,
		holderNSPVList:    holderNSDeployments(holderNSPV("pvc-a", "default", "app-a")),
		holderNSAppList:   holderNSDeployments(holderNSDeployment("default", "pvc-a", "")),
		holderNSChartList: holderNSNone,
	})
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if len(inventory.Volumes) != 1 || inventory.Volumes[0].ObservedReplicas != 1 {
		t.Fatalf("volumes=%+v, want one observed replica", inventory.Volumes)
	}
}

// The holder namespace serves every application namespace: another one's
// volume is neither this inventory's volume nor an orphan.
func TestKubernetesInventoryCollector_OtherNamespacesHoldersAreNotOrphans(t *testing.T) {
	for _, tc := range []struct{ name, pvs, annotations string }{
		{"its PV is claimed there", holderNSPV("pvc-other", "team-b", "app-b"), ""},
		{"no PV, its annotation names the PVC there", "", `"sw-block.seaweedfs.com/pvc-namespace":"team-b"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inventory, err := collectHolderNS(t, "kube-system", map[string]string{
				holderNSPVCList:   holderNSNone,
				holderNSPVList:    holderNSDeployments(tc.pvs),
				holderNSAppList:   holderNSNone,
				holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-other", tc.annotations)),
			})
			if err != nil {
				t.Fatalf("collect: %v", err)
			}
			if len(inventory.Volumes) != 0 {
				t.Fatalf("volumes=%v, want none: the holder serves namespace team-b", holderNSVolumeIDs(inventory))
			}
		})
	}
}

func TestKubernetesInventoryCollector_OrphansInTheHolderNamespaceAreReported(t *testing.T) {
	for _, tc := range []struct{ name, pvs, annotations string }{
		{"no PV and no annotation", "", ""},
		{"no PV, its annotation names this namespace", "", `"sw-block.seaweedfs.com/pvc-namespace":"default"`},
		{"its PV's claim in this namespace is gone", holderNSPV("pvc-orphan", "default", "app-gone"), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			inventory, err := collectHolderNS(t, "kube-system", map[string]string{
				holderNSPVCList:   holderNSNone,
				holderNSPVList:    holderNSDeployments(tc.pvs),
				holderNSAppList:   holderNSNone,
				holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-orphan", tc.annotations)),
			})
			if err != nil {
				t.Fatalf("collect: %v", err)
			}
			if len(inventory.Volumes) != 1 || !containsString(inventory.Volumes[0].Issues, "orphan-blockvolume-deploy=sw-blockvolume-pvc-orphan-r1") {
				t.Fatalf("volumes=%+v, want the orphan Deployment reported", inventory.Volumes)
			}
		})
	}
}

func TestKubernetesInventoryCollector_OneNamespaceIsListedOnce(t *testing.T) {
	for _, holderNamespace := range []string{"", "default"} {
		// fixtureKubectl fails on a command it does not know, kube-system included.
		inventory, err := collectHolderNS(t, holderNamespace, map[string]string{
			holderNSPVCList: singlePVCListJSON,
			holderNSPVList:  holderNSDeployments(holderNSPV("pvc-a", "default", "app-a")),
			holderNSAppList: holderNSDeployments(holderNSDeployment("default", "pvc-a", "")),
		})
		if err != nil {
			t.Fatalf("holder namespace %q: %v", holderNamespace, err)
		}
		if len(inventory.Volumes) != 1 || inventory.Volumes[0].ObservedReplicas != 1 {
			t.Fatalf("holder namespace %q: volumes=%+v, want one replica, counted once", holderNamespace, inventory.Volumes)
		}
	}
}

// A holder namespace that cannot be listed is an error: the volumes' holders
// are unknown then, not missing.
func TestKubernetesInventoryCollector_UnlistableHolderNamespaceIsAnError(t *testing.T) {
	inventory, err := collectHolderNS(t, "kube-system", map[string]string{
		holderNSPVCList: singlePVCListJSON,
		holderNSPVList:  holderNSDeployments(holderNSPV("pvc-a", "default", "app-a")),
		holderNSAppList: holderNSNone,
	})
	if err == nil || !strings.Contains(err.Error(), "namespace=kube-system") {
		t.Fatalf("err=%v, want one that names namespace=kube-system", err)
	}
	for _, issue := range VolumeInventoryIssues(inventory) {
		if strings.Contains(issue, "generated_deployment_missing") {
			t.Fatalf("holders that could not be listed are reported missing: %v", issue)
		}
	}
}

// The launcher writes the annotation this collector reads.
func TestHolderPVCNamespaceAnnotationIsTheLaunchers(t *testing.T) {
	if holderPVCNamespaceAnnotation != launcher.AnnotationPVCNamespace {
		t.Fatalf("%q, want the launcher's %q", holderPVCNamespaceAnnotation, launcher.AnnotationPVCNamespace)
	}
}

// A holder's status is read through a port-forward to its Deployment, in the
// Deployment's own namespace: the PVC's may have none of that name, or another
// workload's.
func TestStatusPortForwardGoesToTheHoldersNamespace(t *testing.T) {
	cfg := KubernetesInventoryConfig{Namespace: "default", HolderNamespace: "kube-system"}
	for _, namespace := range []string{"default", "kube-system"} {
		deploys, err := decodeK8sList[k8sDeployment]([]byte(holderNSDeployments(holderNSDeployment(namespace, "pvc-a", ""))))
		if err != nil {
			t.Fatal(err)
		}
		got := strings.Join(statusPortForwardArgs(cfg, replicaFromDeployment(deploys[0]), 4000, "23260"), " ")
		if want := "-n " + namespace + " port-forward deploy/sw-blockvolume-pvc-a-r1 4000:23260"; got != want {
			t.Fatalf("kubectl %s\nwant    %s", got, want)
		}
	}
}
