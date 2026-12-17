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

// holderNSPV is a PV bound to the claim app-<x>, whose UID is uid-<x> as in
// singlePVCListJSON.
func holderNSPV(volumeID, claimNamespace, claim string) string {
	return fmt.Sprintf(`{"metadata":{"name":%[1]q},"spec":{"claimRef":{"namespace":%[2]q,"name":%[3]q,"uid":%[4]q},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":%[1]q}}}`,
		volumeID, claimNamespace, claim, strings.Replace(claim, "app-", "uid-", 1))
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

// Only the Deployment that serves another namespace is left out, never the
// whole volume: what is here under the same volume ID is still shown.
func TestKubernetesInventoryCollector_MixedHoldersKeepTheLocalOnes(t *testing.T) {
	teamB := `"sw-block.seaweedfs.com/pvc-namespace":"team-b"`
	t.Run("a local orphan beside a holder of team-b", func(t *testing.T) {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   holderNSNone,
			holderNSPVList:    holderNSNone,
			holderNSAppList:   holderNSDeployments(holderNSDeployment("default", "pvc-x", "")),
			holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-x", teamB)),
		})
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		if len(inventory.Volumes) != 1 || inventory.Volumes[0].ObservedReplicas != 1 || !containsString(inventory.Volumes[0].Issues, "orphan-blockvolume-deploy=sw-blockvolume-pvc-x-r1") {
			t.Fatalf("volumes=%+v, want the orphan of namespace default and only it", inventory.Volumes)
		}
	})
	t.Run("an unannotated orphan in the holder namespace beside one of team-b", func(t *testing.T) {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   holderNSNone,
			holderNSPVList:    holderNSNone,
			holderNSAppList:   holderNSNone,
			holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-x", teamB), holderNSDeployment("kube-system", "pvc-x", "")),
		})
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		if len(inventory.Volumes) != 1 || inventory.Volumes[0].ObservedReplicas != 1 {
			t.Fatalf("volumes=%+v, want the unannotated Deployment reported", inventory.Volumes)
		}
	})
	t.Run("a Deployment beside the PVCs is shown also when its PV is claimed elsewhere", func(t *testing.T) {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   holderNSNone,
			holderNSPVList:    holderNSDeployments(holderNSPV("pvc-x", "team-b", "app-b")),
			holderNSAppList:   holderNSDeployments(holderNSDeployment("default", "pvc-x", "")),
			holderNSChartList: holderNSNone,
		})
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		if len(inventory.Volumes) != 1 {
			t.Fatalf("volumes=%+v, want the Deployment in namespace default reported, as before", inventory.Volumes)
		}
	})
}

// Two PVs can carry one volume handle (a Released one and its successor). The
// order of the PV list must not decide.
func TestKubernetesInventoryCollector_AnyClaimHereKeepsTheHolder(t *testing.T) {
	here := `{"metadata":{"name":"pv-here"},"spec":{"claimRef":{"namespace":"default","name":"app-gone","uid":"u1"},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":"pvc-x"}}}`
	there := `{"metadata":{"name":"pv-there"},"spec":{"claimRef":{"namespace":"team-b","name":"app-b","uid":"u2"},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":"pvc-x"}}}`
	for _, pvs := range [][]string{{here, there}, {there, here}} {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   holderNSNone,
			holderNSPVList:    holderNSDeployments(pvs...),
			holderNSAppList:   holderNSNone,
			holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-x", "")),
		})
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		if len(inventory.Volumes) != 1 {
			t.Fatalf("PV order %v: volumes=%+v, want the holder reported", pvs, inventory.Volumes)
		}
	}
}

// A PVC deleted and created again under its old name: the Released PV still
// names it, with the old UID. The new PVC has the new PV and no holder yet;
// the old volume's holder is an orphan.
func TestKubernetesInventoryCollector_RecreatedPVCDoesNotTakeTheOldVolume(t *testing.T) {
	pv := func(name, uid string) string {
		return fmt.Sprintf(`{"metadata":{"name":%[1]q},"spec":{"claimRef":{"namespace":"default","name":"app","uid":%[2]q},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":%[1]q}}}`, name, uid)
	}
	pvc := func(volumeName string) string {
		return fmt.Sprintf(`{"items":[{"metadata":{"name":"app","namespace":"default","uid":"new"},"spec":{"volumeName":%q,"storageClassName":"sw-block-dynamic"},"status":{"phase":"Bound"}}]}`, volumeName)
	}
	byID := func(inventory VolumeInventory) map[string]VolumeInventoryVolume {
		out := map[string]VolumeInventoryVolume{}
		for _, volume := range inventory.Volumes {
			out[volume.VolumeID] = volume
		}
		return out
	}
	for _, order := range [][]string{{pv("pv-new", "new"), pv("pv-old", "old")}, {pv("pv-old", "old"), pv("pv-new", "new")}} {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   pvc("pv-new"),
			holderNSPVList:    holderNSDeployments(order...),
			holderNSAppList:   holderNSNone,
			holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pv-old", "")),
		})
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		volumes := byID(inventory)
		if len(volumes) != 2 || volumes["pv-new"].PVCName != "app" || !containsString(volumes["pv-new"].Issues, "generated_deployment_missing") ||
			!containsString(volumes["pv-old"].Issues, "orphan-blockvolume-deploy=sw-blockvolume-pv-old-r1") {
			t.Fatalf("PV order %v:\nvolumes=%+v\nwant pv-new bound to app without a holder, and pv-old an orphan", order, inventory.Volumes)
		}
	}
	t.Run("not bound yet", func(t *testing.T) {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   pvc(""),
			holderNSPVList:    holderNSDeployments(pv("pv-old", "old")),
			holderNSAppList:   holderNSNone,
			holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pv-old", "")),
		})
		if err != nil {
			t.Fatalf("collect: %v", err)
		}
		if old := byID(inventory)["pv-old"]; old.PVCName != Unavailable || !containsString(old.Issues, "orphan-blockvolume-deploy=sw-blockvolume-pv-old-r1") {
			t.Fatalf("volumes=%+v, want pv-old an orphan and not the unbound PVC's volume", inventory.Volumes)
		}
	})
}

// spec.volumeName alone is not a binding: a PV that names another claim, or
// this claim's predecessor by UID, is said to be so.
func TestKubernetesInventoryCollector_PVOfAnotherClaimIsNotTakenSilently(t *testing.T) {
	// The class name says nothing for a class of the operator's own: the PV's
	// driver does.
	for _, class := range []string{"sw-block-dynamic", "fast-block"} {
		inventory, err := collectHolderNS(t, "kube-system", map[string]string{
			holderNSPVCList:   strings.ReplaceAll(singlePVCListJSON, "sw-block-dynamic", class), // app-a, uid-a, volumeName pvc-a
			holderNSPVList:    `{"items":[{"metadata":{"name":"pvc-a"},"spec":{"claimRef":{"namespace":"default","name":"app-a","uid":"uid-before"},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":"pvc-a"}}}]}`,
			holderNSAppList:   holderNSNone,
			holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-a", "")),
		})
		if err != nil {
			t.Fatalf("%s: collect: %v", class, err)
		}
		// The PVC is credited with no holder, and the holder is not lost. It is
		// not called an orphan either: whose it is, is open.
		var claim, holder *VolumeInventoryVolume
		for i := range inventory.Volumes {
			if volume := &inventory.Volumes[i]; volume.PVCName == "app-a" {
				claim = volume
			} else {
				holder = volume
			}
		}
		if len(inventory.Volumes) != 2 || claim == nil || holder == nil {
			t.Fatalf("%s: volumes=%+v, want the PVC and the holder apart", class, inventory.Volumes)
		}
		if claim.ObservedReplicas != 0 || claim.VolumeID != Unavailable || claim.PVName != "pvc-a" ||
			!containsString(claim.Issues, "pv_claim_mismatch=pvc-a") || containsString(claim.Issues, "generated_deployment_missing") {
			t.Fatalf("%s: PVC row %+v, want the mismatch named, no holder credited and none called missing", class, *claim)
		}
		if holder.VolumeID != "pvc-a" || holder.ObservedReplicas != 1 || !containsString(holder.Issues, "holder-claim-unresolved=sw-blockvolume-pvc-a-r1") ||
			strings.Contains(strings.Join(holder.Issues, " "), "orphan-blockvolume-deploy") {
			t.Fatalf("%s: holder row %+v, want it shown as unresolved, not as an orphan", class, *holder)
		}
	}
}

// An inventory of the holder namespace itself (--namespace kube-system) sees
// the holders of every application. Calling them orphans would tell an
// operator to remove the holders of serving volumes.
func TestKubernetesInventoryCollector_InventoryOfTheHolderNamespaceDoesNotCallOthersHoldersOrphans(t *testing.T) {
	inventory, err := collectHolderNS(t, "default", map[string]string{ // --namespace is default here
		holderNSPVCList: holderNSNone,
		holderNSPVList:  holderNSDeployments(holderNSPV("pvc-b", "team-b", "app-b")),
		holderNSAppList: holderNSDeployments(holderNSDeployment("default", "pvc-b", `"sw-block.seaweedfs.com/pvc-namespace":"team-b"`), holderNSDeployment("default", "pvc-orphan", "")),
	})
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if ids := holderNSVolumeIDs(inventory); len(ids) != 1 || ids[0] != "pvc-orphan" {
		t.Fatalf("volumes=%v, want only pvc-orphan", ids)
	}
}

// A holder process of another namespace's volume on this host has a placement.
func TestKubernetesInventoryCollector_ProcessOfAnotherNamespacesHolderIsPlaced(t *testing.T) {
	inventory, err := collectHolderNS(t, "kube-system", map[string]string{
		holderNSPVCList:   holderNSNone,
		holderNSPVList:    holderNSDeployments(holderNSPV("pvc-other", "team-b", "app-b")),
		holderNSAppList:   holderNSNone,
		holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-other", "")),
		"ps -eo args":     "blockvolume --server-id=m02 --volume-id=pvc-other --replica-id=r1 --status-addr=127.0.0.1:23260\n",
	})
	if err != nil {
		t.Fatalf("collect: %v", err)
	}
	if len(inventory.Volumes) != 0 {
		t.Fatalf("volumes=%+v, want none", inventory.Volumes)
	}
}

// A PVC can name the PV of another namespace's claim. Its line says so. The
// holder is not of unknown ownership: everything names that other namespace,
// whose inventory lists it.
func TestKubernetesInventoryCollector_PVCNamingAnotherNamespacesPVDoesNotListItsHolder(t *testing.T) {
	inventory, err := collectHolderNS(t, "kube-system", map[string]string{
		holderNSPVCList:   singlePVCListJSON, // default/app-a, volumeName pvc-a
		holderNSPVList:    `{"items":[{"metadata":{"name":"pvc-a"},"spec":{"claimRef":{"namespace":"team-b","name":"app-b","uid":"uid-b"},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":"pvc-a"}}}]}`,
		holderNSAppList:   holderNSNone,
		holderNSChartList: holderNSDeployments(holderNSDeployment("kube-system", "pvc-a", `"sw-block.seaweedfs.com/pvc-namespace":"team-b"`)),
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(inventory.Volumes) != 1 || inventory.Volumes[0].PVCName != "app-a" || !containsString(inventory.Volumes[0].Issues, "pv_claim_mismatch=pvc-a") {
		t.Fatalf("volumes=%+v, want the PVC with its mismatch and no holder of team-b", inventory.Volumes)
	}
}
