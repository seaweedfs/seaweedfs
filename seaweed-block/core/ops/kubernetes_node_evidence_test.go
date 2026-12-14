package ops

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

func TestPhase37D2KubernetesNodeEvidenceEnrichesReadyAndBlockedNodes(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			_, _ = w.Write([]byte(`{"items":[
				{"metadata":{"name":"node-a"},"spec":{},"status":{"addresses":[{"type":"InternalIP","address":"192.168.1.181"}],"conditions":[{"type":"Ready","status":"True"}]}},
				{"metadata":{"name":"node-b"},"spec":{"unschedulable":true},"status":{"addresses":[{"type":"InternalIP","address":"192.168.1.184"}],"conditions":[{"type":"Ready","status":"False"}]}}
			]}`))
		case "/api/v1/namespaces/kube-system/pods":
			if got := r.URL.Query().Get("labelSelector"); got != "app=sw-block-csi-node" {
				t.Fatalf("labelSelector=%q", got)
			}
			_, _ = w.Write([]byte(`{"items":[
				{"metadata":{"name":"csi-node-a"},"spec":{"nodeName":"node-a"},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
				{"metadata":{"name":"csi-node-b"},"spec":{"nodeName":"node-b"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}
			]}`))
		case "/apis/storage.k8s.io/v1/csidrivers/block.csi.seaweedfs.com":
			_, _ = w.Write([]byte(`{"metadata":{"name":"block.csi.seaweedfs.com"}}`))
		case "/apis/storage.k8s.io/v1/csinodes":
			_, _ = w.Write([]byte(`{"items":[
				{"metadata":{"name":"node-a"},"spec":{"drivers":[{"name":"block.csi.seaweedfs.com"}]}},
				{"metadata":{"name":"node-b"},"spec":{"drivers":[{"name":"block.csi.seaweedfs.com"}]}}
			]}`))
		default:
			t.Fatalf("unexpected Kubernetes API path %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &KubernetesStatusClient{BaseURL: server.URL, HTTPClient: server.Client()}
	cluster := ClusterEvidence{
		CapturedAt: time.Date(2026, 6, 6, 12, 0, 0, 0, time.UTC),
		Nodes: []NodeEvidence{{
			NodeName:        "node-a",
			KubernetesNode:  "node-a",
			LastHeartbeatAt: time.Date(2026, 6, 6, 11, 59, 0, 0, time.UTC),
			ReplicaCount:    1,
		}},
	}

	enriched, err := client.EnrichNodeEvidence(context.Background(), "kube-system", cluster)
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	if len(enriched.Nodes) != 2 {
		t.Fatalf("nodes=%+v", enriched.Nodes)
	}
	nodeA := nodeByKubernetesName(t, enriched.Nodes, "node-a")
	if !nodeA.Ready || !nodeA.Schedulable || nodeA.InternalIP != "192.168.1.181" || nodeA.ReplicaCount != 1 {
		t.Fatalf("nodeA evidence=%+v", nodeA)
	}
	status, reason := classifyNodeReadiness(nodeA)
	if status != ManagedVolumeStatusReady || reason != ReasonNodeReady {
		t.Fatalf("nodeA status=%s reason=%s", status, reason)
	}
	nodeB := nodeByKubernetesName(t, enriched.Nodes, "node-b")
	if nodeB.Ready || nodeB.Schedulable {
		t.Fatalf("nodeB raw facts=%+v", nodeB)
	}
	status, reason = classifyNodeReadiness(nodeB)
	if status != ManagedVolumeStatusUnknown || reason != ReasonNodeNotReady {
		t.Fatalf("nodeB status=%s reason=%s", status, reason)
	}
	if !conditionReason(nodeB.Conditions, ReasonNodeNotReady) || !conditionReason(nodeB.Conditions, ReasonNodeSchedulingDisabled) {
		t.Fatalf("nodeB conditions=%+v", nodeB.Conditions)
	}
	assertCRDSafeNodeConditions(t, nodeB.Conditions)
}

func TestPhase37D2NodeNotReadyTakesPrecedenceOverCSIPodSymptoms(t *testing.T) {
	node := NodeEvidence{
		NodeName:       "node-c",
		KubernetesNode: "node-c",
		Ready:          false,
		Schedulable:    true,
		Conditions: []ObservationCondition{
			{Type: ConditionReady, Status: "Unknown", Reason: ReasonNodeNotReady, Severity: "warning"},
			{Type: ConditionReady, Status: "False", Reason: ReasonCSINodePodNotReady, Severity: "warning"},
		},
	}
	status, reason := classifyNodeReadiness(node)
	if status != ManagedVolumeStatusUnknown || reason != ReasonNodeNotReady {
		t.Fatalf("status=%s reason=%s want unknown/%s", status, reason, ReasonNodeNotReady)
	}
	crd := swBlockNodeStatuses([]NodeEvidence{node})[0]
	if crd.Status != ManagedVolumeStatusUnknown || crd.ReasonCode != ReasonNodeNotReady {
		t.Fatalf("CRD status=%+v", crd)
	}
}

func TestPhase37D2KubernetesNodeEvidenceProjectsCSIRegistrationBlockers(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			_, _ = w.Write([]byte(`{"items":[
				{"metadata":{"name":"node-a"},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
				{"metadata":{"name":"node-b"},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}}
			]}`))
		case "/api/v1/namespaces/kube-system/pods":
			_, _ = w.Write([]byte(`{"items":[
				{"metadata":{"name":"csi-node-a"},"spec":{"nodeName":"node-a"},"status":{"conditions":[{"type":"Ready","status":"True"}]}},
				{"metadata":{"name":"csi-node-b"},"spec":{"nodeName":"node-b"},"status":{"conditions":[{"type":"Ready","status":"False"}]}}
			]}`))
		case "/apis/storage.k8s.io/v1/csidrivers/block.csi.seaweedfs.com":
			_, _ = w.Write([]byte(`{"metadata":{"name":"block.csi.seaweedfs.com"}}`))
		case "/apis/storage.k8s.io/v1/csinodes":
			_, _ = w.Write([]byte(`{"items":[
				{"metadata":{"name":"node-a"},"spec":{"drivers":[{"name":"block.csi.seaweedfs.com"}]}},
				{"metadata":{"name":"node-b"},"spec":{"drivers":[]}}
			]}`))
		default:
			t.Fatalf("unexpected Kubernetes API path %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &KubernetesStatusClient{BaseURL: server.URL, HTTPClient: server.Client()}
	enriched, err := client.EnrichNodeEvidence(context.Background(), "kube-system", ClusterEvidence{})
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	nodeB := nodeByKubernetesName(t, enriched.Nodes, "node-b")
	if !conditionReason(nodeB.Conditions, ReasonCSIDriverNotRegistered) || !conditionReason(nodeB.Conditions, ReasonCSINodePodNotReady) {
		t.Fatalf("nodeB conditions=%+v", nodeB.Conditions)
	}
	status, reason := classifyNodeReadiness(nodeB)
	if status != ManagedVolumeStatusBlocked || reason != ReasonCSIDriverNotRegistered {
		t.Fatalf("nodeB status=%s reason=%s conditions=%+v", status, reason, nodeB.Conditions)
	}
	crd := swBlockNodeStatuses([]NodeEvidence{nodeB})[0]
	if crd.Status != ManagedVolumeStatusBlocked || crd.ReasonCode != ReasonCSIDriverNotRegistered {
		t.Fatalf("CRD node status=%+v", crd)
	}
	assertCondition(t, crd.Conditions, ConditionReady, "False", ReasonCSIDriverNotRegistered)
	assertCondition(t, crd.Conditions, ConditionBlocked, "True", ReasonCSIDriverNotRegistered)
	if len(crd.EvidenceRefs) == 0 || !strings.Contains(strings.Join(crd.EvidenceRefs, ","), "kubernetes/csinode/node-b") {
		t.Fatalf("missing CRD evidence refs: %+v", crd.EvidenceRefs)
	}
	assertCRDSafeNodeConditions(t, crd.Conditions)
}

func TestPhase37D2KubernetesNodeEvidenceProjectsMissingCSIDriver(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"node-a"},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`))
		case "/api/v1/namespaces/kube-system/pods":
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"csi-node-a"},"spec":{"nodeName":"node-a"},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`))
		case "/apis/storage.k8s.io/v1/csidrivers/block.csi.seaweedfs.com":
			http.NotFound(w, r)
		case "/apis/storage.k8s.io/v1/csinodes":
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"node-a"},"spec":{"drivers":[{"name":"block.csi.seaweedfs.com"}]}}]}`))
		default:
			t.Fatalf("unexpected Kubernetes API path %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &KubernetesStatusClient{BaseURL: server.URL, HTTPClient: server.Client()}
	enriched, err := client.EnrichNodeEvidence(context.Background(), "kube-system", ClusterEvidence{})
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	nodeA := nodeByKubernetesName(t, enriched.Nodes, "node-a")
	if status, reason := classifyNodeReadiness(nodeA); status != ManagedVolumeStatusBlocked || reason != ReasonCSIDriverNotRegistered {
		t.Fatalf("nodeA status=%s reason=%s conditions=%+v", status, reason, nodeA.Conditions)
	}
	assertCRDSafeNodeConditions(t, nodeA.Conditions)
}

func TestPhase37D3KubernetesNodeEvidenceProjectsCSIImagePullBlocker(t *testing.T) {
	const missingImage = "ghcr.io/seaweedfs/seaweed-block-csi:sha-missing"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v1/nodes":
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"node-b"},"spec":{},"status":{"conditions":[{"type":"Ready","status":"True"}]}}]}`))
		case "/api/v1/namespaces/kube-system/pods":
			_, _ = w.Write([]byte(`{"items":[{
				"metadata":{"name":"sw-block-csi-node-b"},
				"spec":{
					"nodeName":"node-b",
					"initContainers":[{"image":"ghcr.io/seaweedfs/seaweed-block-csi:registrar"}],
					"containers":[{"image":"` + missingImage + `"}]
				},
				"status":{
					"conditions":[{"type":"Ready","status":"False"}],
					"containerStatuses":[{"image":"` + missingImage + `","state":{"waiting":{"reason":"ImagePullBackOff"}}}]
				}
			}]}`))
		case "/apis/storage.k8s.io/v1/csidrivers/block.csi.seaweedfs.com":
			_, _ = w.Write([]byte(`{"metadata":{"name":"block.csi.seaweedfs.com"}}`))
		case "/apis/storage.k8s.io/v1/csinodes":
			_, _ = w.Write([]byte(`{"items":[{"metadata":{"name":"node-b"},"spec":{"drivers":[]}}]}`))
		default:
			t.Fatalf("unexpected Kubernetes API path %s", r.URL.String())
		}
	}))
	defer server.Close()

	client := &KubernetesStatusClient{BaseURL: server.URL, HTTPClient: server.Client()}
	enriched, err := client.EnrichNodeEvidence(context.Background(), "kube-system", ClusterEvidence{})
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	node := nodeByKubernetesName(t, enriched.Nodes, "node-b")
	if len(node.MissingImages) != 1 || node.MissingImages[0] != missingImage {
		t.Fatalf("missing images=%+v", node.MissingImages)
	}
	if len(node.RequiredImages) != 2 || !containsString(node.RequiredImages, missingImage) {
		t.Fatalf("required images=%+v", node.RequiredImages)
	}
	status, reason := classifyNodeReadiness(node)
	if status != ManagedVolumeStatusBlocked || reason != ReasonImageMissingOnNode {
		t.Fatalf("node status=%s reason=%s conditions=%+v", status, reason, node.Conditions)
	}
	if conditionReason(node.Conditions, ReasonCSIDriverNotRegistered) || conditionReason(node.Conditions, ReasonCSINodePodNotReady) {
		t.Fatalf("image-pull root cause should not be masked by CSI symptoms: %+v", node.Conditions)
	}
	crd := swBlockNodeStatuses([]NodeEvidence{node})[0]
	if crd.Status != ManagedVolumeStatusBlocked || crd.ReasonCode != ReasonImageMissingOnNode {
		t.Fatalf("CRD node status=%+v", crd)
	}
	assertCondition(t, crd.Conditions, ConditionReady, "False", ReasonImageMissingOnNode)
	assertCondition(t, crd.Conditions, ConditionBlocked, "True", ReasonImageMissingOnNode)
	if !strings.Contains(strings.Join(crd.EvidenceRefs, ","), "kubernetes/pod/kube-system/sw-block-csi-node-b") {
		t.Fatalf("missing pod evidence refs: %+v", crd.EvidenceRefs)
	}
	assertCRDSafeNodeConditions(t, crd.Conditions)
}

func TestPhase37D3ImagePullEvidenceIncludesNeverPull(t *testing.T) {
	pod := kubernetesPodObject{}
	pod.Status.ContainerStatuses = []kubernetesContainerStatus{{
		Image: "sw-block-csi:local",
	}}
	pod.Status.ContainerStatuses[0].State.Waiting = &struct {
		Reason string `json:"reason"`
	}{Reason: "ErrImageNeverPull"}

	got := pod.imagePullMissingImages()
	if len(got) != 1 || got[0] != "sw-block-csi:local" {
		t.Fatalf("missing images=%+v", got)
	}
}

func assertCRDSafeNodeConditions(t *testing.T, conditions []ObservationCondition) {
	t.Helper()
	allowed := map[string]bool{
		ConditionReady:           true,
		ConditionRecovered:       true,
		ConditionRecovering:      true,
		ConditionBlocked:         true,
		ConditionInvalid:         true,
		ConditionCleanupRequired: true,
		ConditionEvidenceStale:   true,
	}
	for _, condition := range conditions {
		if !allowed[condition.Type] {
			t.Fatalf("condition type %q is not CRD-safe: %+v", condition.Type, conditions)
		}
	}
}

func nodeByKubernetesName(t *testing.T, nodes []NodeEvidence, name string) NodeEvidence {
	t.Helper()
	for _, node := range nodes {
		if node.KubernetesNode == name {
			return node
		}
	}
	t.Fatalf("missing node %s in %+v", name, nodes)
	return NodeEvidence{}
}

func conditionReason(conditions []ObservationCondition, reason string) bool {
	for _, condition := range conditions {
		if condition.Reason == reason {
			return true
		}
	}
	return false
}
