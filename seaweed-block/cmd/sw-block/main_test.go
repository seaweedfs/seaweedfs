package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/durable"
	hostvolume "github.com/seaweedfs/seaweed-block/core/host/volume"
	"github.com/seaweedfs/seaweed-block/core/ops"
	"github.com/seaweedfs/seaweed-block/core/replication"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestOpsStatusWritesArtifactsAndReturnsClean(t *testing.T) {
	oldRunCommand := opsStatusRunCommand
	opsStatusRunCommand = cleanCmdResidueCommand
	defer func() { opsStatusRunCommand = oldRunCommand }()

	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	statusServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/status":
			writeCmdJSON(t, w, hostvolume.StatusProjection{
				Projection: frontend.Projection{
					VolumeID:        "v1",
					ReplicaID:       "r1",
					Epoch:           7,
					EndpointVersion: 2,
					Healthy:         true,
				},
				FrontendPrimaryReady: true,
				AuthorityRole:        hostvolume.AuthorityRolePrimary,
				ReplicationRole:      hostvolume.ReplicationRoleNone,
			})
		case "/status/peers":
			writeCmdJSON(t, w, struct {
				Peers []replication.ReplicaPeerStatus
			}{Peers: []replication.ReplicaPeerStatus{{ReplicaID: "r2", State: "healthy", Epoch: 7, EndpointVersion: 2}}})
		case "/status/durable":
			writeCmdJSON(t, w, struct {
				Volumes []durable.VolumeStatus
			}{Volumes: []durable.VolumeStatus{{VolumeID: "v1", ReplicaID: "r1", Latched: true, Operational: true}}})
		default:
			http.NotFound(w, r)
		}
	}))
	defer statusServer.Close()

	outDir := os.Getenv("SW_BLOCK_OPS_STATUS_CLI_ARTIFACT_DIR")
	if outDir == "" {
		outDir = t.TempDir()
	} else if err := os.MkdirAll(outDir, 0o755); err != nil {
		t.Fatalf("create artifact dir: %v", err)
	}
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "status",
		"--volume", "v1",
		"--master", masterAddr,
		"--status-addr", statusServer.URL,
		"--out", outDir,
		"--product-revision", "product-rev",
		"--runner-revision", "runner-rev",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, name := range []string{ops.VolumeStatusReportArtifact, ops.VolumeStatusSummaryArtifact} {
		if _, err := os.Stat(filepath.Join(outDir, name)); err != nil {
			t.Fatalf("missing artifact %s: %v", name, err)
		}
	}
	if !strings.Contains(stdout.String(), "status: ok") {
		t.Fatalf("stdout missing summary:\n%s", stdout.String())
	}
	if !strings.Contains(stdout.String(), ops.OpsStatusBundleArtifact) {
		t.Fatalf("stdout missing bundle artifact:\n%s", stdout.String())
	}
	raw, err := os.ReadFile(filepath.Join(outDir, ops.VolumeStatusReportArtifact))
	if err != nil {
		t.Fatal(err)
	}
	var report ops.VolumeStatusReport
	if err := json.Unmarshal(raw, &report); err != nil {
		t.Fatal(err)
	}
	if report.Volume.VolumeID != "v1" || len(report.Volume.Frontends) != 1 {
		t.Fatalf("report mismatch: %+v", report)
	}
	if len(report.CollectionErrors) != 0 {
		t.Fatalf("unexpected collection errors: %+v", report.CollectionErrors)
	}
	rawBundle, err := os.ReadFile(filepath.Join(outDir, ops.OpsStatusBundleArtifact))
	if err != nil {
		t.Fatal(err)
	}
	var bundle ops.OpsStatusBundle
	if err := json.Unmarshal(rawBundle, &bundle); err != nil {
		t.Fatal(err)
	}
	if bundle.Command != "sw-block ops status" || bundle.VolumeID != "v1" || bundle.ProductRevision != "product-rev" || bundle.RunnerRevision != "runner-rev" {
		t.Fatalf("bundle mismatch: %+v", bundle)
	}
	if bundle.ExitCode != ops.VolumeStatusExitOK || bundle.Status != "ok" {
		t.Fatalf("bundle classification mismatch: %+v", bundle)
	}
	if bundle.CollectionErrors == nil || bundle.Unchecked == nil || len(bundle.NonClaims) == 0 {
		t.Fatalf("bundle should include stable arrays and non-claims: %+v", bundle)
	}
}

func TestOpsInventoryWritesEmptyClusterArtifacts(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              `{"items":[]}`,
		"kubectl get pv -o json":                                          `{"items":[]}`,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     `{"items":[]}`,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	defer func() { opsInventoryRunCommand = oldRunCommand }()

	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "inventory",
		"--namespace", "default",
		"--out", outDir,
		"--product-revision", "product-rev",
		"--runner-revision", "runner-rev",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, name := range []string{ops.VolumeInventoryArtifact, ops.VolumeInventorySummaryArtifact, ops.OpsInventoryBundleArtifact} {
		if _, err := os.Stat(filepath.Join(outDir, name)); err != nil {
			t.Fatalf("missing artifact %s: %v", name, err)
		}
	}
	if !strings.Contains(stdout.String(), "inventory_status: ok") ||
		!strings.Contains(stdout.String(), "volumes: total=0") ||
		!strings.Contains(stdout.String(), ops.OpsInventoryBundleArtifact) {
		t.Fatalf("stdout missing inventory evidence:\n%s", stdout.String())
	}

	raw, err := os.ReadFile(filepath.Join(outDir, ops.VolumeInventoryArtifact))
	if err != nil {
		t.Fatal(err)
	}
	var inventory ops.VolumeInventory
	if err := json.Unmarshal(raw, &inventory); err != nil {
		t.Fatal(err)
	}
	if inventory.ProductRevision != "product-rev" || inventory.RunnerRevision != "runner-rev" || len(inventory.Volumes) != 0 {
		t.Fatalf("inventory mismatch: %+v", inventory)
	}
	rawBundle, err := os.ReadFile(filepath.Join(outDir, ops.OpsInventoryBundleArtifact))
	if err != nil {
		t.Fatal(err)
	}
	var bundle ops.OpsInventoryBundle
	if err := json.Unmarshal(rawBundle, &bundle); err != nil {
		t.Fatal(err)
	}
	if bundle.Command != "sw-block ops inventory" || bundle.Status != "ok" || bundle.VolumeCount != 0 {
		t.Fatalf("bundle mismatch: %+v", bundle)
	}
}

func TestOpsListAliasesInventory(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              `{"items":[]}`,
		"kubectl get pv -o json":                                          `{"items":[]}`,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     `{"items":[]}`,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	defer func() { opsInventoryRunCommand = oldRunCommand }()

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "list", "--out", t.TempDir(), "--product-revision", "product-rev"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stdout.String(), "inventory_status: ok") {
		t.Fatalf("stdout=%s", stdout.String())
	}
}

func TestOpsInventoryClusterUnreachableReturnsInvalidWithBundle(t *testing.T) {
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = func(context.Context, string, ...string) ([]byte, error) {
		return []byte("The connection to the server 127.0.0.1:6443 was refused\n"), errors.New("exit status 1")
	}
	defer func() { opsInventoryRunCommand = oldRunCommand }()

	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "inventory", "--out", outDir, "--product-revision", "product-rev"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "kubernetes_unreachable") ||
		!strings.Contains(stdout.String(), "inventory_status: invalid") {
		t.Fatalf("stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	raw, err := os.ReadFile(filepath.Join(outDir, ops.OpsInventoryBundleArtifact))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(raw), "kubernetes_unreachable") {
		t.Fatalf("bundle missing unreachable evidence:\n%s", raw)
	}
}

func TestOpsInventoryMissingOutReturnsInvalid(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "inventory"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want %d", code, ops.VolumeStatusExitInvalid)
	}
	if !strings.Contains(stderr.String(), "--out is required") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsOperatorStatusDryRunFromBundle(t *testing.T) {
	dir := t.TempDir()
	cluster := ops.NewClusterEvidence(time.Date(2026, 6, 2, 23, 30, 0, 0, time.UTC))
	cluster.ManagedVolumes = []ops.ManagedVolumeProjection{ops.ProjectManagedVolume(ops.ManagedVolumeFacts{
		VolumeID: "pvc-operator",
		PVCName:  "demo-pvc",
		PVC:      &ops.PVCFact{Phase: "Bound"},
		Authority: &ops.AuthorityFact{
			PrimaryReplica: "r1",
			PublishTarget:  "192.168.1.184:3260",
		},
		Replicas: []ops.ReplicaFact{{
			ReplicaID:      "r1",
			KubernetesNode: "node-b",
			Role:           "primary",
			Observed:       true,
		}},
		CSIStages: []ops.CSIStageFact{{NodeName: "node-b", Target: "192.168.1.184:3260"}},
		Workload:  &ops.WorkloadCheckFact{WriterVerified: true, ReaderVerified: true},
	})}
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ops.ClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "operator-status", "--dry-run", "--from-bundle", dir, "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"operator_status=dry_run cluster=kube-system/sw-block volumes=1",
		"mutation_allowed=false",
		"cluster_status volumes=1 ready=1 blocked=0 stale=0",
		"volume_status name=demo-pvc volume_id=pvc-operator pvc=demo-pvc status=ready reason=first_volume_verified",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsOperatorStatusWritesCRDStatusWhenDryRunDisabled(t *testing.T) {
	dir := t.TempDir()
	cluster := ops.NewClusterEvidence(time.Date(2026, 6, 3, 10, 30, 0, 0, time.UTC))
	cluster.ManagedVolumes = []ops.ManagedVolumeProjection{ops.ProjectManagedVolume(ops.ManagedVolumeFacts{
		VolumeID: "pvc-write",
		PVCName:  "write-pvc",
		PVC:      &ops.PVCFact{Phase: "Bound"},
		Authority: &ops.AuthorityFact{
			PrimaryReplica: "r1",
			PublishTarget:  "192.168.1.184:3260",
		},
		Replicas: []ops.ReplicaFact{{
			ReplicaID:      "r1",
			KubernetesNode: "node-b",
			Role:           "primary",
			Observed:       true,
		}},
		CSIStages: []ops.CSIStageFact{{NodeName: "node-b", Target: "192.168.1.184:3260"}},
		Workload:  &ops.WorkloadCheckFact{WriterVerified: true, ReaderVerified: true},
	})}
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ops.ClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}

	writer := &operatorStatusTestWriter{}
	oldFactory := opsOperatorStatusWriterFactory
	opsOperatorStatusWriterFactory = func() (ops.OperatorStatusWriter, error) {
		return writer, nil
	}
	t.Cleanup(func() { opsOperatorStatusWriterFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "operator-status", "--from-bundle", t.TempDir()}, &stdout, &stderr)
	if code == ops.VolumeStatusExitOK {
		t.Fatalf("empty bundle unexpectedly succeeded stdout=%s stderr=%s", stdout.String(), stderr.String())
	}

	stdout.Reset()
	stderr.Reset()
	code = run([]string{"ops", "operator-status", "--from-bundle", dir, "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if writer.cluster.VolumeCount != 1 || len(writer.volumes) != 1 {
		t.Fatalf("writer cluster=%+v volumes=%+v", writer.cluster, writer.volumes)
	}
	if writer.volumes[0].ref.Name != "write-pvc" || writer.volumes[0].status.Status != ops.ManagedVolumeStatusReady {
		t.Fatalf("volume write=%+v", writer.volumes[0])
	}
	out := stdout.String()
	for _, want := range []string{
		"operator_status=write_status cluster=kube-system/sw-block volumes=1",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsLifecycleOwnerDryRunDoesNotPatch(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "demo-volume",
			},
		}},
	}
	oldFactory := opsLifecycleOwnerClientFactory
	opsLifecycleOwnerClientFactory = func() (ops.LifecycleOwnerClient, ops.OperatorEventSink, error) {
		return client, client, nil
	}
	t.Cleanup(func() { opsLifecycleOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "lifecycle-owner", "--dry-run", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.patches) != 0 || len(client.events) != 0 {
		t.Fatalf("dry-run patched/events: patches=%+v events=%+v", client.patches, client.events)
	}
	out := stdout.String()
	for _, want := range []string{
		"lifecycle_owner=dry_run namespace=kube-system volumes=1",
		"finalizer_patches=0",
		"finalizer_added=1",
		"events=0",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsLifecycleOwnerWritesProtectionFinalizer(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "demo-volume",
			},
			Finalizers: []string{"example.com/foreign"},
		}},
	}
	oldFactory := opsLifecycleOwnerClientFactory
	opsLifecycleOwnerClientFactory = func() (ops.LifecycleOwnerClient, ops.OperatorEventSink, error) {
		return client, client, nil
	}
	t.Cleanup(func() { opsLifecycleOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "lifecycle-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.patches) != 1 {
		t.Fatalf("patches=%+v", client.patches)
	}
	wantFinalizers := []string{"example.com/foreign", ops.SwBlockVolumeFinalizerName}
	if fmt.Sprint(client.patches[0].finalizers) != fmt.Sprint(wantFinalizers) {
		t.Fatalf("finalizers=%+v want %+v", client.patches[0].finalizers, wantFinalizers)
	}
	if len(client.events) != 1 || client.events[0].Reason != ops.ReasonDeleteFinalizerAdded {
		t.Fatalf("events=%+v", client.events)
	}
	out := stdout.String()
	for _, want := range []string{
		"lifecycle_owner=finalizer_mutation namespace=kube-system volumes=1",
		"finalizer_patches=1",
		"finalizer_added=1",
		"events=1",
		"mutation_allowed=true",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsLifecycleOwnerReleasesProtectionFinalizerWhenDeleteSafetyAllows(t *testing.T) {
	deletingAt := time.Date(2026, 6, 15, 2, 0, 0, 0, time.UTC)
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "demo-volume",
			},
			Finalizers:        []string{"example.com/foreign", ops.SwBlockVolumeFinalizerName},
			DeletionTimestamp: &deletingAt,
			Status: ops.SwBlockVolumeCRDStatus{DeleteSafety: &ops.SwBlockVolumeCRDDeleteSafety{
				Decision:                ops.ManagedVolumeActionDecisionAllowed,
				State:                   ops.DeleteSafetyStateReleasable,
				Reason:                  ops.ReasonDeleteFinalizerReleasable,
				FinalizerReleaseAllowed: true,
			}},
		}},
	}
	oldFactory := opsLifecycleOwnerClientFactory
	opsLifecycleOwnerClientFactory = func() (ops.LifecycleOwnerClient, ops.OperatorEventSink, error) {
		return client, client, nil
	}
	t.Cleanup(func() { opsLifecycleOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "lifecycle-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.patches) != 1 {
		t.Fatalf("patches=%+v", client.patches)
	}
	if got, want := fmt.Sprint(client.patches[0].finalizers), fmt.Sprint([]string{"example.com/foreign"}); got != want {
		t.Fatalf("finalizers=%s want %s", got, want)
	}
	out := stdout.String()
	for _, want := range []string{
		"finalizer_patches=1",
		"finalizer_released=1",
		"events=1",
		"mutation_allowed=true",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsAuthorityExecutorObservesDisabledContractsWithoutMutation(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "returned",
			},
			Status: ops.SwBlockVolumeCRDStatus{ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
				ActionType:               ops.ManagedVolumeActionReintegrateReturned,
				ReplicaID:                "r1",
				Decision:                 ops.ReturnedReplicaExecutorContractDisabled,
				Reason:                   ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
				OwnerExecutor:            "authority_recovery_executor",
				ExecutionEnabled:         false,
				MutationAllowed:          false,
				AllowedMutationClass:     []string{"ack_eligibility"},
				ForbiddenMutationClass:   []string{"frontend_publication", "rebuild_traffic", "failback"},
				TerminalEvidenceRequired: []string{"ack_eligibility_known", "frontend_fenced_after_execution"},
			}}},
		}},
	}
	oldFactory := opsAuthorityExecutorClientFactory
	opsAuthorityExecutorClientFactory = func() (ops.AuthorityExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsAuthorityExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "authority-executor", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.patches) != 0 || len(client.events) != 0 {
		t.Fatalf("authority executor must not patch or emit events: patches=%+v events=%+v", client.patches, client.events)
	}
	out := stdout.String()
	for _, want := range []string{
		"authority_executor=disabled namespace=kube-system volumes=1 contracts=1",
		"disabled_contracts=1",
		"terminal_evidence_required=1",
		"allowed_mutation_class=ack_eligibility",
		"execution_requested=false",
		"execution_policy_enabled=false",
		"mutation_attempts=0",
		"ack_eligibility_mutation_attempts=0",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsAuthorityExecutorRejectsExecutionFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "authority-executor", "--enable-execution"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "reason=executor_policy_disabled") ||
		!strings.Contains(stderr.String(), "mutation_attempts=0") ||
		!strings.Contains(stderr.String(), "ack_eligibility_mutation_attempts=0") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsAuthorityExecutorRejectsUnsupportedMutationClass(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "authority-executor", "--allowed-mutation-class", "frontend_publication"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "unsupported mutation class") ||
		!strings.Contains(stderr.String(), "reason=unsupported_mutation_class") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsAuthorityExecutorWritesRebuildPlannedStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "rebuild",
			},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-rebuild",
				PVCName:  "rebuild-pvc",
				ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
					ReplicaID:             "r1",
					State:                 ops.ReturnedReplicaStateRecovering,
					ReasonCode:            ops.ReasonCandidateFrontierBehind,
					FrontendFenced:        true,
					FrontendPrimaryReady:  false,
					AckEligibilityKnown:   true,
					AckEligible:           false,
					DurableFrontierKnown:  true,
					DurableFrontierLSN:    51,
					RequiredFrontierKnown: true,
					RequiredFrontierLSN:   52,
					EvidenceRefs:          []string{"rebuild.txt"},
				}},
				ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
					ActionType:               ops.ManagedVolumeActionRebuildReturned,
					ReplicaID:                "r1",
					Decision:                 ops.ReturnedReplicaExecutorContractDisabled,
					Reason:                   ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
					OwnerExecutor:            "authority_recovery_executor",
					ExecutionEnabled:         false,
					MutationAllowed:          false,
					PreflightDecision:        ops.ReturnedReplicaExecutorPreflightReady,
					PreflightReason:          ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
					AllowedMutationClass:     []string{ops.AuthorityExecutorAllowedMutationRebuildTraffic},
					ForbiddenMutationClass:   []string{"ack_eligibility", "frontend_publication", "failback"},
					TerminalEvidenceRequired: []string{"frontend_fenced_before_rebuild", "primary_unchanged", "durable_frontier_caught_up", "no_frontend_publication", "no_cross_volume_identity_change"},
					EvidenceRefs:             []string{"rebuild-contract.txt"},
				}},
			},
		}},
		rebuilds: []ops.SwBlockReplicaRebuildObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockReplicaRebuildKind,
				Namespace:  "kube-system",
				Name:       "rebuild-r1",
			},
			Spec: ops.SwBlockReplicaRebuildSpec{
				VolumeName: "rebuild",
				VolumeID:   "pvc-rebuild",
				PVCName:    "rebuild-pvc",
				ReplicaID:  "r1",
			},
		}},
	}
	oldFactory := opsAuthorityExecutorClientFactory
	opsAuthorityExecutorClientFactory = func() (ops.AuthorityExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsAuthorityExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "authority-executor", "--namespace", "kube-system", "--allowed-mutation-class", "rebuild_traffic", "--enable-execution", "--execution-policy"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.eligibilityWrites) != 0 || len(client.rebuildWrites) != 1 {
		t.Fatalf("eligibility_writes=%+v rebuild_writes=%+v", client.eligibilityWrites, client.rebuildWrites)
	}
	write := client.rebuildWrites[0]
	if write.ref.Name != "rebuild-r1" {
		t.Fatalf("write ref=%+v", write.ref)
	}
	if write.status.State != "planned" ||
		write.status.ReasonCode != ops.AuthorityExecutorReasonRebuildPlanned ||
		write.status.RebuildTrafficStarted ||
		!write.status.NoFrontendPublication ||
		!write.status.NoCrossVolumeIdentityChange {
		t.Fatalf("rebuild status=%+v", write.status)
	}
	out := stdout.String()
	for _, want := range []string{
		"authority_executor=executed",
		"allowed_mutation_class=rebuild_traffic",
		"mutation_attempts=1",
		"ack_eligibility_mutation_attempts=0",
		"rebuild_progress_mutation_attempts=1",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsAuthorityExecutorRebuildRuntimeURLWritesCaughtUpStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "rebuild",
			},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-rebuild",
				PVCName:  "rebuild-pvc",
				ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
					ReplicaID:             "r1",
					State:                 ops.ReturnedReplicaStateRecovering,
					ReasonCode:            ops.ReasonCandidateFrontierBehind,
					FrontendFenced:        true,
					FrontendPrimaryReady:  false,
					AckEligibilityKnown:   true,
					AckEligible:           false,
					DurableFrontierKnown:  true,
					DurableFrontierLSN:    51,
					RequiredFrontierKnown: true,
					RequiredFrontierLSN:   52,
					EvidenceRefs:          []string{"rebuild.txt"},
				}},
				ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
					ActionType:               ops.ManagedVolumeActionRebuildReturned,
					ReplicaID:                "r1",
					Decision:                 ops.ReturnedReplicaExecutorContractDisabled,
					Reason:                   ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
					OwnerExecutor:            "authority_recovery_executor",
					ExecutionEnabled:         false,
					MutationAllowed:          false,
					PreflightDecision:        ops.ReturnedReplicaExecutorPreflightReady,
					PreflightReason:          ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
					AllowedMutationClass:     []string{ops.AuthorityExecutorAllowedMutationRebuildTraffic},
					ForbiddenMutationClass:   []string{"ack_eligibility", "frontend_publication", "failback"},
					TerminalEvidenceRequired: []string{"frontend_fenced_before_rebuild", "primary_unchanged", "durable_frontier_caught_up", "no_frontend_publication", "no_cross_volume_identity_change"},
					EvidenceRefs:             []string{"rebuild-contract.txt"},
				}},
			},
		}},
		rebuilds: []ops.SwBlockReplicaRebuildObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockReplicaRebuildKind,
				Namespace:  "kube-system",
				Name:       "rebuild-r1",
			},
			Spec: ops.SwBlockReplicaRebuildSpec{
				VolumeName:      "rebuild",
				VolumeID:        "pvc-rebuild",
				PVCName:         "rebuild-pvc",
				ReplicaID:       "r1",
				RuntimeEndpoint: "http://127.0.0.1:23260/rebuild/runtime",
				TargetDataAddr:  "127.0.0.1:19103",
				SessionID:       1001,
				Epoch:           7,
				EndpointVersion: 3,
				FromLSN:         52,
				FrontierHintLSN: 52,
				BasePinLSN:      60,
			},
		}},
	}
	oldFactory := opsAuthorityExecutorClientFactory
	opsAuthorityExecutorClientFactory = func() (ops.AuthorityExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsAuthorityExecutorClientFactory = oldFactory })

	var got ops.AuthorityRebuildRuntimeRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Fatalf("method=%s", r.Method)
		}
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		_ = json.NewEncoder(w).Encode(ops.AuthorityRebuildRuntimeResult{
			DurableFrontierKnown: true,
			DurableFrontierLSN:   52,
			EvidenceRefs:         []string{"http-runtime.txt"},
		})
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "authority-executor",
		"--namespace", "kube-system",
		"--allowed-mutation-class", "rebuild_traffic",
		"--enable-execution",
		"--execution-policy",
		"--rebuild-runtime-url", server.URL,
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if got.VolumeName != "rebuild" ||
		got.VolumeID != "pvc-rebuild" ||
		got.PVCName != "rebuild-pvc" ||
		got.ReplicaID != "r1" ||
		got.RuntimeEndpoint != "http://127.0.0.1:23260/rebuild/runtime" ||
		got.TargetDataAddr != "127.0.0.1:19103" ||
		got.SessionID != 1001 ||
		got.Epoch != 7 ||
		got.EndpointVersion != 3 ||
		got.FromLSN != 52 ||
		got.FrontierHintLSN != 52 ||
		got.BasePinLSN != 60 ||
		got.DurableFrontierLSN != 51 ||
		got.RequiredFrontierLSN != 52 ||
		!got.NoFrontendPublication ||
		!got.NoCrossVolumeMutation {
		t.Fatalf("runtime request=%+v", got)
	}
	if len(client.eligibilityWrites) != 0 || len(client.rebuildWrites) != 2 {
		t.Fatalf("eligibility_writes=%+v rebuild_writes=%+v", client.eligibilityWrites, client.rebuildWrites)
	}
	running := client.rebuildWrites[0].status
	if running.State != "running" ||
		running.ReasonCode != ops.AuthorityExecutorReasonRebuildRunning ||
		!running.RebuildTrafficStarted ||
		!running.NoFrontendPublication {
		t.Fatalf("running status=%+v", running)
	}
	caughtUp := client.rebuildWrites[1].status
	if caughtUp.State != "caught_up" ||
		caughtUp.ReasonCode != ops.AuthorityExecutorReasonRebuildCaughtUp ||
		!caughtUp.DurableFrontierCaughtUp ||
		caughtUp.DurableFrontierLSN != 52 ||
		!cmdStringSliceContains(caughtUp.EvidenceRefs, "http-runtime.txt") ||
		!caughtUp.NoFrontendPublication ||
		!caughtUp.NoCrossVolumeIdentityChange {
		t.Fatalf("caught_up status=%+v", caughtUp)
	}
	out := stdout.String()
	for _, want := range []string{
		"authority_executor=executed",
		"allowed_mutation_class=rebuild_traffic",
		"mutation_attempts=1",
		"rebuild_progress_mutation_attempts=1",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsAuthorityExecutorRejectsRebuildRuntimeURLForAckEligibility(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "authority-executor", "--rebuild-runtime-url", "http://127.0.0.1:1/runtime"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "--rebuild-runtime-url requires --allowed-mutation-class rebuild_traffic") ||
		!strings.Contains(stderr.String(), "reason=unsupported_runtime_mutation_class") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsRebuildTargetOwnerCreatesTarget(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "demo-pvc",
			},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-demo",
				PVCName:  "demo-pvc",
				ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
					ReplicaID:             "r2",
					State:                 ops.ReturnedReplicaStateRecovering,
					ReasonCode:            ops.ReasonCandidateFrontierBehind,
					FrontendFenced:        true,
					FrontendPrimaryReady:  false,
					DurableFrontierKnown:  true,
					DurableFrontierLSN:    51,
					RequiredFrontierKnown: true,
					RequiredFrontierLSN:   53,
					RuntimeEndpoint:       "http://127.0.0.1:23260/rebuild/runtime",
					TargetDataAddr:        "127.0.0.1:19103",
					SessionID:             1001,
					Epoch:                 7,
					EndpointVersion:       3,
					FromLSN:               52,
					FrontierHintLSN:       53,
					BasePinLSN:            60,
				}},
				ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
					ActionType:           ops.ManagedVolumeActionRebuildReturned,
					ReplicaID:            "r2",
					Decision:             ops.ReturnedReplicaExecutorContractDisabled,
					Reason:               ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
					PreflightDecision:    ops.ReturnedReplicaExecutorPreflightReady,
					PreflightReason:      ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
					AllowedMutationClass: []string{ops.AuthorityExecutorAllowedMutationRebuildTraffic},
				}},
			},
		}},
	}
	oldFactory := opsRebuildTargetOwnerClientFactory
	opsRebuildTargetOwnerClientFactory = func() (ops.RebuildTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsRebuildTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "rebuild-target-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.rebuildCreates) != 1 {
		t.Fatalf("rebuildCreates=%+v", client.rebuildCreates)
	}
	created := client.rebuildCreates[0]
	if created.Ref.Name != "demo-pvc-r2-rebuild" ||
		created.Spec.VolumeName != "demo-pvc" ||
		created.Spec.ReplicaID != "r2" ||
		created.Spec.RuntimeEndpoint != "http://127.0.0.1:23260/rebuild/runtime" ||
		created.Spec.TargetDataAddr != "127.0.0.1:19103" ||
		created.Spec.SessionID != 1001 ||
		created.Spec.Epoch != 7 ||
		created.Spec.EndpointVersion != 3 ||
		created.Spec.FromLSN != 52 ||
		created.Spec.FrontierHintLSN != 53 ||
		created.Spec.BasePinLSN != 60 {
		t.Fatalf("created=%+v", created)
	}
	out := stdout.String()
	for _, want := range []string{
		"rebuild_target_owner=target_mutation",
		"namespace=kube-system",
		"volumes=1",
		"contracts=1",
		"targets_planned=1",
		"targets_existing=0",
		"targets_created=1",
		"runtime_target_ready=1",
		"runtime_target_missing=0",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
		"frontend_publication_allowed=false",
		"failback_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsRebuildTargetOwnerDryRunDoesNotCreateTarget(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				Name: "demo-pvc",
			},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-demo",
				PVCName:  "demo-pvc",
				ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
					ReplicaID:             "r2",
					State:                 ops.ReturnedReplicaStateRecovering,
					ReasonCode:            ops.ReasonCandidateFrontierBehind,
					FrontendFenced:        true,
					FrontendPrimaryReady:  false,
					DurableFrontierKnown:  true,
					DurableFrontierLSN:    51,
					RequiredFrontierKnown: true,
					RequiredFrontierLSN:   53,
					RuntimeEndpoint:       "http://127.0.0.1:23260/rebuild/runtime",
					TargetDataAddr:        "127.0.0.1:19103",
					SessionID:             1001,
					Epoch:                 7,
					EndpointVersion:       3,
					FromLSN:               52,
					FrontierHintLSN:       53,
					BasePinLSN:            60,
				}},
				ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
					ActionType:           ops.ManagedVolumeActionRebuildReturned,
					ReplicaID:            "r2",
					Decision:             ops.ReturnedReplicaExecutorContractDisabled,
					Reason:               ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
					PreflightDecision:    ops.ReturnedReplicaExecutorPreflightReady,
					PreflightReason:      ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
					AllowedMutationClass: []string{ops.AuthorityExecutorAllowedMutationRebuildTraffic},
				}},
			},
		}},
	}
	oldFactory := opsRebuildTargetOwnerClientFactory
	opsRebuildTargetOwnerClientFactory = func() (ops.RebuildTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsRebuildTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "rebuild-target-owner", "--dry-run", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.rebuildCreates) != 0 {
		t.Fatalf("dry-run creates=%+v", client.rebuildCreates)
	}
	out := stdout.String()
	for _, want := range []string{
		"rebuild_target_owner=dry_run",
		"targets_planned=1",
		"targets_created=0",
		"runtime_target_ready=1",
		"runtime_target_missing=0",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsRebuildTargetOwnerDoesNotCreateTargetWhenRuntimeFactsMissing(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				Name: "demo-pvc",
			},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-demo",
				PVCName:  "demo-pvc",
				ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
					ReplicaID:             "r2",
					State:                 ops.ReturnedReplicaStateRecovering,
					ReasonCode:            ops.ReasonCandidateFrontierBehind,
					FrontendFenced:        true,
					FrontendPrimaryReady:  false,
					DurableFrontierKnown:  true,
					DurableFrontierLSN:    51,
					RequiredFrontierKnown: true,
					RequiredFrontierLSN:   53,
				}},
				ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
					ActionType:           ops.ManagedVolumeActionRebuildReturned,
					ReplicaID:            "r2",
					Decision:             ops.ReturnedReplicaExecutorContractDisabled,
					Reason:               ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
					PreflightDecision:    ops.ReturnedReplicaExecutorPreflightReady,
					PreflightReason:      ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
					AllowedMutationClass: []string{ops.AuthorityExecutorAllowedMutationRebuildTraffic},
				}},
			},
		}},
	}
	oldFactory := opsRebuildTargetOwnerClientFactory
	opsRebuildTargetOwnerClientFactory = func() (ops.RebuildTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsRebuildTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "rebuild-target-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.rebuildCreates) != 0 {
		t.Fatalf("unexpected creates=%+v", client.rebuildCreates)
	}
	out := stdout.String()
	for _, want := range []string{
		"rebuild_target_owner=target_mutation",
		"targets_planned=0",
		"targets_created=0",
		"runtime_target_ready=0",
		"runtime_target_missing=1",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackTargetOwnerCreatesTarget(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{cmdFailbackTargetVolume()},
	}
	oldFactory := opsFailbackTargetOwnerClientFactory
	opsFailbackTargetOwnerClientFactory = func() (ops.FailbackTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-target-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.failbackCreates) != 1 {
		t.Fatalf("failbackCreates=%+v", client.failbackCreates)
	}
	created := client.failbackCreates[0]
	if created.Ref.Name != "demo-pvc-r1-failback" ||
		created.Spec.VolumeName != "demo-pvc" ||
		created.Spec.VolumeID != "pvc-demo" ||
		created.Spec.PVCName != "demo-pvc" ||
		created.Spec.ReplicaID != "r1" ||
		created.Spec.TargetDataAddr != "data-r1" ||
		created.Spec.TargetCtrlAddr != "ctrl-r1" ||
		created.Spec.ExpectedCurrentReplicaID != "r2" ||
		created.Spec.ExpectedCurrentEpoch != 7 ||
		!created.Spec.AckEligible ||
		!created.Spec.FrontendFencedBeforeFailback ||
		!created.Spec.DurableFrontierCovered ||
		!created.Spec.NoCrossVolumeIdentityChange ||
		created.Spec.FailbackDecision != ops.AuthorityExecutorFailbackDecisionDisabled ||
		created.Spec.FailbackReason != ops.AuthorityExecutorFailbackReasonDisabled ||
		created.Spec.FailbackMutationAllowed {
		t.Fatalf("created=%+v", created)
	}
	out := stdout.String()
	for _, want := range []string{
		"failback_target_owner=target_mutation",
		"namespace=kube-system",
		"volumes=1",
		"contracts=1",
		"targets_planned=1",
		"targets_existing=0",
		"targets_created=1",
		"terminal_evidence_ready=1",
		"terminal_evidence_missing=0",
		"failback_attempts=0",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
		"frontend_publication_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackTargetOwnerDryRunDoesNotCreateTarget(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{cmdFailbackTargetVolume()},
	}
	oldFactory := opsFailbackTargetOwnerClientFactory
	opsFailbackTargetOwnerClientFactory = func() (ops.FailbackTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-target-owner", "--dry-run", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.failbackCreates) != 0 {
		t.Fatalf("dry-run creates=%+v", client.failbackCreates)
	}
	out := stdout.String()
	for _, want := range []string{
		"failback_target_owner=dry_run",
		"targets_planned=1",
		"targets_created=0",
		"terminal_evidence_ready=1",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackTargetOwnerCreatesActivatedTargetWithExplicitPolicy(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{cmdFailbackTargetVolume()},
	}
	oldFactory := opsFailbackTargetOwnerClientFactory
	opsFailbackTargetOwnerClientFactory = func() (ops.FailbackTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-target-owner", "--namespace", "kube-system", "--activate-targets", "--activation-policy", "--runtime-endpoint", "blockmaster.kube-system.svc:9333"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.failbackCreates) != 1 {
		t.Fatalf("failbackCreates=%+v", client.failbackCreates)
	}
	created := client.failbackCreates[0]
	if created.Spec.FailbackDecision != ops.AuthorityExecutorFailbackDecisionEnabled ||
		created.Spec.FailbackReason != ops.AuthorityExecutorFailbackReasonRequested ||
		!created.Spec.FailbackMutationAllowed ||
		created.Spec.RuntimeEndpoint != "blockmaster.kube-system.svc:9333" ||
		created.Spec.ExpectedCurrentReplicaID != "r2" ||
		created.Spec.ExpectedCurrentEpoch != 7 {
		t.Fatalf("created=%+v", created)
	}
	out := stdout.String()
	for _, want := range []string{
		"activate_targets=true",
		"activation_policy=true",
		"failback_attempts=0",
		"storage_mutation_allowed=false",
		"frontend_publication_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackExecutorWritesDisabledStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		failbacks: []ops.SwBlockReplicaFailbackObject{cmdFailbackTarget()},
	}
	oldFactory := opsFailbackExecutorClientFactory
	opsFailbackExecutorClientFactory = func() (ops.FailbackExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-executor", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.failbackStatusWrites) != 1 {
		t.Fatalf("failbackStatusWrites=%+v", client.failbackStatusWrites)
	}
	status := client.failbackStatusWrites[0].status
	if status.State != ops.FailbackStateBlocked ||
		status.ReasonCode != ops.AuthorityExecutorFailbackReasonDisabled ||
		status.FailbackMutationAllowed ||
		status.FailbackStarted ||
		status.AuthorityEpochAdvanced ||
		status.SinglePrimaryAfterFailback ||
		status.PublishTargetSwappedAfterFailback {
		t.Fatalf("status=%+v", status)
	}
	out := stdout.String()
	for _, want := range []string{
		"failback_executor=write_status",
		"namespace=kube-system",
		"targets=1",
		"status_writes=1",
		"invalid_targets=0",
		"failback_attempts=0",
		"status_mutation_allowed=true",
		"authority_mutation_allowed=false",
		"frontend_publication_allowed=false",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackExecutorDryRunDoesNotWriteStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		failbacks: []ops.SwBlockReplicaFailbackObject{cmdFailbackTarget()},
	}
	oldFactory := opsFailbackExecutorClientFactory
	opsFailbackExecutorClientFactory = func() (ops.FailbackExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-executor", "--dry-run", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.failbackStatusWrites) != 0 {
		t.Fatalf("dry-run writes=%+v", client.failbackStatusWrites)
	}
	out := stdout.String()
	for _, want := range []string{
		"failback_executor=dry_run",
		"targets=1",
		"status_writes=0",
		"failback_attempts=0",
		"status_mutation_allowed=false",
		"authority_mutation_allowed=false",
		"frontend_publication_allowed=false",
		"mutation_allowed=false",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFrontendPublicationTargetOwnerCreatesTarget(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		eligibilities: []ops.SwBlockReplicaEligibilityObject{cmdFrontendPublicationEligibility()},
	}
	oldFactory := opsFrontendPublicationTargetOwnerClientFactory
	opsFrontendPublicationTargetOwnerClientFactory = func() (ops.FrontendPublicationTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-target-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.frontendPublicationCreates) != 1 {
		t.Fatalf("frontendPublicationCreates=%+v", client.frontendPublicationCreates)
	}
	created := client.frontendPublicationCreates[0]
	if created.Ref.Name != "demo-pvc-r2-frontend-publication" ||
		created.Spec.VolumeName != "demo-pvc" ||
		created.Spec.ReplicaID != "r2" ||
		created.Spec.SourceEligibilityName != "demo-pvc-r2-ack" ||
		!created.Spec.AckEligibilityKnown ||
		!created.Spec.AckEligible ||
		!created.Spec.FrontendFencedAfterExecution ||
		!created.Spec.PrimaryUnchanged ||
		!created.Spec.DurableFrontierCovered ||
		!created.Spec.NoCrossVolumeIdentityChange ||
		created.Spec.FrontendPublicationDecision != ops.AuthorityExecutorPublicationDecisionDisabled ||
		created.Spec.FrontendPublicationReason != ops.AuthorityExecutorFrontendPublicationReasonDisabled ||
		created.Spec.FrontendPublicationMutationAllowed {
		t.Fatalf("created=%+v", created)
	}
	out := stdout.String()
	for _, want := range []string{
		"frontend_publication_target_owner=target_mutation",
		"namespace=kube-system",
		"eligibilities=1",
		"ready_eligibilities=1",
		"targets_planned=1",
		"targets_existing=0",
		"targets_created=1",
		"invalid_eligibilities=0",
		"frontend_publication_attempts=0",
		"failback_attempts=0",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFrontendPublicationTargetOwnerCreatesTargetFromFailback(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		failbacks: []ops.SwBlockReplicaFailbackObject{cmdTerminalFailbackTarget()},
	}
	oldFactory := opsFrontendPublicationTargetOwnerClientFactory
	opsFrontendPublicationTargetOwnerClientFactory = func() (ops.FrontendPublicationTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-target-owner", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.frontendPublicationCreates) != 1 {
		t.Fatalf("frontendPublicationCreates=%+v", client.frontendPublicationCreates)
	}
	created := client.frontendPublicationCreates[0]
	if created.Ref.Name != "demo-pvc-r1-frontend-publication" ||
		created.Spec.VolumeName != "demo-pvc" ||
		created.Spec.ReplicaID != "r1" ||
		created.Spec.TargetDataAddr != "data-r1" ||
		created.Spec.TargetCtrlAddr != "ctrl-r1" ||
		created.Spec.SourceFailbackName != "demo-pvc-r1-failback" ||
		created.Spec.SourceEligibilityName != "" ||
		!created.Spec.FailbackCompleted ||
		!created.Spec.AuthorityEpochAdvanced ||
		!created.Spec.SinglePrimaryAfterFailback ||
		!created.Spec.PublishTargetSwappedAfterFailback ||
		!created.Spec.NoCrossVolumeIdentityChange ||
		created.Spec.FrontendPublicationDecision != ops.AuthorityExecutorPublicationDecisionDisabled ||
		created.Spec.FrontendPublicationReason != ops.AuthorityExecutorFrontendPublicationReasonDisabled ||
		created.Spec.FrontendPublicationMutationAllowed {
		t.Fatalf("created=%+v", created)
	}
	out := stdout.String()
	for _, want := range []string{
		"failbacks=1",
		"terminal_failbacks=1",
		"targets_planned=1",
		"targets_created=1",
		"invalid_failbacks=0",
		"frontend_publication_attempts=0",
		"failback_attempts=0",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFrontendPublicationTargetOwnerDryRunDoesNotCreateTarget(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		eligibilities: []ops.SwBlockReplicaEligibilityObject{cmdFrontendPublicationEligibility()},
	}
	oldFactory := opsFrontendPublicationTargetOwnerClientFactory
	opsFrontendPublicationTargetOwnerClientFactory = func() (ops.FrontendPublicationTargetOwnerClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationTargetOwnerClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-target-owner", "--dry-run", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.frontendPublicationCreates) != 0 {
		t.Fatalf("dry-run creates=%+v", client.frontendPublicationCreates)
	}
	out := stdout.String()
	for _, want := range []string{
		"frontend_publication_target_owner=dry_run",
		"targets_planned=1",
		"targets_created=0",
		"frontend_publication_attempts=0",
		"failback_attempts=0",
		"mutation_allowed=false",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackExecutorExecutionPolicyBlocks(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		failbacks: []ops.SwBlockReplicaFailbackObject{cmdFailbackExecutableTarget()},
	}
	oldFactory := opsFailbackExecutorClientFactory
	opsFailbackExecutorClientFactory = func() (ops.FailbackExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-executor", "--enable-execution", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "failback execution is disabled by product policy") ||
		!strings.Contains(stderr.String(), "failback_attempts=0") {
		t.Fatalf("stderr=%s", stderr.String())
	}
	if len(client.failbackStatusWrites) != 0 {
		t.Fatalf("policy-disabled execution wrote status: %+v", client.failbackStatusWrites)
	}
}

func TestOpsFailbackExecutorRuntimeURLWritesFailedBackStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		failbacks: []ops.SwBlockReplicaFailbackObject{cmdFailbackExecutableTarget()},
	}
	var got ops.FailbackRuntimeRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode request: %v", err)
		}
		_ = json.NewEncoder(w).Encode(ops.FailbackRuntimeResult{
			FailbackStarted:                   true,
			AuthorityEpochAdvanced:            true,
			SinglePrimaryAfterFailback:        true,
			PublishTargetSwappedAfterFailback: true,
			NoStorageMutation:                 true,
			NoCrossVolumeIdentityChange:       true,
			EvidenceRefs:                      []string{"runtime.txt"},
		})
	}))
	defer server.Close()
	oldFactory := opsFailbackExecutorClientFactory
	opsFailbackExecutorClientFactory = func() (ops.FailbackExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "failback-executor",
		"--enable-execution",
		"--execution-policy",
		"--failback-runtime-url", server.URL,
		"--namespace", "kube-system",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if got.VolumeName != "demo-pvc" ||
		got.ReplicaID != "r1" ||
		got.RuntimeEndpoint != "http://127.0.0.1:23260/runtime/failback" ||
		got.TargetDataAddr != "data-r1" ||
		got.TargetCtrlAddr != "ctrl-r1" ||
		got.ExpectedCurrentReplicaID != "r2" ||
		got.ExpectedCurrentEpoch != 7 ||
		!got.AckEligible ||
		!got.FrontendFencedBeforeFailback {
		t.Fatalf("runtime request=%+v", got)
	}
	if len(client.failbackStatusWrites) != 1 {
		t.Fatalf("failbackStatusWrites=%+v", client.failbackStatusWrites)
	}
	status := client.failbackStatusWrites[0].status
	if status.State != ops.FailbackStateFailedBack ||
		status.ReasonCode != ops.AuthorityExecutorFailbackReasonCompleted ||
		!status.FailbackStarted ||
		!status.AuthorityEpochAdvanced ||
		!status.SinglePrimaryAfterFailback ||
		!status.PublishTargetSwappedAfterFailback {
		t.Fatalf("status=%+v", status)
	}
	out := stdout.String()
	for _, want := range []string{
		"failback_executor=write_status",
		"failback_attempts=1",
		"execution_requested=true",
		"execution_policy_enabled=true",
		"authority_mutation_allowed=true",
		"frontend_publication_allowed=false",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackExecutorGRPCRuntimeWritesFailedBackStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		failbacks: []ops.SwBlockReplicaFailbackObject{cmdFailbackExecutableTarget()},
	}
	oldFactory := opsFailbackExecutorClientFactory
	opsFailbackExecutorClientFactory = func() (ops.FailbackExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFailbackExecutorClientFactory = oldFactory })

	server := grpc.NewServer()
	fake := &cmdFailbackService{}
	control.RegisterFailbackServiceServer(server, fake)
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("listen: %v", err)
	}
	done := make(chan error, 1)
	go func() {
		done <- server.Serve(ln)
	}()
	t.Cleanup(func() {
		server.Stop()
		_ = ln.Close()
		<-done
	})

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "failback-executor",
		"--namespace", "kube-system",
		"--enable-execution",
		"--execution-policy",
		"--failback-runtime-grpc-addr", ln.Addr().String(),
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	got := fake.request
	if got == nil ||
		got.GetVolumeId() != "pvc-demo" ||
		got.GetReplicaId() != "r1" ||
		got.GetTargetDataAddr() != "data-r1" ||
		got.GetTargetCtrlAddr() != "ctrl-r1" ||
		got.GetExpectedCurrentReplicaId() != "r2" ||
		got.GetExpectedCurrentEpoch() != 7 ||
		!got.GetAckEligible() ||
		!got.GetFrontendFencedBeforeFailback() ||
		!got.GetDurableFrontierCovered() ||
		!got.GetNoCrossVolumeIdentityChange() {
		t.Fatalf("grpc request=%+v", got)
	}
	if len(client.failbackStatusWrites) != 1 {
		t.Fatalf("failbackStatusWrites=%+v", client.failbackStatusWrites)
	}
	status := client.failbackStatusWrites[0].status
	if status.State != ops.FailbackStateFailedBack ||
		status.ReasonCode != ops.AuthorityExecutorFailbackReasonCompleted ||
		!status.FailbackStarted ||
		!status.AuthorityEpochAdvanced ||
		!status.SinglePrimaryAfterFailback ||
		!status.PublishTargetSwappedAfterFailback {
		t.Fatalf("status=%+v", status)
	}
	out := stdout.String()
	for _, want := range []string{
		"failback_executor=write_status",
		"failback_attempts=1",
		"execution_requested=true",
		"execution_policy_enabled=true",
		"authority_mutation_allowed=true",
		"frontend_publication_allowed=false",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFailbackExecutorRejectsGRPCRuntimeWithoutEnable(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "failback-executor", "--failback-runtime-grpc-addr", "127.0.0.1:9333"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "--failback-runtime-grpc-addr requires --enable-execution") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsFailbackExecutorRejectsAmbiguousRuntimeTransports(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "failback-executor",
		"--enable-execution",
		"--execution-policy",
		"--failback-runtime-url", "http://127.0.0.1:23260/runtime",
		"--failback-runtime-grpc-addr", "127.0.0.1:9333",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "mutually exclusive") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsFrontendPublicationExecutorWritesDisabledStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		frontendTargets: []ops.SwBlockFrontendPublicationObject{cmdFrontendPublicationTarget()},
	}
	oldFactory := opsFrontendPublicationExecutorClientFactory
	opsFrontendPublicationExecutorClientFactory = func() (ops.FrontendPublicationExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-executor", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.frontendPublicationStatusWrites) != 1 {
		t.Fatalf("frontendPublicationStatusWrites=%+v", client.frontendPublicationStatusWrites)
	}
	status := client.frontendPublicationStatusWrites[0].status
	if status.State != ops.FrontendPublicationStateBlocked ||
		status.ReasonCode != ops.AuthorityExecutorFrontendPublicationReasonDisabled ||
		status.PublicationMutationAllowed ||
		status.FrontendPublished ||
		status.FailbackStarted ||
		!status.NoStorageMutation {
		t.Fatalf("status=%+v", status)
	}
	out := stdout.String()
	for _, want := range []string{
		"frontend_publication_executor=write_status",
		"namespace=kube-system",
		"targets=1",
		"status_writes=1",
		"invalid_targets=0",
		"frontend_publication_attempts=0",
		"failback_attempts=0",
		"status_mutation_allowed=true",
		"frontend_publication_mutation_allowed=false",
		"mutation_allowed=true",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFrontendPublicationExecutorDryRunDoesNotWriteStatus(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		frontendTargets: []ops.SwBlockFrontendPublicationObject{cmdFrontendPublicationTarget()},
	}
	oldFactory := opsFrontendPublicationExecutorClientFactory
	opsFrontendPublicationExecutorClientFactory = func() (ops.FrontendPublicationExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-executor", "--dry-run", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(client.frontendPublicationStatusWrites) != 0 {
		t.Fatalf("dry-run writes=%+v", client.frontendPublicationStatusWrites)
	}
	out := stdout.String()
	for _, want := range []string{
		"frontend_publication_executor=dry_run",
		"targets=1",
		"status_writes=0",
		"frontend_publication_attempts=0",
		"failback_attempts=0",
		"status_mutation_allowed=false",
		"frontend_publication_mutation_allowed=false",
		"mutation_allowed=false",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsFrontendPublicationExecutorRejectsRuntimeWithoutEnable(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-executor", "--frontend-publication-runtime-url", "http://127.0.0.1:23260/runtime"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "--frontend-publication-runtime-url requires --enable-execution") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsFrontendPublicationExecutorPolicyBlocksExecution(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		frontendTargets: []ops.SwBlockFrontendPublicationObject{cmdFrontendPublicationFailbackExecutableTarget()},
	}
	oldFactory := opsFrontendPublicationExecutorClientFactory
	opsFrontendPublicationExecutorClientFactory = func() (ops.FrontendPublicationExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "frontend-publication-executor", "--enable-execution", "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), "execution is disabled by product policy") {
		t.Fatalf("stderr=%s", stderr.String())
	}
	if len(client.frontendPublicationStatusWrites) != 0 {
		t.Fatalf("policy blocked execution wrote status: %+v", client.frontendPublicationStatusWrites)
	}
}

func TestOpsFrontendPublicationExecutorExecutesFailbackTargetWithExplicitPolicy(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		frontendTargets: []ops.SwBlockFrontendPublicationObject{cmdFrontendPublicationFailbackExecutableTarget()},
	}
	oldFactory := opsFrontendPublicationExecutorClientFactory
	opsFrontendPublicationExecutorClientFactory = func() (ops.FrontendPublicationExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsFrontendPublicationExecutorClientFactory = oldFactory })

	var got ops.FrontendPublicationRuntimeRequest
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if err := json.NewDecoder(r.Body).Decode(&got); err != nil {
			t.Fatalf("decode runtime request: %v", err)
		}
		_ = json.NewEncoder(w).Encode(ops.FrontendPublicationRuntimeResult{
			FrontendPublished:           true,
			FailbackStarted:             false,
			NoStorageMutation:           true,
			NoCrossVolumeIdentityChange: true,
			EvidenceRefs:                []string{"frontend-after-failback.txt"},
		})
	}))
	defer server.Close()

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "frontend-publication-executor",
		"--enable-execution",
		"--execution-policy",
		"--frontend-publication-runtime-url", server.URL,
		"--namespace", "kube-system",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if got.SourceFailbackName != "demo-pvc-r1-failback" ||
		got.TargetDataAddr != "data-r1" ||
		got.TargetCtrlAddr != "ctrl-r1" ||
		!got.FailbackCompleted ||
		!got.AuthorityEpochAdvanced ||
		!got.SinglePrimaryAfterFailback ||
		!got.PublishTargetSwappedAfterFailback ||
		got.AckEligible ||
		got.PrimaryUnchanged {
		t.Fatalf("runtime request=%+v", got)
	}
	if len(client.frontendPublicationStatusWrites) != 1 {
		t.Fatalf("frontendPublicationStatusWrites=%+v", client.frontendPublicationStatusWrites)
	}
	status := client.frontendPublicationStatusWrites[0].status
	if status.State != ops.FrontendPublicationStatePublished ||
		status.ReasonCode != ops.AuthorityExecutorFrontendPublicationReasonPublished ||
		status.PublicationMutationAllowed ||
		!status.FrontendPublished ||
		status.FailbackStarted ||
		!status.NoStorageMutation ||
		!status.NoCrossVolumeIdentityChange {
		t.Fatalf("status=%+v", status)
	}
	out := stdout.String()
	for _, want := range []string{
		"frontend_publication_executor=write_status",
		"targets=1",
		"status_writes=1",
		"invalid_targets=0",
		"frontend_publication_attempts=1",
		"failback_attempts=0",
		"storage_mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsAuthorityExecutorExecutionPolicyBlocksWhenAckTargetMissing(t *testing.T) {
	client := &lifecycleOwnerTestClient{
		volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				APIVersion: ops.SwBlockVolumeAPIVersion,
				Kind:       ops.SwBlockVolumeKind,
				Namespace:  "kube-system",
				Name:       "returned",
			},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-1",
				PVCName:  "demo",
				ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
					ReplicaID:             "r1",
					State:                 ops.ReturnedReplicaStateFenced,
					ReasonCode:            ops.ReasonReturnedReplicaFrontendFenced,
					FrontendFenced:        true,
					FrontendPrimaryReady:  false,
					AckEligibilityKnown:   true,
					AckEligible:           false,
					DurableFrontierKnown:  true,
					DurableFrontierLSN:    52,
					RequiredFrontierKnown: true,
					RequiredFrontierLSN:   52,
				}},
				ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
					ActionType:             ops.ManagedVolumeActionReintegrateReturned,
					ReplicaID:              "r1",
					Decision:               ops.ReturnedReplicaExecutorContractDisabled,
					Reason:                 ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
					OwnerExecutor:          "authority_recovery_executor",
					ExecutionEnabled:       false,
					MutationAllowed:        false,
					PreflightDecision:      ops.ReturnedReplicaExecutorPreflightReady,
					PreflightReason:        ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
					AllowedMutationClass:   []string{ops.AuthorityExecutorAllowedMutationAckEligibility},
					ForbiddenMutationClass: []string{"frontend_publication", "rebuild_traffic", "failback"},
				}},
			},
		}},
	}
	oldFactory := opsAuthorityExecutorClientFactory
	opsAuthorityExecutorClientFactory = func() (ops.AuthorityExecutorClient, error) {
		return client, nil
	}
	t.Cleanup(func() { opsAuthorityExecutorClientFactory = oldFactory })

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "authority-executor", "--enable-execution", "--execution-policy"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"authority_executor=blocked",
		"execution_requested=true",
		"execution_policy_enabled=true",
		"ack_eligibility_target_missing=1",
		"mutation_attempts=0",
		"ack_eligibility_mutation_attempts=0",
		"mutation_allowed=false",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsClusterMasterAPIUsesSharedInClusterNodeEvidenceEnrichment(t *testing.T) {
	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return fakeNodeEvidenceEnricher{}, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "cluster", "--master-api", masterAddr, "-o", "json"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{
		`"kubernetes_node": "node-b"`,
		`"ready": false`,
		`"reason": "node_not_ready"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("stdout missing %q:\n%s", want, out)
		}
	}
}

func TestOpsReportMasterAPIUsesSharedInClusterNodeEvidenceEnrichment(t *testing.T) {
	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return fakeNodeEvidenceEnricher{}, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")

	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "report", "--master-api", masterAddr, "--out", outDir}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	raw, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportJSONArtifact))
	if err != nil {
		t.Fatal(err)
	}
	out := string(raw)
	for _, want := range []string{
		`"kubernetes_node": "node-b"`,
		`"ready": false`,
		`"reason": "node_not_ready"`,
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("report missing %q:\n%s", want, out)
		}
	}
}

func TestLoadObservationVolumeUsesSharedInClusterNodeEvidenceEnrichment(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return fakeNodeEvidenceEnricher{}, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              cmdSinglePVCListJSON,
		"kubectl get pv -o json":                                          cmdSinglePVListJSON,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     cmdSingleDeploymentListJSON,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	t.Cleanup(func() { opsInventoryRunCommand = oldRunCommand })

	var stderr bytes.Buffer
	cluster, _, code := loadObservationVolume("sw-block ops explain", []string{"volume", "--namespace", "default", "--product-revision", "product-rev", "pvc-live"}, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s cluster=%+v", code, stderr.String(), cluster)
	}
	if len(cluster.Nodes) != 1 || cluster.Nodes[0].KubernetesNode != "node-b" {
		t.Fatalf("cluster nodes=%+v", cluster.Nodes)
	}
	if !cmdConditionReason(cluster.Nodes[0].Conditions, ops.ReasonNodeNotReady) {
		t.Fatalf("volume loader did not enrich node evidence: %+v", cluster.Nodes[0])
	}
}

func TestOpsExplainProjectsDeletingCRFromCleanupSummary(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldInventoryRun := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              `{"items":[]}`,
		"kubectl get pv -o json":                                          `{"items":[]}`,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     `{"items":[]}`,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	t.Cleanup(func() { opsInventoryRunCommand = oldInventoryRun })

	oldNodeFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return fakeNodeEvidenceEnricher{}, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldNodeFactory })

	deletingAt := time.Date(2026, 6, 17, 8, 0, 0, 0, time.UTC)
	oldVolumeSourceFactory := opsSwBlockVolumeSourceFactory
	opsSwBlockVolumeSourceFactory = func() (ops.OperatorSwBlockVolumeSource, error) {
		return &lifecycleOwnerTestClient{volumes: []ops.SwBlockVolumeObject{{
			Ref: ops.OperatorObjectRef{
				Namespace: "default",
				Name:      "delete-pvc",
			},
			Finalizers:        []string{ops.SwBlockVolumeFinalizerName},
			DeletionTimestamp: &deletingAt,
			Spec:              ops.SwBlockVolumeSpec{PVCName: "delete-pvc"},
			Status: ops.SwBlockVolumeCRDStatus{
				VolumeID: "pvc-delete",
				PVCName:  "delete-pvc",
			},
		}}}, nil
	}
	t.Cleanup(func() { opsSwBlockVolumeSourceFactory = oldVolumeSourceFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")

	cleanupSummary := filepath.Join(t.TempDir(), "cleanup-summary.txt")
	cleanupObservedAt := time.Now().UTC().Format(time.RFC3339)
	if err := os.WriteFile(cleanupSummary, []byte(strings.Join([]string{
		"cleanup_status=failed",
		"iscsi_residue_count=1",
		"failure_count=1",
		"reason_codes=iscsi_node_records_present",
		"cleanup_observed_at=" + cleanupObservedAt,
	}, "\n")), 0o600); err != nil {
		t.Fatal(err)
	}

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "explain", "volume", "--namespace", "default", "--cleanup-summary", cleanupSummary, "delete-pvc"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	out := stdout.String()
	for _, want := range []string{
		"managed_volume pvc-delete status=blocked reason=iscsi_node_records_present",
		"managed_volume_delete_safety state=blocked decision=rejected reason=iscsi_node_records_present",
		"managed_volume_action safe_k8s.release_swblockvolume_finalizer mode=dry_run",
	} {
		if !strings.Contains(out, want) {
			t.Fatalf("explain missing %q:\n%s", want, out)
		}
	}
}

func TestOpsDashboardMasterAPIUsesSharedInClusterNodeEvidenceEnrichment(t *testing.T) {
	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return fakeNodeEvidenceEnricher{}, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")

	addr := freeTCPAddr(t)
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run([]string{
			"ops", "dashboard",
			"--master-api", masterAddr,
			"--listen", addr,
			"--serve-duration", "1500ms",
		}, &stdout, &stderr)
	}()

	body := waitForHTTPContains(t, "http://"+addr+"/cluster-evidence.json", `"reason": "node_not_ready"`)
	if !strings.Contains(body, `"kubernetes_node": "node-b"`) || !strings.Contains(body, `"ready": false`) {
		t.Fatalf("dashboard cluster evidence missing enriched node:\n%s", body)
	}
	select {
	case code := <-done:
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("dashboard command did not stop; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
}

func TestLiveNodeEvidenceUsesHelmNamespaceWhenAppNamespaceDefaults(t *testing.T) {
	recorder := &recordingNodeEvidenceEnricher{}
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return recorder, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")

	_, err := enrichLiveObservationCluster("default", time.Second, true, ops.ClusterEvidence{})
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	if recorder.namespace != "kube-system" {
		t.Fatalf("node evidence namespace=%q want kube-system", recorder.namespace)
	}
}

func TestLiveNodeEvidenceNamespaceHonorsHelmNamespaceOverride(t *testing.T) {
	recorder := &recordingNodeEvidenceEnricher{}
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return recorder, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "sw-system")

	_, err := enrichLiveObservationCluster("default", time.Second, true, ops.ClusterEvidence{})
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	if recorder.namespace != "sw-system" {
		t.Fatalf("node evidence namespace=%q want sw-system", recorder.namespace)
	}
}

func TestLiveNodeEvidenceUsesExplicitNonDefaultNamespace(t *testing.T) {
	recorder := &recordingNodeEvidenceEnricher{}
	oldFactory := opsNodeEvidenceEnricherFactory
	opsNodeEvidenceEnricherFactory = func() (ops.OperatorNodeEvidenceEnricher, error) {
		return recorder, nil
	}
	t.Cleanup(func() { opsNodeEvidenceEnricherFactory = oldFactory })
	t.Setenv("KUBERNETES_SERVICE_HOST", "10.0.0.1")

	_, err := enrichLiveObservationCluster("sw-system", time.Second, true, ops.ClusterEvidence{})
	if err != nil {
		t.Fatalf("enrich: %v", err)
	}
	if recorder.namespace != "sw-system" {
		t.Fatalf("node evidence namespace=%q want sw-system", recorder.namespace)
	}
}

type fakeNodeEvidenceEnricher struct{}

func (fakeNodeEvidenceEnricher) EnrichNodeEvidence(_ context.Context, _ string, cluster ops.ClusterEvidence) (ops.ClusterEvidence, error) {
	cluster.Nodes = []ops.NodeEvidence{{
		NodeName:       "node-b",
		KubernetesNode: "node-b",
		Ready:          false,
		Schedulable:    true,
		Conditions: []ops.ObservationCondition{{
			Type:     ops.ConditionReady,
			Status:   "Unknown",
			Reason:   ops.ReasonNodeNotReady,
			Severity: "warning",
			Message:  "Kubernetes node Ready condition is not True",
		}},
	}}
	return cluster, nil
}

type recordingNodeEvidenceEnricher struct {
	namespace string
}

func (r *recordingNodeEvidenceEnricher) EnrichNodeEvidence(_ context.Context, namespace string, cluster ops.ClusterEvidence) (ops.ClusterEvidence, error) {
	r.namespace = namespace
	return cluster, nil
}

func cmdConditionReason(conditions []ops.ObservationCondition, reason string) bool {
	for _, condition := range conditions {
		if condition.Reason == reason {
			return true
		}
	}
	return false
}

type operatorStatusTestWriter struct {
	cluster ops.SwBlockClusterCRDStatus
	volumes []operatorStatusTestVolumeWrite
}

type operatorStatusTestVolumeWrite struct {
	ref    ops.OperatorObjectRef
	status ops.SwBlockVolumeCRDStatus
}

func cmdFrontendPublicationEligibility() ops.SwBlockReplicaEligibilityObject {
	return ops.SwBlockReplicaEligibilityObject{
		Ref: ops.OperatorObjectRef{
			APIVersion: ops.SwBlockVolumeAPIVersion,
			Kind:       ops.SwBlockReplicaEligibilityKind,
			Namespace:  "kube-system",
			Name:       "demo-pvc-r2-ack",
		},
		Spec: ops.SwBlockReplicaEligibilitySpec{
			VolumeName: "demo-pvc",
			VolumeID:   "pvc-demo",
			PVCName:    "demo-pvc",
			ReplicaID:  "r2",
		},
		Status: ops.SwBlockReplicaEligibilityCRDStatus{
			ReasonCode:                         ops.ReturnedReplicaExecutorPreflightReasonAckEligible,
			AckEligibilityKnown:                true,
			AckEligible:                        true,
			FrontendFencedAfterExecution:       true,
			PrimaryUnchanged:                   true,
			DurableFrontierCovered:             true,
			NoCrossVolumeIdentityChange:        true,
			FrontendPublicationDecision:        ops.AuthorityExecutorPublicationDecisionDisabled,
			FrontendPublicationReason:          ops.AuthorityExecutorFrontendPublicationReasonDisabled,
			FrontendPublicationMutationAllowed: false,
		},
	}
}

func cmdFrontendPublicationTarget() ops.SwBlockFrontendPublicationObject {
	return ops.SwBlockFrontendPublicationObject{
		Ref: ops.OperatorObjectRef{
			APIVersion: ops.SwBlockVolumeAPIVersion,
			Kind:       ops.SwBlockFrontendPublicationKind,
			Namespace:  "kube-system",
			Name:       "demo-pvc-r2-frontend-publication",
		},
		Spec: ops.SwBlockFrontendPublicationSpec{
			VolumeName:                         "demo-pvc",
			VolumeID:                           "pvc-demo",
			PVCName:                            "demo-pvc",
			ReplicaID:                          "r2",
			SourceEligibilityName:              "demo-pvc-r2-ack",
			AckEligibilityKnown:                true,
			AckEligible:                        true,
			FrontendFencedAfterExecution:       true,
			PrimaryUnchanged:                   true,
			DurableFrontierCovered:             true,
			NoCrossVolumeIdentityChange:        true,
			FrontendPublicationDecision:        ops.AuthorityExecutorPublicationDecisionDisabled,
			FrontendPublicationReason:          ops.AuthorityExecutorFrontendPublicationReasonDisabled,
			FrontendPublicationMutationAllowed: false,
		},
	}
}

func cmdFrontendPublicationFailbackExecutableTarget() ops.SwBlockFrontendPublicationObject {
	return ops.SwBlockFrontendPublicationObject{
		Ref: ops.OperatorObjectRef{
			APIVersion: ops.SwBlockVolumeAPIVersion,
			Kind:       ops.SwBlockFrontendPublicationKind,
			Namespace:  "kube-system",
			Name:       "demo-pvc-r1-frontend-publication",
		},
		Spec: ops.SwBlockFrontendPublicationSpec{
			VolumeName:                         "demo-pvc",
			VolumeID:                           "pvc-demo",
			PVCName:                            "demo-pvc",
			ReplicaID:                          "r1",
			TargetDataAddr:                     "data-r1",
			TargetCtrlAddr:                     "ctrl-r1",
			SourceFailbackName:                 "demo-pvc-r1-failback",
			NoCrossVolumeIdentityChange:        true,
			FailbackCompleted:                  true,
			AuthorityEpochAdvanced:             true,
			SinglePrimaryAfterFailback:         true,
			PublishTargetSwappedAfterFailback:  true,
			FrontendPublicationDecision:        ops.AuthorityExecutorPublicationDecisionEnabled,
			FrontendPublicationReason:          "frontend_publication_requested",
			FrontendPublicationMutationAllowed: true,
			RuntimeEndpoint:                    "http://127.0.0.1:23260/runtime/frontend-publication",
		},
	}
}

func cmdFailbackTarget() ops.SwBlockReplicaFailbackObject {
	return ops.SwBlockReplicaFailbackObject{
		Ref: ops.OperatorObjectRef{
			APIVersion: ops.SwBlockVolumeAPIVersion,
			Kind:       ops.SwBlockReplicaFailbackKind,
			Namespace:  "kube-system",
			Name:       "demo-pvc-r1-failback",
		},
		Spec: ops.SwBlockReplicaFailbackSpec{
			VolumeName:                   "demo-pvc",
			VolumeID:                     "pvc-demo",
			PVCName:                      "demo-pvc",
			ReplicaID:                    "r1",
			TargetDataAddr:               "data-r1",
			TargetCtrlAddr:               "ctrl-r1",
			AckEligible:                  true,
			FrontendFencedBeforeFailback: true,
			DurableFrontierCovered:       true,
			NoCrossVolumeIdentityChange:  true,
			FailbackDecision:             ops.AuthorityExecutorFailbackDecisionDisabled,
			FailbackReason:               ops.AuthorityExecutorFailbackReasonDisabled,
			FailbackMutationAllowed:      false,
		},
	}
}

func cmdFailbackExecutableTarget() ops.SwBlockReplicaFailbackObject {
	target := cmdFailbackTarget()
	target.Spec.FailbackDecision = ops.AuthorityExecutorFailbackDecisionEnabled
	target.Spec.FailbackReason = "failback_requested"
	target.Spec.FailbackMutationAllowed = true
	target.Spec.RuntimeEndpoint = "http://127.0.0.1:23260/runtime/failback"
	target.Spec.ExpectedCurrentReplicaID = "r2"
	target.Spec.ExpectedCurrentEpoch = 7
	return target
}

func cmdTerminalFailbackTarget() ops.SwBlockReplicaFailbackObject {
	target := cmdFailbackTarget()
	target.Status = ops.SwBlockReplicaFailbackCRDStatus{
		Executor:                          "failback-executor",
		State:                             ops.FailbackStateFailedBack,
		ReasonCode:                        ops.AuthorityExecutorFailbackReasonCompleted,
		FailbackMutationAllowed:           false,
		FailbackStarted:                   true,
		AuthorityEpochAdvanced:            true,
		SinglePrimaryAfterFailback:        true,
		PublishTargetSwappedAfterFailback: true,
		NoCrossVolumeIdentityChange:       true,
	}
	return target
}

func cmdFailbackTargetVolume() ops.SwBlockVolumeObject {
	return ops.SwBlockVolumeObject{
		Ref: ops.OperatorObjectRef{
			APIVersion: ops.SwBlockVolumeAPIVersion,
			Kind:       ops.SwBlockVolumeKind,
			Namespace:  "kube-system",
			Name:       "demo-pvc",
		},
		Status: ops.SwBlockVolumeCRDStatus{
			VolumeID:         "pvc-demo",
			PVCName:          "demo-pvc",
			PrimaryReplicaID: "r2",
			AuthorityEpoch:   7,
			ReplicaReintegrations: []ops.SwBlockVolumeCRDReturnedReplica{{
				ReplicaID:             "r1",
				State:                 ops.ReturnedReplicaStateFenced,
				FrontendFenced:        true,
				FrontendPrimaryReady:  false,
				AckEligibilityKnown:   true,
				AckEligible:           true,
				DurableFrontierKnown:  true,
				DurableFrontierLSN:    52,
				RequiredFrontierKnown: true,
				RequiredFrontierLSN:   52,
				TargetDataAddr:        "data-r1",
				TargetCtrlAddr:        "ctrl-r1",
			}},
			ExecutorContracts: []ops.SwBlockVolumeCRDExecutorContract{{
				ActionType:           ops.ManagedVolumeActionFailbackReturned,
				ReplicaID:            "r1",
				Decision:             ops.ReturnedReplicaExecutorContractDisabled,
				Reason:               ops.ReturnedReplicaExecutorContractReasonExecutorDisabled,
				PreflightDecision:    ops.ReturnedReplicaExecutorPreflightReady,
				PreflightReason:      ops.ReturnedReplicaExecutorPreflightReasonSatisfied,
				AllowedMutationClass: []string{"failback"},
			}},
		},
	}
}

func (w *operatorStatusTestWriter) WriteClusterStatus(_ context.Context, _ ops.OperatorObjectRef, status ops.SwBlockClusterCRDStatus) error {
	w.cluster = status
	return nil
}

func (w *operatorStatusTestWriter) WriteVolumeStatus(_ context.Context, ref ops.OperatorObjectRef, status ops.SwBlockVolumeCRDStatus) error {
	w.volumes = append(w.volumes, operatorStatusTestVolumeWrite{ref: ref, status: status})
	return nil
}

type lifecycleOwnerTestClient struct {
	volumes                         []ops.SwBlockVolumeObject
	eligibilities                   []ops.SwBlockReplicaEligibilityObject
	rebuilds                        []ops.SwBlockReplicaRebuildObject
	failbacks                       []ops.SwBlockReplicaFailbackObject
	frontendTargets                 []ops.SwBlockFrontendPublicationObject
	patches                         []lifecycleOwnerTestPatch
	events                          []ops.OperatorKubernetesEvent
	eligibilityWrites               []lifecycleOwnerTestEligibilityWrite
	rebuildWrites                   []lifecycleOwnerTestRebuildWrite
	rebuildCreates                  []ops.SwBlockReplicaRebuildObject
	failbackCreates                 []ops.SwBlockReplicaFailbackObject
	failbackStatusWrites            []lifecycleOwnerTestFailbackWrite
	frontendPublicationCreates      []ops.SwBlockFrontendPublicationObject
	frontendPublicationStatusWrites []lifecycleOwnerTestFrontendPublicationWrite
}

type cmdFailbackService struct {
	control.UnimplementedFailbackServiceServer
	request *control.FailbackRequest
}

func (s *cmdFailbackService) ExecuteFailback(_ context.Context, req *control.FailbackRequest) (*control.FailbackResponse, error) {
	s.request = req
	return &control.FailbackResponse{
		FailbackStarted:                   true,
		AuthorityEpochAdvanced:            true,
		SinglePrimaryAfterFailback:        true,
		PublishTargetSwappedAfterFailback: true,
		NoStorageMutation:                 true,
		NoCrossVolumeIdentityChange:       true,
		EvidenceRefs:                      []string{"grpc-runtime.txt"},
	}, nil
}

type lifecycleOwnerTestPatch struct {
	ref        ops.OperatorObjectRef
	finalizers []string
}

type lifecycleOwnerTestEligibilityWrite struct {
	ref    ops.OperatorObjectRef
	status ops.SwBlockReplicaEligibilityCRDStatus
}

type lifecycleOwnerTestRebuildWrite struct {
	ref    ops.OperatorObjectRef
	status ops.SwBlockReplicaRebuildCRDStatus
}

type lifecycleOwnerTestFailbackWrite struct {
	ref    ops.OperatorObjectRef
	status ops.SwBlockReplicaFailbackCRDStatus
}

type lifecycleOwnerTestFrontendPublicationWrite struct {
	ref    ops.OperatorObjectRef
	status ops.SwBlockFrontendPublicationCRDStatus
}

func (c *lifecycleOwnerTestClient) ListSwBlockVolumes(_ context.Context, _ string) ([]ops.SwBlockVolumeObject, error) {
	return append([]ops.SwBlockVolumeObject(nil), c.volumes...), nil
}

func (c *lifecycleOwnerTestClient) ListSwBlockReplicaEligibilities(_ context.Context, _ string) ([]ops.SwBlockReplicaEligibilityObject, error) {
	return append([]ops.SwBlockReplicaEligibilityObject(nil), c.eligibilities...), nil
}

func (c *lifecycleOwnerTestClient) ListSwBlockReplicaRebuilds(_ context.Context, _ string) ([]ops.SwBlockReplicaRebuildObject, error) {
	return append([]ops.SwBlockReplicaRebuildObject(nil), c.rebuilds...), nil
}

func (c *lifecycleOwnerTestClient) ListSwBlockReplicaFailbacks(_ context.Context, _ string) ([]ops.SwBlockReplicaFailbackObject, error) {
	return append([]ops.SwBlockReplicaFailbackObject(nil), c.failbacks...), nil
}

func (c *lifecycleOwnerTestClient) ListSwBlockFrontendPublications(_ context.Context, _ string) ([]ops.SwBlockFrontendPublicationObject, error) {
	return append([]ops.SwBlockFrontendPublicationObject(nil), c.frontendTargets...), nil
}

func (c *lifecycleOwnerTestClient) WriteReplicaEligibilityStatus(_ context.Context, ref ops.OperatorObjectRef, status ops.SwBlockReplicaEligibilityCRDStatus) error {
	c.eligibilityWrites = append(c.eligibilityWrites, lifecycleOwnerTestEligibilityWrite{ref: ref, status: status})
	return nil
}

func (c *lifecycleOwnerTestClient) WriteReplicaRebuildStatus(_ context.Context, ref ops.OperatorObjectRef, status ops.SwBlockReplicaRebuildCRDStatus) error {
	c.rebuildWrites = append(c.rebuildWrites, lifecycleOwnerTestRebuildWrite{ref: ref, status: status})
	return nil
}

func (c *lifecycleOwnerTestClient) WriteReplicaFailbackStatus(_ context.Context, ref ops.OperatorObjectRef, status ops.SwBlockReplicaFailbackCRDStatus) error {
	c.failbackStatusWrites = append(c.failbackStatusWrites, lifecycleOwnerTestFailbackWrite{ref: ref, status: status})
	return nil
}

func (c *lifecycleOwnerTestClient) WriteFrontendPublicationStatus(_ context.Context, ref ops.OperatorObjectRef, status ops.SwBlockFrontendPublicationCRDStatus) error {
	c.frontendPublicationStatusWrites = append(c.frontendPublicationStatusWrites, lifecycleOwnerTestFrontendPublicationWrite{ref: ref, status: status})
	return nil
}

func (c *lifecycleOwnerTestClient) CreateSwBlockReplicaRebuild(_ context.Context, _ string, obj ops.SwBlockReplicaRebuildObject) error {
	c.rebuildCreates = append(c.rebuildCreates, obj)
	return nil
}

func (c *lifecycleOwnerTestClient) CreateSwBlockReplicaFailback(_ context.Context, _ string, obj ops.SwBlockReplicaFailbackObject) error {
	c.failbackCreates = append(c.failbackCreates, obj)
	return nil
}

func (c *lifecycleOwnerTestClient) CreateSwBlockFrontendPublication(_ context.Context, _ string, obj ops.SwBlockFrontendPublicationObject) error {
	c.frontendPublicationCreates = append(c.frontendPublicationCreates, obj)
	return nil
}

func (c *lifecycleOwnerTestClient) PatchSwBlockVolumeFinalizers(_ context.Context, ref ops.OperatorObjectRef, finalizers []string) error {
	c.patches = append(c.patches, lifecycleOwnerTestPatch{
		ref:        ref,
		finalizers: append([]string(nil), finalizers...),
	})
	return nil
}

func (c *lifecycleOwnerTestClient) EmitEvent(_ context.Context, event ops.OperatorKubernetesEvent) error {
	c.events = append(c.events, event)
	return nil
}

func TestOpsInventoryRejectsBadRequiredFrontierFlag(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "inventory", "--out", t.TempDir(), "--required-frontier", "pvc-a=not-a-number"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want %d", code, ops.VolumeStatusExitInvalid)
	}
	if !strings.Contains(stderr.String(), "parse required frontier lsn") {
		t.Fatalf("stderr=%s stdout=%s", stderr.String(), stdout.String())
	}
}

func TestOpsInventoryRejectsBadClaimProfile(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "inventory", "--out", t.TempDir(), "--claim-profile", "wishful-ha"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want %d", code, ops.VolumeStatusExitInvalid)
	}
	if !strings.Contains(stderr.String(), "--claim-profile") {
		t.Fatalf("stderr=%s stdout=%s", stderr.String(), stdout.String())
	}
	if !strings.Contains(stderr.String(), ops.PromotionClaimStage2ISCSIALUAMultipath) {
		t.Fatalf("stderr should list stage2 profile: %s", stderr.String())
	}
}

func TestOpsInventoryAcceptsStage2ClaimProfile(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              `{"items":[]}`,
		"kubectl get pv -o json":                                          `{"items":[]}`,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     `{"items":[]}`,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	defer func() { opsInventoryRunCommand = oldRunCommand }()

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "inventory", "--out", t.TempDir(), "--claim-profile", ops.PromotionClaimStage2ISCSIALUAMultipath}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d want %d stderr=%s stdout=%s", code, ops.VolumeStatusExitOK, stderr.String(), stdout.String())
	}
	if strings.Contains(stderr.String(), "--claim-profile") {
		t.Fatalf("stage2 claim profile should pass validation: stderr=%s stdout=%s", stderr.String(), stdout.String())
	}
}

func TestOpsGenerateHelmValuesSingleNodeFromKubernetes(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	outPath := filepath.Join(t.TempDir(), "values.yaml")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", outPath,
		"--target-node", "node-b",
		"--node-limit", "1",
		"--image", "ghcr.io/seaweedfs/seaweed-block:sha-test",
		"--csi-image", "ghcr.io/seaweedfs/seaweed-block-csi:sha-test",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"helm_values_status=ok",
		"network_mode=loopback",
		"ready_kubernetes_nodes=1",
		"discovered_kubernetes_nodes=3",
		"target_node=node-b",
		"restart_persistence_mode=hostpath",
		"state_hostpath=/var/lib/sw-block/k8s",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	values, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"repository: ghcr.io/seaweedfs/seaweed-block",
		"tag: sha-test",
		"externalISCSI: false",
		"externalNVMe: false",
		"externalStatus: false",
		"rejectLoopbackPublishTargets: false",
		"restartPersistence:",
		"mode: hostpath",
		"stateHostPath: /var/lib/sw-block/k8s",
		"expectedSlotsPerVolume: 1",
		"enabled: false",
		"name: node-b",
		"kubernetesNode: node-b",
		"internalIP: 127.0.0.1",
		"dataPort: 19101",
		"controlPort: 19102",
		"launcherDurableImplFlag: false",
		"launcherReplicationAckFlag: false",
	} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("values missing %q:\n%s", want, values)
		}
	}
}

func TestOpsGenerateHelmValuesMultiNodeExternalISCSI(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	outPath := filepath.Join(t.TempDir(), "values.yaml")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", outPath,
		"--replication-factor", "3",
		"--ack-profile", "sync-quorum",
		"--chap-secret", "fixed-chap-secret",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"network_mode=external-iscsi",
		"ready_kubernetes_nodes=3",
		"external_iscsi=true",
		"external_nvme=false",
		"chap_enabled=true",
		"protocol=iscsi",
		"ack_profile=sync-quorum",
		"restart_persistence_mode=hostpath",
		"state_hostpath=/var/lib/sw-block/k8s",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	values, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"replicationFactor: 3",
		"ackProfile: sync-quorum",
		"expectedSlotsPerVolume: 3",
		"externalISCSI: true",
		"externalNVMe: false",
		"externalStatus: false",
		"rejectLoopbackPublishTargets: true",
		"restartPersistence:",
		"mode: hostpath",
		"stateHostPath: /var/lib/sw-block/k8s",
		"enabled: true",
		"secret: fixed-chap-secret",
		"name: node-a",
		"internalIP: 192.168.1.181",
		"dataPort: 19101",
		"controlPort: 19102",
		"name: node-b",
		"internalIP: 192.168.1.184",
		"dataPort: 19103",
		"controlPort: 19104",
		"name: node-c",
		"internalIP: 192.168.1.188",
		"dataPort: 19105",
		"controlPort: 19106",
		"launcherDurableImplFlag: false",
		"launcherReplicationAckFlag: false",
	} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("values missing %q:\n%s", want, values)
		}
	}
	if strings.Contains(string(values), "dataPort: 3260") {
		t.Fatalf("values must not assign dataPort 3260 because it collides with iSCSI listener port:\n%s", values)
	}
}

func TestOpsGenerateHelmValuesMultiNodeExternalNVMe(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	outPath := filepath.Join(t.TempDir(), "values.yaml")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", outPath,
		"--replication-factor", "3",
		"--protocol", "nvme",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"network_mode=external-nvme",
		"ready_kubernetes_nodes=3",
		"external_iscsi=false",
		"external_nvme=true",
		"chap_enabled=false",
		"protocol=nvme",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	values, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"replicationFactor: 3",
		"protocol: nvme",
		"externalISCSI: false",
		"externalNVMe: true",
		"externalStatus: false",
		"rejectLoopbackPublishTargets: true",
		"enabled: false",
		"create: false",
		"secret: \"\"",
		"name: node-a",
		"internalIP: 192.168.1.181",
		"name: node-b",
		"internalIP: 192.168.1.184",
		"name: node-c",
		"internalIP: 192.168.1.188",
	} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("values missing %q:\n%s", want, values)
		}
	}
	if strings.Contains(string(values), "externalISCSI: true") || strings.Contains(string(values), "secret: fixed-chap-secret") {
		t.Fatalf("nvme values must not enable iSCSI or generate CHAP secret:\n%s", values)
	}
}

func TestOpsGenerateHelmValuesMultiNodeNVMeFrontendIPMap(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	outPath := filepath.Join(t.TempDir(), "values.yaml")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", outPath,
		"--replication-factor", "3",
		"--protocol", "nvme",
		"--frontend-ip-map", "node-a=10.0.0.181,node-b=10.0.0.184,node-c=10.0.0.188",
		"--frontend-network-class", "100gbe_tcp",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"network_mode=external-nvme",
		"frontend_ip_map=node-a=10.0.0.181,node-b=10.0.0.184,node-c=10.0.0.188",
		"frontend_network_class=100gbe_tcp",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	values, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"name: node-a",
		"internalIP: 192.168.1.181",
		"managementIP: 192.168.1.181",
		"frontendIP: 10.0.0.181",
		"frontendNetworkClass: 100gbe_tcp",
		"name: node-b",
		"internalIP: 192.168.1.184",
		"managementIP: 192.168.1.184",
		"frontendIP: 10.0.0.184",
		"name: node-c",
		"internalIP: 192.168.1.188",
		"managementIP: 192.168.1.188",
		"frontendIP: 10.0.0.188",
	} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("values missing %q:\n%s", want, values)
		}
	}
}

func TestPhase165_OpsGenerateHelmValuesNVMERDMA(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	outPath := filepath.Join(t.TempDir(), "values.yaml")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values", "--out", outPath, "--replication-factor", "1",
		"--protocol", "nvme", "--nvme-transport", "rdma",
		"--frontend-ip-map", "node-a=10.0.0.181,node-b=10.0.0.184,node-c=10.0.0.188",
		"--frontend-network-class", "100gbe_roce",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{"network_mode=external-nvme", "protocol=nvme", "nvme_transport=rdma", "frontend_network_class=100gbe_roce"} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	values, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{"protocol: nvme", "nvmeTransport: rdma", "externalNVMe: true", "frontendIP: 10.0.0.181", "frontendNetworkClass: 100gbe_roce"} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("values missing %q:\n%s", want, values)
		}
	}
}

func TestPhase165_OpsGenerateHelmValuesNVMERDMARequiresRoCEMap(t *testing.T) {
	for _, args := range [][]string{
		{"--protocol", "iscsi", "--nvme-transport", "rdma"},
		{"--protocol", "nvme", "--nvme-transport", "rdma"},
		{"--protocol", "nvme", "--nvme-transport", "rdma", "--frontend-ip-map", "node-a=10.0.0.181", "--frontend-network-class", "100gbe_tcp"},
	} {
		var stdout, stderr bytes.Buffer
		base := []string{"ops", "generate-helm-values", "--out", filepath.Join(t.TempDir(), "values.yaml")}
		code := run(append(base, args...), &stdout, &stderr)
		if code != ops.VolumeStatusExitInvalid {
			t.Fatalf("args=%v exit=%d want invalid stdout=%s stderr=%s", args, code, stdout.String(), stderr.String())
		}
	}
}

func TestOpsGenerateHelmValuesRejectsIncompleteFrontendIPMap(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", filepath.Join(t.TempDir(), "values.yaml"),
		"--replication-factor", "3",
		"--protocol", "nvme",
		"--frontend-ip-map", "node-a=10.0.0.181,node-b=10.0.0.184",
		"--frontend-network-class", "100gbe_tcp",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want invalid stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), `--frontend-ip-map missing selected node "node-c"`) {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestNodeEvidenceFromWirePreservesFrontendAddress(t *testing.T) {
	node := nodeEvidenceFromWire(&control.NodeEvidence{
		NodeName:             "node-a",
		InternalIp:           "192.168.1.181",
		FrontendIp:           "10.0.0.1",
		FrontendNetworkClass: "100gbe_tcp",
	})
	if node.FrontendIP != "10.0.0.1" || node.FrontendNetworkClass != "100gbe_tcp" {
		t.Fatalf("frontend address evidence dropped: %+v", node)
	}
}

func TestReplicaEvidenceFromWirePreservesFrontendTransport(t *testing.T) {
	replica := replicaEvidenceFromWire(&control.ReplicaEvidence{
		FrontendProtocol:  "nvme",
		FrontendTransport: "rdma",
		FrontendAddr:      "10.0.0.3:4420",
	})
	if replica.FrontendTransport != "rdma" {
		t.Fatalf("frontend transport evidence dropped: %+v", replica)
	}
}

func TestOpsGenerateHelmValuesRestartPersistenceHostPath(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	outPath := filepath.Join(t.TempDir(), "values.yaml")
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", outPath,
		"--target-node", "node-b",
		"--node-limit", "1",
		"--restart-persistence", "hostpath",
		"--state-hostpath", "/var/lib/sw-block",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"restart_persistence_mode=hostpath",
		"state_hostpath=/var/lib/sw-block",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	values, err := os.ReadFile(outPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"blockmaster:",
		"stateHostPath: /var/lib/sw-block",
		"restartPersistence:",
		"mode: hostpath",
	} {
		if !strings.Contains(string(values), want) {
			t.Fatalf("values missing %q:\n%s", want, values)
		}
	}
}

func TestOpsGenerateHelmValuesRejectsUnknownRestartPersistence(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", filepath.Join(t.TempDir(), "values.yaml"),
		"--restart-persistence", "durable-magic",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want invalid stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "--restart-persistence=\"durable-magic\" invalid") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsGenerateHelmValuesRejectsRFAboveSelectedNodes(t *testing.T) {
	oldRunCommand := opsGenerateHelmValuesRunCommand
	opsGenerateHelmValuesRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl get nodes -o wide --no-headers": cmdHelmNodeWide,
	})
	defer func() { opsGenerateHelmValuesRunCommand = oldRunCommand }()

	var stdout, stderr bytes.Buffer
	code := run([]string{
		"ops", "generate-helm-values",
		"--out", filepath.Join(t.TempDir(), "values.yaml"),
		"--target-node", "node-b",
		"--replication-factor", "3",
	}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want invalid stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
	if !strings.Contains(stderr.String(), "requires at least 3 selected Ready nodes; selected=1") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsDescribeVolumeFromBundle(t *testing.T) {
	dir := writeCmdObservationBundle(t)
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "describe", "volume", "--from-bundle", dir, "pvc-observed"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"cluster status=degraded volumes=1",
		"volume pvc-observed status=ok rf=3 ack=sync-quorum",
		"primary r2 on node-b frontend=192.168.1.184:3260",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
}

func TestOpsDescribeVolumeFromBundlePrefersProductClusterEvidence(t *testing.T) {
	dir := writeCmdProductClusterBundle(t)
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "describe", "volume", "--from-bundle", dir, "pvc-product"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"cluster status=ok volumes=1 nodes=1",
		"volume pvc-product status=ok rf=3 ack=sync-quorum",
		"primary r2 on node-b frontend=192.168.1.184:3260",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
	if strings.Contains(stdout.String(), "pvc-observed") {
		t.Fatalf("describe should prefer product cluster evidence over fallback inventory:\n%s", stdout.String())
	}
}

func TestOpsReportFromBundleWritesStaticReadOnlyArtifacts(t *testing.T) {
	dir := writeCmdProductClusterBundle(t)
	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "report", "--from-bundle", dir, "--out", outDir}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, name := range []string{
		ops.ObservationReportHTMLArtifact,
		ops.ObservationReportJSONArtifact,
		ops.ObservationReportJSONLArtifact,
		ops.ObservationOperatorSnapshotArtifact,
		ops.ObservationReportTextArtifact,
	} {
		if _, err := os.Stat(filepath.Join(outDir, name)); err != nil {
			t.Fatalf("missing report artifact %s: %v", name, err)
		}
	}
	html, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportHTMLArtifact))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"sw-block read-only status",
		"pvc-product",
		"192.168.1.184:3260",
		"This report is observation-only",
	} {
		if !strings.Contains(string(html), want) {
			t.Fatalf("html missing %q:\n%s", want, html)
		}
	}
	summary, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportTextArtifact))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(summary), "read_only=true") || !strings.Contains(string(summary), "volume=pvc-product") {
		t.Fatalf("summary missing report evidence:\n%s", summary)
	}
	if !strings.Contains(stdout.String(), "report_status=ok") ||
		!strings.Contains(stdout.String(), "html=index.html") ||
		!strings.Contains(stdout.String(), "operator_snapshot=operator-snapshot.json") {
		t.Fatalf("stdout missing report paths:\n%s", stdout.String())
	}
}

func TestOpsReturnedReplicaFromBundleSurfacesAcrossReportExplainDashboard(t *testing.T) {
	dir := writeCmdReturnedReplicaBundle(t)
	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "report", "--from-bundle", dir, "--out", outDir}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("report exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	summary, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportTextArtifact))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"managed_volume_returned_replica=pvc-returned replica=r1 state=fenced reason=returned_replica_frontend_fenced",
		"managed_volume_executor_preflight=authority.reintegrate_returned_replica target=r1 decision=ready reason=preconditions_satisfied mode=dry_run executor=authority_recovery_executor mutation_allowed=false ack_eligibility_known=true required_lsn=4241 durable_lsn=4241",
		"managed_volume_executor_contract=authority.reintegrate_returned_replica target=r1 decision=disabled reason=executor_policy_disabled executor=authority_recovery_executor execution_enabled=false mutation_allowed=false allowed_mutation=ack_eligibility terminal_evidence=ack_eligibility_known,ack_eligible_true,frontend_fenced_after_execution,primary_unchanged,durable_frontier_covered,no_cross_volume_identity_change",
		"managed_volume_action=authority.reintegrate_returned_replica mode=dry_run side_effect=authority_mutating executor=authority_recovery_executor decision=allowed",
	} {
		if !strings.Contains(string(summary), want) {
			t.Fatalf("report summary missing %q:\n%s", want, summary)
		}
	}
	snapshot, err := os.ReadFile(filepath.Join(outDir, ops.ObservationOperatorSnapshotArtifact))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"replica_reintegrations": [`,
		`"executor_preflights": [`,
		`"executor_contracts": [`,
		`"state": "fenced"`,
		`"reason_code": "returned_replica_frontend_fenced"`,
		`"reason": "executor_policy_disabled"`,
		`"execution_enabled": false`,
		`"reason": "preconditions_satisfied"`,
		`"type": "authority.reintegrate_returned_replica"`,
	} {
		if !strings.Contains(string(snapshot), want) {
			t.Fatalf("operator snapshot missing %q:\n%s", want, snapshot)
		}
	}

	writer := &operatorStatusTestWriter{}
	oldFactory := opsOperatorStatusWriterFactory
	opsOperatorStatusWriterFactory = func() (ops.OperatorStatusWriter, error) {
		return writer, nil
	}
	t.Cleanup(func() { opsOperatorStatusWriterFactory = oldFactory })
	stdout.Reset()
	stderr.Reset()
	code = run([]string{"ops", "operator-status", "--from-bundle", dir, "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("operator-status exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(writer.volumes) != 1 {
		t.Fatalf("operator-status writes=%+v", writer.volumes)
	}
	returned := writer.volumes[0].status.ReplicaReintegrations
	if len(returned) != 1 || returned[0].ReplicaID != "r1" || returned[0].State != ops.ReturnedReplicaStateFenced {
		t.Fatalf("CRD returned replicas=%+v", returned)
	}
	contracts := writer.volumes[0].status.ExecutorContracts
	if len(contracts) != 1 ||
		contracts[0].Decision != ops.ReturnedReplicaExecutorContractDisabled ||
		contracts[0].ExecutionEnabled ||
		contracts[0].MutationAllowed {
		t.Fatalf("CRD executor contracts=%+v", contracts)
	}
	foundReintegrate := false
	for _, action := range writer.volumes[0].status.AllowedActions {
		if action.Type == ops.ManagedVolumeActionReintegrateReturned {
			foundReintegrate = true
		}
	}
	if !foundReintegrate {
		t.Fatalf("CRD actions=%+v", writer.volumes[0].status.AllowedActions)
	}

	stdout.Reset()
	stderr.Reset()
	code = run([]string{"ops", "explain", "volume", "--from-bundle", dir, "pvc-returned"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("explain exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"managed_volume_returned_replica=pvc-returned replica=r1 state=fenced reason=returned_replica_frontend_fenced",
		"managed_volume_executor_preflight authority.reintegrate_returned_replica target=r1 decision=ready reason=preconditions_satisfied mode=dry_run executor=authority_recovery_executor mutation_allowed=false ack_eligibility_known=true required_lsn=4241 durable_lsn=4241",
		"managed_volume_executor_contract authority.reintegrate_returned_replica target=r1 decision=disabled reason=executor_policy_disabled executor=authority_recovery_executor execution_enabled=false mutation_allowed=false allowed_mutation=ack_eligibility terminal_evidence=ack_eligibility_known,ack_eligible_true,frontend_fenced_after_execution,primary_unchanged,durable_frontier_covered,no_cross_volume_identity_change",
		"managed_volume_action authority.reintegrate_returned_replica mode=dry_run",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("explain missing %q:\n%s", want, stdout.String())
		}
	}

	addr := freeTCPAddr(t)
	stdout.Reset()
	stderr.Reset()
	done := make(chan int, 1)
	go func() {
		done <- run([]string{
			"ops", "dashboard",
			"--from-bundle", dir,
			"--listen", addr,
			"--serve-duration", "500ms",
		}, &stdout, &stderr)
	}()
	body := waitForHTTPContains(t, "http://"+addr+"/operator-snapshot.json", `"replica_reintegrations": [`)
	for _, want := range []string{
		`"reason_code": "returned_replica_frontend_fenced"`,
		`"executor_preflights": [`,
		`"executor_contracts": [`,
		`"reason": "preconditions_satisfied"`,
		`"reason": "executor_policy_disabled"`,
		`"execution_enabled": false`,
		`"type": "authority.reintegrate_returned_replica"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard operator snapshot missing %q:\n%s", want, body)
		}
	}
	select {
	case code := <-done:
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("dashboard exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("dashboard command did not stop; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
}

func TestOpsReturnedReplicaRebuildFromBundleSurfacesAcrossReportExplainDashboard(t *testing.T) {
	dir := writeCmdReturnedReplicaRebuildBundle(t)
	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "report", "--from-bundle", dir, "--out", outDir}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("report exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	summary, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportTextArtifact))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		"managed_volume_returned_replica=pvc-rebuild replica=r1 state=recovering reason=candidate_frontier_behind",
		"managed_volume_executor_preflight=authority.rebuild_returned_replica target=r1 decision=ready reason=preconditions_satisfied mode=dry_run executor=authority_recovery_executor mutation_allowed=false ack_eligibility_known=true required_lsn=4241 durable_lsn=4240",
		"managed_volume_executor_contract=authority.rebuild_returned_replica target=r1 decision=disabled reason=executor_policy_disabled executor=authority_recovery_executor execution_enabled=false mutation_allowed=false allowed_mutation=rebuild_traffic terminal_evidence=frontend_fenced_before_rebuild,primary_unchanged,durable_frontier_caught_up,no_frontend_publication,no_cross_volume_identity_change",
		"managed_volume_action=authority.rebuild_returned_replica mode=dry_run side_effect=authority_mutating executor=authority_recovery_executor decision=rejected reason=policy_disabled",
	} {
		if !strings.Contains(string(summary), want) {
			t.Fatalf("report summary missing %q:\n%s", want, summary)
		}
	}
	snapshot, err := os.ReadFile(filepath.Join(outDir, ops.ObservationOperatorSnapshotArtifact))
	if err != nil {
		t.Fatal(err)
	}
	for _, want := range []string{
		`"reason_code": "candidate_frontier_behind"`,
		`"type": "authority.rebuild_returned_replica"`,
		`"allowed_mutation_class": [`,
		`"rebuild_traffic"`,
		`"durable_frontier_caught_up"`,
		`"decision_reason": "policy_disabled"`,
	} {
		if !strings.Contains(string(snapshot), want) {
			t.Fatalf("operator snapshot missing %q:\n%s", want, snapshot)
		}
	}

	writer := &operatorStatusTestWriter{}
	oldFactory := opsOperatorStatusWriterFactory
	opsOperatorStatusWriterFactory = func() (ops.OperatorStatusWriter, error) {
		return writer, nil
	}
	t.Cleanup(func() { opsOperatorStatusWriterFactory = oldFactory })
	stdout.Reset()
	stderr.Reset()
	code = run([]string{"ops", "operator-status", "--from-bundle", dir, "--namespace", "kube-system"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("operator-status exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if len(writer.volumes) != 1 {
		t.Fatalf("operator-status writes=%+v", writer.volumes)
	}
	status := writer.volumes[0].status
	if len(status.ExecutorPreflights) != 1 ||
		status.ExecutorPreflights[0].ActionType != ops.ManagedVolumeActionRebuildReturned ||
		status.ExecutorPreflights[0].Decision != ops.ReturnedReplicaExecutorPreflightReady {
		t.Fatalf("CRD preflights=%+v", status.ExecutorPreflights)
	}
	if len(status.ExecutorContracts) != 1 ||
		status.ExecutorContracts[0].ActionType != ops.ManagedVolumeActionRebuildReturned ||
		status.ExecutorContracts[0].Decision != ops.ReturnedReplicaExecutorContractDisabled ||
		status.ExecutorContracts[0].ExecutionEnabled ||
		status.ExecutorContracts[0].MutationAllowed ||
		!cmdStringSliceContains(status.ExecutorContracts[0].AllowedMutationClass, "rebuild_traffic") {
		t.Fatalf("CRD contracts=%+v", status.ExecutorContracts)
	}

	stdout.Reset()
	stderr.Reset()
	code = run([]string{"ops", "explain", "volume", "--from-bundle", dir, "pvc-rebuild"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("explain exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"managed_volume_executor_preflight authority.rebuild_returned_replica target=r1 decision=ready reason=preconditions_satisfied mode=dry_run executor=authority_recovery_executor mutation_allowed=false ack_eligibility_known=true required_lsn=4241 durable_lsn=4240",
		"managed_volume_executor_contract authority.rebuild_returned_replica target=r1 decision=disabled reason=executor_policy_disabled executor=authority_recovery_executor execution_enabled=false mutation_allowed=false allowed_mutation=rebuild_traffic terminal_evidence=frontend_fenced_before_rebuild,primary_unchanged,durable_frontier_caught_up,no_frontend_publication,no_cross_volume_identity_change",
		"managed_volume_action authority.rebuild_returned_replica mode=dry_run",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("explain missing %q:\n%s", want, stdout.String())
		}
	}

	addr := freeTCPAddr(t)
	stdout.Reset()
	stderr.Reset()
	done := make(chan int, 1)
	go func() {
		done <- run([]string{
			"ops", "dashboard",
			"--from-bundle", dir,
			"--listen", addr,
			"--serve-duration", "500ms",
		}, &stdout, &stderr)
	}()
	body := waitForHTTPContains(t, "http://"+addr+"/operator-snapshot.json", `"type": "authority.rebuild_returned_replica"`)
	for _, want := range []string{
		`"reason_code": "candidate_frontier_behind"`,
		`"allowed_mutation_class": [`,
		`"rebuild_traffic"`,
		`"execution_enabled": false`,
		`"decision_reason": "policy_disabled"`,
	} {
		if !strings.Contains(body, want) {
			t.Fatalf("dashboard operator snapshot missing %q:\n%s", want, body)
		}
	}
	select {
	case code := <-done:
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("dashboard exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("dashboard command did not stop; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
}

func TestOpsReportFromBundleAllowsEmptyClusterEvidence(t *testing.T) {
	dir := t.TempDir()
	productDir := filepath.Join(dir, "demo", "product-observation")
	if err := os.MkdirAll(productDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := ops.NewClusterEvidence(time.Date(2026, 5, 17, 21, 0, 0, 0, time.UTC))
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(productDir, ops.ClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "report", "--from-bundle", dir, "--out", outDir}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	summary, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportTextArtifact))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(summary), "volumes=0") || !strings.Contains(string(summary), "read_only=true") {
		t.Fatalf("summary missing empty-cluster evidence:\n%s", summary)
	}
}

func TestOpsReportFromBundleSkipsCorruptClusterEvidenceCandidate(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "a-stale", "status"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "a-stale", "status", ops.ClusterEvidenceArtifact), []byte("{not-json"), 0o644); err != nil {
		t.Fatal(err)
	}
	validDir := filepath.Join(dir, "z-restart")
	if err := os.MkdirAll(validDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := ops.NewClusterEvidence(time.Date(2026, 5, 27, 12, 0, 0, 0, time.UTC))
	cluster.Volumes = []ops.VolumeEvidence{{
		VolumeID:          "pvc-valid",
		Namespace:         "default",
		PVCName:           "demo-pvc",
		ReplicationFactor: 1,
		Status:            ops.ObservationStatusOK,
		PrimaryReplica:    "r1",
		PrimaryNode:       "node-b",
		PublishTarget:     "192.168.1.184:3260",
	}}
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(validDir, ops.RestartClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}

	outDir := t.TempDir()
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "report", "--from-bundle", dir, "--out", outDir}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	summary, err := os.ReadFile(filepath.Join(outDir, ops.ObservationReportTextArtifact))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(summary), "volume=pvc-valid") || strings.Contains(string(summary), "not-json") {
		t.Fatalf("summary did not use valid evidence:\n%s", summary)
	}
	snapshot, err := os.ReadFile(filepath.Join(outDir, ops.ObservationOperatorSnapshotArtifact))
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(string(snapshot), `"volume_id": "pvc-valid"`) || !strings.Contains(string(snapshot), `"read_only": true`) {
		t.Fatalf("operator snapshot missing valid read-only evidence:\n%s", snapshot)
	}
}

func TestOpsDashboardFromBundleServesReadOnlyHTTP(t *testing.T) {
	dir := writeCmdProductClusterBundle(t)
	addr := freeTCPAddr(t)
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run([]string{
			"ops", "dashboard",
			"--from-bundle", dir,
			"--listen", addr,
			"--serve-duration", "500ms",
		}, &stdout, &stderr)
	}()

	body := waitForHTTPContains(t, "http://"+addr+"/summary.txt", "managed_volume=pvc-product")
	if !strings.Contains(body, "read_only=true") {
		t.Fatalf("summary missing read_only=true:\n%s", body)
	}
	snapshot := waitForHTTPContains(t, "http://"+addr+"/operator-snapshot.json", `"read_only": true`)
	if !strings.Contains(snapshot, `"mutation_allowed": false`) {
		t.Fatalf("operator snapshot missing read-only boundary:\n%s", snapshot)
	}
	postResp, err := http.Post("http://"+addr+"/", "application/json", strings.NewReader(`{"action":"promote"}`))
	if err != nil {
		t.Fatal(err)
	}
	defer postResp.Body.Close()
	if postResp.StatusCode != http.StatusMethodNotAllowed {
		t.Fatalf("post status=%d", postResp.StatusCode)
	}

	select {
	case code := <-done:
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("dashboard command did not stop; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
	if !strings.Contains(stdout.String(), "dashboard_status=ok") ||
		!strings.Contains(stdout.String(), "read_only=true") {
		t.Fatalf("stdout missing dashboard summary:\n%s", stdout.String())
	}
}

func TestOpsDashboardMasterAPIServesLiveClusterEvidence(t *testing.T) {
	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()
	addr := freeTCPAddr(t)
	var stdout, stderr bytes.Buffer
	done := make(chan int, 1)
	go func() {
		done <- run([]string{
			"ops", "dashboard",
			"--master-api", masterAddr,
			"--listen", addr,
			"--serve-duration", "1500ms",
		}, &stdout, &stderr)
	}()

	body := waitForHTTPContains(t, "http://"+addr+"/cluster-evidence.json", `"event_type": "csi_reattach_observed"`)
	if !strings.Contains(body, `"managed_volumes"`) {
		t.Fatalf("cluster evidence missing managed_volumes:\n%s", body)
	}
	snapshot := waitForHTTPContains(t, "http://"+addr+"/operator-snapshot.json", `"read_only": true`)
	if !strings.Contains(snapshot, `"api_version": "block.seaweedfs.com/v1alpha1"`) {
		t.Fatalf("operator snapshot missing api version:\n%s", snapshot)
	}

	select {
	case code := <-done:
		if code != ops.VolumeStatusExitOK {
			t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
		}
	case <-time.After(2 * time.Second):
		t.Fatalf("dashboard command did not stop; stdout=%s stderr=%s", stdout.String(), stderr.String())
	}
}

func TestOpsTimelineVolumeFromBundleJSONL(t *testing.T) {
	dir := writeCmdObservationBundle(t)
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "timeline", "volume", "--from-bundle", dir, "-o", "jsonl", "pvc-observed"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	if !strings.Contains(stdout.String(), `"event_type":"authority_published"`) ||
		!strings.Contains(stdout.String(), `"reason_code":"candidate_covers_required_frontier"`) {
		t.Fatalf("stdout missing timeline jsonl:\n%s", stdout.String())
	}
}

func freeTCPAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	if err := ln.Close(); err != nil {
		t.Fatal(err)
	}
	return addr
}

func waitForHTTPContains(t *testing.T, url, want string) string {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err != nil {
			lastErr = err
			time.Sleep(20 * time.Millisecond)
			continue
		}
		body, readErr := io.ReadAll(resp.Body)
		_ = resp.Body.Close()
		if readErr != nil {
			lastErr = readErr
			time.Sleep(20 * time.Millisecond)
			continue
		}
		if resp.StatusCode == http.StatusOK && strings.Contains(string(body), want) {
			return string(body)
		}
		lastErr = fmt.Errorf("status=%d body=%s", resp.StatusCode, body)
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s containing %q: %v", url, want, lastErr)
	return ""
}

func TestOpsExplainVolumeFromBundleBlockedImagePull(t *testing.T) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "demo"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "demo", ops.KubeSystemPodsDeploysArtifact), []byte(`NAME READY STATUS RESTARTS AGE IP NODE
pod/sw-block-csi-node-n948t 0/2 Init:ErrImagePull 0 2m3s 192.168.1.184 node-b
deployment.apps/sw-block-csi-controller 1/1 1 1 2m3s block-csi sw-block-csi:local
`), 0o644); err != nil {
		t.Fatal(err)
	}
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "explain", "volume", "--from-bundle", dir, "pvc-blocked"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"volume pvc-blocked status=blocked rf=3 reason=csi_node_image_pull_failed",
		"waiting=ImagePullBackOff on node node-b image sw-block-csi:local",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
}

func TestOpsDescribeVolumeLiveInventory(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              cmdSinglePVCListJSON,
		"kubectl get pv -o json":                                          cmdSinglePVListJSON,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     cmdSingleDeploymentListJSON,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	defer func() { opsInventoryRunCommand = oldRunCommand }()

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "describe", "volume", "pvc-live", "--namespace", "default", "--product-revision", "product-rev"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	for _, want := range []string{
		"cluster status=ok volumes=1 nodes=0",
		"volume pvc-live status=ok rf=1 ack=best-effort",
		"pvc default/app-live",
		"primary r1 on node-b frontend=127.0.0.1:3260",
	} {
		if !strings.Contains(stdout.String(), want) {
			t.Fatalf("stdout missing %q:\n%s", want, stdout.String())
		}
	}
}

func TestOpsClusterAndVolumesLiveInventory(t *testing.T) {
	t.Setenv("SW_BLOCK_HELM_NAMESPACE", "") // the stubbed holder namespace is the default
	oldRunCommand := opsInventoryRunCommand
	opsInventoryRunCommand = fixtureCmdKubectl(map[string]string{
		"kubectl -n default get pvc -o json":                              cmdSinglePVCListJSON,
		"kubectl get pv -o json":                                          cmdSinglePVListJSON,
		"kubectl -n default get deploy -l app=sw-blockvolume -o json":     cmdSingleDeploymentListJSON,
		"kubectl -n kube-system get deploy -l app=sw-blockvolume -o json": `{"items":[]}`,
	})
	defer func() { opsInventoryRunCommand = oldRunCommand }()

	var clusterOut, clusterErr bytes.Buffer
	code := run([]string{"ops", "cluster", "--namespace", "default", "--product-revision", "product-rev"}, &clusterOut, &clusterErr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("cluster exit=%d stderr=%s stdout=%s", code, clusterErr.String(), clusterOut.String())
	}
	if !strings.Contains(clusterOut.String(), "cluster status=ok volumes=1 nodes=0") ||
		!strings.Contains(clusterOut.String(), "volume pvc-live status=ok rf=1 ack=best-effort") {
		t.Fatalf("cluster output missing evidence:\n%s", clusterOut.String())
	}

	var volumesOut, volumesErr bytes.Buffer
	code = run([]string{"ops", "volumes", "--namespace", "default", "--product-revision", "product-rev"}, &volumesOut, &volumesErr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("volumes exit=%d stderr=%s stdout=%s", code, volumesErr.String(), volumesOut.String())
	}
	if !strings.Contains(volumesOut.String(), "volume pvc-live status=ok rf=1 primary=r1 node=node-b frontend=127.0.0.1:3260") {
		t.Fatalf("volumes output missing evidence:\n%s", volumesOut.String())
	}
}

func cleanCmdResidueCommand(_ context.Context, name string, args ...string) ([]byte, error) {
	switch name {
	case "iscsiadm":
		return []byte("iscsiadm: No active sessions.\n"), errors.New("exit status 21")
	case "nvme":
		return []byte(`{"Subsystems":[]}`), nil
	case "ps", "tasklist":
		return []byte("PID ARGS\n1 unrelated\n"), nil
	default:
		return nil, fmt.Errorf("unexpected command %s", name)
	}
}

const cmdHelmNodeWide = `node-a    Ready                      worker          10d   v1.34.4+k3s1   192.168.1.181   <none>        Ubuntu 24.04   6.8.0   containerd://2.0.0
node-b    Ready                      control-plane   10d   v1.34.4+k3s1   192.168.1.184   <none>        Ubuntu 24.04   6.8.0   containerd://2.0.0
node-c   Ready                      worker          10d   v1.34.4+k3s1   192.168.1.188   <none>        Ubuntu 24.04   6.8.0   containerd://2.0.0
bad1   Ready,SchedulingDisabled   worker          10d   v1.34.4+k3s1   192.168.1.199   <none>        Ubuntu 24.04   6.8.0   containerd://2.0.0
bad2   NotReady                   worker          10d   v1.34.4+k3s1   192.168.1.200   <none>        Ubuntu 24.04   6.8.0   containerd://2.0.0
bad3   Ready                      worker          10d   v1.34.4+k3s1   127.0.0.1       <none>        Ubuntu 24.04   6.8.0   containerd://2.0.0
`

const cmdSinglePVCListJSON = `{
  "items": [
    {"metadata":{"name":"app-live","namespace":"default","uid":"uid-live"},"spec":{"volumeName":"pvc-live","storageClassName":"sw-block-dynamic"},"status":{"phase":"Bound"}}
  ]
}`

const cmdSinglePVListJSON = `{
  "items": [
    {"metadata":{"name":"pvc-live"},"spec":{"claimRef":{"namespace":"default","name":"app-live","uid":"uid-live"},"csi":{"driver":"block.csi.seaweedfs.com","volumeHandle":"pvc-live"}}}
  ]
}`

const cmdSingleDeploymentListJSON = `{
  "items": [
    {
      "metadata":{
        "name":"sw-blockvolume-pvc-live-r1",
        "namespace":"default",
        "labels":{"app":"sw-blockvolume","sw-block.seaweedfs.com/volume":"pvc-live","sw-block.seaweedfs.com/replica":"r1"},
        "ownerReferences":[{"kind":"PersistentVolumeClaim","name":"app-live","uid":"uid-live"}]
      },
      "spec":{"template":{"spec":{"nodeSelector":{"kubernetes.io/hostname":"node-b"},"containers":[{"name":"blockvolume","args":["--server-id=node-b","--volume-id=pvc-live","--replica-id=r1","--data-addr=127.0.0.1:19101","--ctrl-addr=127.0.0.1:19102","--status-addr=127.0.0.1:23260","--iscsi-listen=127.0.0.1:3260","--iscsi-iqn=iqn.2026-05.io.seaweedfs:pvc-live"]}]}}},
      "status":{"replicas":1,"readyReplicas":1}
    }
  ]
}`

func writeCmdObservationBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	inventoryDir := filepath.Join(dir, "demo", "ops-inventory-reader-verified")
	if err := os.MkdirAll(inventoryDir, 0o755); err != nil {
		t.Fatal(err)
	}
	inventory := ops.BuildVolumeInventory(ops.VolumeInventoryInput{
		ProductRevision: "product-rev",
		Volumes: []ops.VolumeInventoryVolumeInput{{
			VolumeID:          "pvc-observed",
			Namespace:         "default",
			PVCName:           "sw-block-demo-pvc",
			PVName:            "pvc-observed",
			ReplicationFactor: 3,
			Replicas: []ops.VolumeInventoryReplicaInput{
				{
					ReplicaID:              "r2",
					ServerID:               "node-loss-r2",
					NodeName:               "node-b",
					Observed:               true,
					Protocol:               "iscsi",
					FrontendAddress:        "192.168.1.184:3260",
					AuthorityRole:          "primary",
					ReplicationRole:        "none",
					Healthy:                true,
					FrontendPrimaryReady:   true,
					Epoch:                  2,
					EndpointVersion:        1,
					AckProfile:             ops.PromotionAckProfileSyncQuorum,
					ClaimProfile:           ops.PromotionClaimBetaRecovery,
					DurableLatched:         true,
					DurableOperational:     true,
					RequiredFrontierKnown:  true,
					RequiredFrontierLSN:    52,
					CandidateFrontierKnown: true,
					CandidateFrontierLSN:   52,
				},
				{
					ReplicaID:              "r3",
					ServerID:               "node-loss-r3",
					NodeName:               "node-c",
					Observed:               true,
					Protocol:               "iscsi",
					FrontendAddress:        "192.168.1.188:3260",
					AuthorityRole:          "unknown",
					ReplicationRole:        "replica_ready",
					AckProfile:             ops.PromotionAckProfileSyncQuorum,
					ClaimProfile:           ops.PromotionClaimBetaRecovery,
					DurableLatched:         true,
					DurableOperational:     true,
					RequiredFrontierKnown:  true,
					RequiredFrontierLSN:    52,
					CandidateFrontierKnown: true,
					CandidateFrontierLSN:   52,
				},
			},
		}},
	})
	raw, err := ops.MarshalObservationJSON(inventory)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(inventoryDir, ops.VolumeInventoryArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "demo", ops.NodeLossRecoverySummaryArtifact), []byte(strings.Join([]string{
		"result=promoted",
		"ack_profile=sync-quorum",
		"promoted=r2@node-b",
		"before_frontend=192.168.1.181:3260",
		"after_frontend=192.168.1.184:3260",
		"reader_verified=true",
		"pod_recreate_used=true",
		"old_primary_stale_io_success_count=0",
	}, "\n")), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "demo", ops.ControlPlaneTimelineArtifact), []byte("event=authority_published from=r1 to=r2 primary=r2 primary_count=1 volume=pvc-observed\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func writeCmdProductClusterBundle(t *testing.T) string {
	t.Helper()
	dir := writeCmdObservationBundle(t)
	productDir := filepath.Join(dir, "demo", "product-observation")
	if err := os.MkdirAll(productDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := ops.NewClusterEvidence(time.Date(2026, 5, 17, 20, 0, 0, 0, time.UTC))
	cluster.ProductRevision = "product-cluster-rev"
	cluster.Status = ops.ObservationStatusOK
	cluster.Nodes = []ops.NodeEvidence{{
		NodeName:      "node-b",
		InternalIP:    "192.168.1.184",
		Schedulable:   true,
		Ready:         true,
		ReplicaCount:  1,
		MissingImages: nil,
	}}
	cluster.Volumes = []ops.VolumeEvidence{{
		VolumeID:          "pvc-product",
		Namespace:         "default",
		PVCName:           "sw-block-example-pvc",
		ReplicationFactor: 3,
		AckProfile:        ops.PromotionAckProfileSyncQuorum,
		DesiredReplicas:   3,
		ObservedReplicas:  3,
		Status:            ops.ObservationStatusOK,
		PrimaryReplica:    "r2",
		PrimaryNode:       "node-b",
		PublishTarget:     "192.168.1.184:3260",
		Replicas: []ops.ReplicaEvidence{{
			ReplicaID:      "r2",
			KubernetesNode: "node-b",
			Observed:       true,
			Role:           "primary",
			FrontendAddr:   "192.168.1.184:3260",
		}},
	}}
	cluster.Events = []ops.ClusterEvent{{
		EventID:   "master-1",
		EventTime: time.Date(2026, 5, 17, 20, 1, 0, 0, time.UTC),
		VolumeID:  "pvc-product",
		ReplicaID: "r2",
		Type:      ops.EventTypeCSIReattachObserved,
		Severity:  "info",
		Reason:    ops.EventTypeCSIReattachObserved,
		Message:   "CSI staged volume on node",
		NewValue:  "192.168.1.184:3260",
	}}
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(productDir, ops.ClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func writeCmdReturnedReplicaBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	productDir := filepath.Join(dir, "demo", "product-observation")
	if err := os.MkdirAll(productDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := ops.NewClusterEvidence(time.Date(2026, 6, 19, 8, 40, 0, 0, time.UTC))
	cluster.ProductRevision = "phase46-test"
	cluster.Status = ops.ObservationStatusRecovering
	cluster.Volumes = []ops.VolumeEvidence{{
		VolumeID:              "pvc-returned",
		Namespace:             "default",
		PVCName:               "returned-pvc",
		ReplicationFactor:     2,
		Status:                ops.ObservationStatusRecovering,
		PrimaryReplica:        "r2",
		PrimaryNode:           "node-b",
		PublishTarget:         "192.168.1.184:3260",
		Epoch:                 2,
		EndpointVersion:       1,
		RequiredFrontierKnown: true,
		RequiredFrontierLSN:   4241,
		Replicas: []ops.ReplicaEvidence{{
			ReplicaID:            "r1",
			KubernetesNode:       "node-a",
			Observed:             true,
			Role:                 "previous_primary",
			ReplicationRole:      "replica_ready",
			Healthy:              false,
			FrontendPrimaryReady: false,
			AckEligibilityKnown:  true,
			AckEligible:          false,
			DurableFrontierKnown: true,
			DurableFrontierLSN:   4241,
			StalePrimaryFenced:   true,
			SupportBundlePath:    "returned-replica-summary.txt",
		}, {
			ReplicaID:            "r2",
			KubernetesNode:       "node-b",
			Observed:             true,
			Role:                 "primary",
			Healthy:              true,
			FrontendPrimaryReady: true,
			ReplicationRole:      "none",
			FrontendAddr:         "192.168.1.184:3260",
			DurableFrontierKnown: true,
			DurableFrontierLSN:   4241,
		}},
	}}
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(productDir, ops.ClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func writeCmdReturnedReplicaRebuildBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	productDir := filepath.Join(dir, "demo", "product-observation")
	if err := os.MkdirAll(productDir, 0o755); err != nil {
		t.Fatal(err)
	}
	cluster := ops.NewClusterEvidence(time.Date(2026, 6, 23, 18, 0, 0, 0, time.UTC))
	cluster.ProductRevision = "phase56-test"
	cluster.Status = ops.ObservationStatusRecovering
	cluster.Volumes = []ops.VolumeEvidence{{
		VolumeID:              "pvc-rebuild",
		Namespace:             "default",
		PVCName:               "rebuild-pvc",
		ReplicationFactor:     3,
		Status:                ops.ObservationStatusRecovering,
		PrimaryReplica:        "r2",
		PrimaryNode:           "node-b",
		PublishTarget:         "192.168.1.184:3260",
		Epoch:                 3,
		EndpointVersion:       7,
		RequiredFrontierKnown: true,
		RequiredFrontierLSN:   4241,
		Replicas: []ops.ReplicaEvidence{{
			ReplicaID:            "r1",
			KubernetesNode:       "node-a",
			Observed:             true,
			Role:                 "previous_primary",
			ReplicationRole:      "replica_behind",
			Healthy:              false,
			FrontendPrimaryReady: false,
			AckEligibilityKnown:  true,
			AckEligible:          false,
			DurableFrontierKnown: true,
			DurableFrontierLSN:   4240,
			StalePrimaryFenced:   true,
			SupportBundlePath:    "returned-replica-rebuild-summary.txt",
		}, {
			ReplicaID:            "r2",
			KubernetesNode:       "node-b",
			Observed:             true,
			Role:                 "primary",
			Healthy:              true,
			FrontendPrimaryReady: true,
			ReplicationRole:      "primary",
			FrontendAddr:         "192.168.1.184:3260",
			DurableFrontierKnown: true,
			DurableFrontierLSN:   4241,
		}},
	}}
	raw, err := ops.MarshalObservationJSON(cluster)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(productDir, ops.ClusterEvidenceArtifact), raw, 0o644); err != nil {
		t.Fatal(err)
	}
	return dir
}

func fixtureCmdKubectl(outputs map[string]string) func(context.Context, string, ...string) ([]byte, error) {
	return func(_ context.Context, name string, args ...string) ([]byte, error) {
		key := strings.TrimSpace(name + " " + strings.Join(args, " "))
		out, ok := outputs[key]
		if !ok {
			return nil, fmt.Errorf("unexpected command %q", key)
		}
		return []byte(out), nil
	}
}

func TestOpsStatusMissingRequiredArgsReturnsInvalid(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "status", "--volume", "v1"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want %d", code, ops.VolumeStatusExitInvalid)
	}
	if !strings.Contains(stderr.String(), "--volume and --out are required") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsStatusRequiresMasterAndStatusAddr(t *testing.T) {
	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "status", "--volume", "v1", "--out", t.TempDir(), "--status-addr", "127.0.0.1:1"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want %d", code, ops.VolumeStatusExitInvalid)
	}
	if !strings.Contains(stderr.String(), "--master and --status-addr are both required") {
		t.Fatalf("stderr=%s", stderr.String())
	}
}

func TestOpsClusterReadsMasterAPIProductEvents(t *testing.T) {
	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "cluster", "--master-api", masterAddr, "-o", "json"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitOK {
		t.Fatalf("exit=%d stderr=%s stdout=%s", code, stderr.String(), stdout.String())
	}
	var cluster ops.ClusterEvidence
	if err := json.Unmarshal(stdout.Bytes(), &cluster); err != nil {
		t.Fatalf("json: %v\n%s", err, stdout.String())
	}
	if len(cluster.Events) != 1 || cluster.Events[0].Type != ops.EventTypeCSIReattachObserved {
		t.Fatalf("events=%+v", cluster.Events)
	}
	if len(cluster.Volumes) != 1 || cluster.Volumes[0].VolumeID != "v1" || cluster.Volumes[0].PrimaryReplica != "r2" {
		t.Fatalf("volumes=%+v", cluster.Volumes)
	}
	if len(cluster.ManagedVolumes) != 1 || cluster.ManagedVolumes[0].VolumeID != "v1" {
		t.Fatalf("managed_volumes=%+v", cluster.ManagedVolumes)
	}
	if cluster.ManagedVolumes[0].States.Authority != ops.ManagedVolumeAuthorityPrimaryAvailable {
		t.Fatalf("managed volume=%+v", cluster.ManagedVolumes[0])
	}
}

func TestOpsClusterMasterAPIRejectsUnexpectedArgs(t *testing.T) {
	masterAddr, closeMaster := startCmdFakeMaster(t)
	defer closeMaster()

	var stdout, stderr bytes.Buffer
	code := run([]string{"ops", "cluster", "--master-api", masterAddr, "extra"}, &stdout, &stderr)
	if code != ops.VolumeStatusExitInvalid {
		t.Fatalf("exit=%d want invalid stdout=%s stderr=%s", code, stdout.String(), stderr.String())
	}
}

type cmdFakeEvidenceServer struct {
	control.UnimplementedEvidenceServiceServer
}

func (cmdFakeEvidenceServer) QueryVolumeStatus(context.Context, *control.StatusRequest) (*control.StatusResponse, error) {
	return &control.StatusResponse{
		VolumeId:        "v1",
		ReplicaId:       "r1",
		Epoch:           7,
		EndpointVersion: 2,
		Assigned:        true,
		Frontends: []*control.FrontendTarget{
			{Protocol: "iscsi", Addr: "127.0.0.1:3260", Iqn: "iqn.2026-05.io.seaweedfs:v1", Lun: 0},
		},
	}, nil
}

type cmdFakeClusterEvidenceServer struct {
	control.UnimplementedClusterEvidenceServiceServer
}

func (cmdFakeClusterEvidenceServer) GetClusterStatus(context.Context, *control.GetClusterStatusRequest) (*control.ClusterStatusResponse, error) {
	return &control.ClusterStatusResponse{
		SchemaVersion:   ops.ObservationSchemaVersion,
		CapturedAt:      timestamppb.Now(),
		ProductRevision: "test-rev",
		Status:          ops.ObservationStatusOK,
		Volumes: []*control.VolumeEvidence{{
			VolumeId:          "v1",
			ReplicationFactor: 3,
			DesiredReplicas:   3,
			ObservedReplicas:  3,
			Status:            ops.ObservationStatusOK,
			PrimaryReplica:    "r2",
			PrimaryNode:       "node-b",
			PublishTarget:     "192.168.1.184:3260",
			Epoch:             2,
			EndpointVersion:   1,
		}},
		Events: []*control.ClusterEvent{{
			EventId:         "master-1",
			EventTime:       timestamppb.Now(),
			VolumeId:        "v1",
			ReplicaId:       "r2",
			NodeName:        "node-b",
			EventType:       ops.EventTypeCSIReattachObserved,
			Severity:        "info",
			Message:         "CSI staged volume on node",
			ReasonCode:      ops.EventTypeCSIReattachObserved,
			NewValue:        "192.168.1.184:3260",
			Epoch:           2,
			EndpointVersion: 1,
			EvidenceRef:     "csi-node",
		}},
	}, nil
}

func startCmdFakeMaster(t *testing.T) (string, func()) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	srv := grpc.NewServer()
	control.RegisterEvidenceServiceServer(srv, cmdFakeEvidenceServer{})
	control.RegisterClusterEvidenceServiceServer(srv, cmdFakeClusterEvidenceServer{})
	go func() { _ = srv.Serve(ln) }()
	return ln.Addr().String(), func() {
		srv.Stop()
		_ = ln.Close()
	}
}

func writeCmdJSON(t *testing.T, w http.ResponseWriter, v any) {
	t.Helper()
	w.Header().Set("Content-Type", "application/json")
	if err := json.NewEncoder(w).Encode(v); err != nil {
		t.Fatal(err)
	}
}

func cmdStringSliceContains(values []string, want string) bool {
	for _, value := range values {
		if value == want {
			return true
		}
	}
	return false
}
