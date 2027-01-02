package launcher

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
)

type recordingDeploymentClient struct {
	applied []string
	deleted []string
}

func (c *recordingDeploymentClient) CreateDeployment(_ context.Context, manifest RenderedManifest) error {
	c.applied = append(c.applied, manifest.Name)
	return nil
}

func (c *recordingDeploymentClient) DeleteDeployment(_ context.Context, ref DeploymentIdentity) error {
	c.deleted = append(c.deleted, ref.Namespace+"/"+ref.Name)
	return nil
}

func TestK8sReconciler_CreatesMissingDesiredAndDeletesOnlyOwnedStaleDeployments(t *testing.T) {
	desired := RenderedManifest{
		Name: "sw-blockvolume-pvc-a-r1",
		YAML: []byte(`---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sw-blockvolume-pvc-a-r1
  namespace: default
  labels:
    app: sw-blockvolume
    sw-block.seaweedfs.com/volume: pvc-a
    sw-block.seaweedfs.com/replica: r1
`),
	}
	client := &recordingDeploymentClient{}
	result, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: "default",
		Desired:   []RenderedManifest{desired},
		Delete: []DeploymentIdentity{
			{
				Namespace: "default",
				Name:      "sw-blockvolume-pvc-old-r1",
				Labels: map[string]string{
					LabelApp:     AppBlockVolume,
					LabelVolume:  "pvc-old",
					LabelReplica: "r1",
				},
			},
		},
		Client: client,
	})
	if err != nil {
		t.Fatalf("ReconcileBlockVolumeDeployments: %v", err)
	}
	if !reflect.DeepEqual(client.applied, []string{"sw-blockvolume-pvc-a-r1"}) {
		t.Fatalf("applied=%v", client.applied)
	}
	if !reflect.DeepEqual(client.deleted, []string{"default/sw-blockvolume-pvc-old-r1"}) {
		t.Fatalf("deleted=%v", client.deleted)
	}
	if result.Applied != 1 || result.Deleted != 1 || result.Skipped != 0 {
		t.Fatalf("result=%+v", result)
	}
}

// Who passes a plain list of what is there, and a plan that is empty or lacks one
// of them, has not said that anything may go.
func TestK8sReconciler_DeletesNothingBecauseThePlanLacksIt(t *testing.T) {
	var existing []DeploymentIdentity
	var plan []RenderedManifest
	for _, volume := range []string{"pvc-a", "pvc-b"} {
		name := workloadName(volume, "r1")
		existing = append(existing, DeploymentIdentity{Namespace: "default", Name: name, UID: "u", ResourceVersion: "1",
			Labels: map[string]string{LabelApp: AppBlockVolume, LabelVolume: volume, LabelReplica: "r1"}})
		plan = append(plan, RenderedManifest{Name: name, YAML: []byte("kind: Deployment\nmetadata:\n  name: " + name + "\n  namespace: default\n  labels:\n    app: " + AppBlockVolume +
			"\n    " + LabelVolume + ": " + volume + "\n    " + LabelReplica + ": r1\n")})
	}
	for what, desired := range map[string][]RenderedManifest{"an empty plan": nil, "a plan that lacks pvc-b": plan[:1]} {
		client := &recordingDeploymentClient{}
		if _, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{Namespace: "default", Desired: desired, Existing: existing, Client: client}); err != nil {
			t.Fatal(err)
		}
		if len(client.deleted)+len(client.applied) != 0 {
			t.Errorf("%s: deleted %v, applied %v, want nothing", what, client.deleted, client.applied)
		}
	}
}

func TestK8sReconciler_SkipsExistingDesiredDeployment(t *testing.T) {
	desired := RenderedManifest{
		Name: "sw-blockvolume-pvc-a-r1",
		YAML: []byte(`---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sw-blockvolume-pvc-a-r1
  namespace: default
  labels:
    app: sw-blockvolume
    sw-block.seaweedfs.com/volume: pvc-a
    sw-block.seaweedfs.com/replica: r1
`),
	}
	one := 1
	client := &recordingDeploymentClient{}
	result, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: "default",
		Desired:   []RenderedManifest{desired},
		Existing: []DeploymentIdentity{{
			Namespace: "default",
			Name:      "sw-blockvolume-pvc-a-r1",
			Labels: map[string]string{
				LabelApp:     AppBlockVolume,
				LabelVolume:  "pvc-a",
				LabelReplica: "r1",
			},
			SpecReplicas: &one,
		}},
		Client: client,
	})
	if err != nil {
		t.Fatalf("ReconcileBlockVolumeDeployments: %v", err)
	}
	if len(client.applied) != 0 {
		t.Fatalf("existing deployment should not be reapplied: %v", client.applied)
	}
	if result.Applied != 0 || result.Deleted != 0 || result.Skipped != 1 {
		t.Fatalf("result=%+v", result)
	}
	if got := result.Actions[0].Reason; got != "already-exists" {
		t.Fatalf("reason=%q", got)
	}
}

func TestK8sReconciler_PreservesOperatorScaledZeroReplicaDeployment(t *testing.T) {
	desired := RenderedManifest{
		Name: "sw-blockvolume-pvc-a-r1",
		YAML: []byte(`---
apiVersion: apps/v1
kind: Deployment
metadata:
  name: sw-blockvolume-pvc-a-r1
  namespace: default
  labels:
    app: sw-blockvolume
    sw-block.seaweedfs.com/volume: pvc-a
    sw-block.seaweedfs.com/replica: r1
`),
	}
	zero := 0
	client := &recordingDeploymentClient{}
	result, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: "default",
		Desired:   []RenderedManifest{desired},
		Existing: []DeploymentIdentity{{
			Namespace: "default",
			Name:      "sw-blockvolume-pvc-a-r1",
			Labels: map[string]string{
				LabelApp:     AppBlockVolume,
				LabelVolume:  "pvc-a",
				LabelReplica: "r1",
			},
			SpecReplicas: &zero,
		}},
		Client: client,
	})
	if err != nil {
		t.Fatalf("ReconcileBlockVolumeDeployments: %v", err)
	}
	if len(client.applied) != 0 {
		t.Fatalf("scaled-zero deployment should not be reapplied: %v", client.applied)
	}
	if result.Applied != 0 || result.Deleted != 0 || result.Skipped != 1 {
		t.Fatalf("result=%+v", result)
	}
	if got := result.Actions[0].Reason; got != "preserve-replicas-zero" {
		t.Fatalf("reason=%q", got)
	}
}

func TestK8sReconciler_SkipsUnownedOrAmbiguousDeployments(t *testing.T) {
	client := &recordingDeploymentClient{}
	result, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: "default",
		Delete: []DeploymentIdentity{
			{
				Namespace: "default",
				Name:      "user-app",
				Labels:    map[string]string{"app": "user-app"},
			},
			{
				Namespace: "default",
				Name:      "sw-blockvolume-missing-labels",
				Labels:    map[string]string{LabelApp: AppBlockVolume},
			},
			{
				Namespace: "default",
				Name:      "custom-name",
				Labels: map[string]string{
					LabelApp:     AppBlockVolume,
					LabelVolume:  "pvc-a",
					LabelReplica: "r1",
				},
			},
			{
				Namespace: "other",
				Name:      "sw-blockvolume-pvc-b-r1",
				Labels: map[string]string{
					LabelApp:     AppBlockVolume,
					LabelVolume:  "pvc-b",
					LabelReplica: "r1",
				},
			},
		},
		Client: client,
	})
	if err != nil {
		t.Fatalf("ReconcileBlockVolumeDeployments: %v", err)
	}
	if len(client.deleted) != 0 {
		t.Fatalf("deleted unowned deployments: %v", client.deleted)
	}
	if result.Deleted != 0 || result.Skipped != 4 {
		t.Fatalf("result=%+v", result)
	}
	wantReasons := []string{
		"skip-unmanaged-app",
		"skip-missing-identity-label",
		"skip-name-mismatch",
		"skip-out-of-namespace",
	}
	for i, want := range wantReasons {
		if result.Actions[i].Reason != want {
			t.Fatalf("action[%d] reason=%q want %q actions=%+v", i, result.Actions[i].Reason, want, result.Actions)
		}
	}
}

func TestK8sReconciler_RejectsDesiredManifestWithoutOwnershipLabels(t *testing.T) {
	_, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Desired: []RenderedManifest{{
			Name: "bad",
			YAML: []byte(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: bad
  labels:
    app: sw-blockvolume
`),
		}},
		Client: &recordingDeploymentClient{},
	})
	if err == nil {
		t.Fatal("expected invalid desired manifest error")
	}
}

func TestK8sReconciler_RejectsDesiredManifestOutsideManagedNamespace(t *testing.T) {
	client := &recordingDeploymentClient{}
	_, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: "default",
		Desired: []RenderedManifest{{
			Name: "sw-blockvolume-pvc-a-r1",
			YAML: []byte(`apiVersion: apps/v1
kind: Deployment
metadata:
  name: sw-blockvolume-pvc-a-r1
  namespace: other
  labels:
    app: sw-blockvolume
    sw-block.seaweedfs.com/volume: pvc-a
    sw-block.seaweedfs.com/replica: r1
`),
		}},
		Client: client,
	})
	if err == nil || !strings.Contains(err.Error(), `namespace="other" does not match managed namespace="default"`) {
		t.Fatalf("expected namespace mismatch error, got %v", err)
	}
	if len(client.applied) != 0 {
		t.Fatalf("mismatched namespace manifest should not be applied: %v", client.applied)
	}
}

// The pass stops at another error, and names the Deployments that exist with it.
func TestK8sReconciler_AnotherErrorKeepsWhatExists(t *testing.T) {
	manifest := func(volume string) RenderedManifest {
		name := workloadName(volume, "r1")
		return RenderedManifest{Name: name, YAML: []byte("kind: Deployment\nmetadata:\n  name: " + name + "\n  namespace: default\n  labels:\n    app: " + AppBlockVolume +
			"\n    " + LabelVolume + ": " + volume + "\n    " + LabelReplica + ": r1\n")}
	}
	other := errors.New("no answer")
	old := DeploymentIdentity{Namespace: "default", Name: workloadName("old", "r1"), Labels: map[string]string{LabelApp: AppBlockVolume, LabelVolume: "old", LabelReplica: "r1"}}
	for what, client := range map[string]*failingDeploymentClient{
		"a create": {create: map[string]error{"sw-blockvolume-a-r1": ErrDeploymentExists, "sw-blockvolume-b-r1": other}},
		"a delete": {create: map[string]error{"sw-blockvolume-a-r1": ErrDeploymentExists}, delete: other},
	} {
		_, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{Namespace: "default",
			Desired: []RenderedManifest{manifest("a"), manifest("b")}, Delete: []DeploymentIdentity{old}, Client: client})
		if !errors.Is(err, ErrDeploymentExists) || !errors.Is(err, other) {
			t.Errorf("%s fails: err=%v, want that one and ErrDeploymentExists", what, err)
		}
	}
}

type failingDeploymentClient struct {
	create map[string]error
	delete error
}

func (c *failingDeploymentClient) CreateDeployment(_ context.Context, manifest RenderedManifest) error {
	return c.create[manifest.Name]
}

func (c *failingDeploymentClient) DeleteDeployment(context.Context, DeploymentIdentity) error {
	return c.delete
}
