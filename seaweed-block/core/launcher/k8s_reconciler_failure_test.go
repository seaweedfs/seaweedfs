package launcher

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
)

// refusingDeploymentClient refuses the Deployments with some names.
type refusingDeploymentClient struct {
	recordingDeploymentClient
	refused []string
}

func (c *refusingDeploymentClient) ApplyDeployment(ctx context.Context, m RenderedManifest) error {
	if slices.Contains(c.refused, m.Name) {
		return fmt.Errorf("%s refused", m.Name)
	}
	return c.recordingDeploymentClient.ApplyDeployment(ctx, m)
}

func (c *refusingDeploymentClient) DeleteDeployment(ctx context.Context, d DeploymentIdentity) error {
	if slices.Contains(c.refused, d.Name) {
		return fmt.Errorf("%s refused", d.Name)
	}
	return c.recordingDeploymentClient.DeleteDeployment(ctx, d)
}

// A Deployment that Kubernetes refuses to create or to delete is reported, and
// the ones after it are still created and deleted. pvc-a has r3 in the place of
// r2, and r3 is refused: r2 stays, or the volume would have neither.
func TestK8sReconciler_ARefusedDeploymentStopsNoOther(t *testing.T) {
	deployment := func(volume, replica string) DeploymentIdentity {
		return DeploymentIdentity{
			Namespace: "default",
			Name:      workloadName(volume, replica),
			Labels:    map[string]string{LabelApp: AppBlockVolume, LabelVolume: volume, LabelReplica: replica},
		}
	}
	manifests := func(volume string, replicas ...string) []RenderedManifest {
		plan := sampleWorkloadPlan()
		plan.VolumeID, plan.Replicas = volume, plan.Replicas[:len(replicas)]
		for i, replica := range replicas {
			plan.Replicas[i].ReplicaID = replica
		}
		out, err := RenderBlockVolumeDeployments(plan, K8sRenderConfig{Namespace: "default", MasterAddr: "m:9333"})
		if err != nil {
			t.Fatal(err)
		}
		return out
	}
	refused := []string{"sw-blockvolume-pvc-a-r3", "sw-blockvolume-gone-1-r1"}
	client := &refusingDeploymentClient{refused: refused}
	result, err := ReconcileBlockVolumeDeployments(context.Background(), ReconcileDeploymentsInput{
		Namespace: "default",
		Desired:   append(manifests("pvc-a", "r1", "r3"), manifests("pvc-b", "r1")...),
		Existing:  []DeploymentIdentity{deployment("gone-1", "r1"), deployment("gone-2", "r1"), deployment("pvc-a", "r1"), deployment("pvc-a", "r2")},
		Client:    client,
	})
	if want := []string{"sw-blockvolume-pvc-b-r1"}; !reflect.DeepEqual(client.applied, want) {
		t.Errorf("applied %v, want %v", client.applied, want)
	}
	if want := []string{"default/sw-blockvolume-gone-2-r1"}; !reflect.DeepEqual(client.deleted, want) {
		t.Errorf("deleted %v, want %v", client.deleted, want)
	}
	if result.Applied != 1 || result.Deleted != 1 {
		t.Errorf("counted %d applied and %d deleted, want 1 and 1", result.Applied, result.Deleted)
	}
	for _, name := range refused {
		if err == nil || !strings.Contains(err.Error(), name+" refused") {
			t.Errorf("the error is %v, without %s", err, name)
		}
	}
}
