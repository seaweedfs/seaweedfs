package main

import (
	"context"
	"slices"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
)

var newDeploymentClient = launcher.NewInClusterDeploymentClient // a test has a server of its own

// launcherWork returns what a launcher pass brings into line: the Deployments
// that are wanted and those that are there. If a volume that this blockmaster
// knows nothing of has replicas, its records are not the ones that they were
// started from. Nobody here knows their ports then, and a new volume can get them:
// its primary would write to a replica of the other volume. So the pass starts
// nothing, and ends only the replicas of deleted volumes.
func launcherWork(h *master.Host, client *launcher.KubernetesDeploymentClient, namespace string, wanted []launcher.RenderedManifest) ([]launcher.RenderedManifest, []launcher.DeploymentIdentity, error) {
	existing, err := client.ListBlockVolumeDeployments(context.Background(), namespace)
	unknown := false
	for _, d := range existing {
		if volumeID := d.Labels[launcher.LabelVolume]; volumeID != "" && h.LeaveUnknownVolume(volumeID) {
			unknown = true
		}
	}
	if !unknown {
		return wanted, existing, err
	}
	return nil, slices.DeleteFunc(existing, func(d launcher.DeploymentIdentity) bool {
		return !h.VolumeDeleted(d.Labels[launcher.LabelVolume])
	}), err
}
