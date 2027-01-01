package main

import (
	"context"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
)

var newDeploymentClient = launcher.NewInClusterDeploymentClient // a test has a server of its own

// launcherWork returns what a launcher pass brings into line: the Deployments
// that are wanted and those that are there. If one is there that is not wanted,
// the records can be others than those that it was started from. Nobody here
// knows its ports then, and a new volume can get them: its primary would write to
// a replica of the other volume. So the pass starts nothing, and ends only the
// replicas of volumes that this blockmaster has deleted.
func launcherWork(h *master.Host, client *launcher.KubernetesDeploymentClient, namespace string, wanted []launcher.RenderedManifest) ([]launcher.RenderedManifest, []launcher.DeploymentIdentity, error) {
	existing, err := client.ListBlockVolumeDeployments(context.Background(), namespace)
	if err != nil {
		return nil, nil, err
	}
	deleted, unexplained, err := launcher.SortLive(h.Lifecycle().Volumes, namespace, existing, wanted)
	if err != nil {
		return nil, nil, err
	}
	for _, d := range unexplained {
		if volumeID := d.Labels[launcher.LabelVolume]; volumeID == "" || !h.LeaveUnknownVolume(volumeID) {
			h.LeaveReplica(d.Namespace, d.Name, volumeID, d.LayoutID)
		}
	}
	if len(deleted)+len(unexplained) > 0 {
		return nil, deleted, nil
	}
	return wanted, existing, nil
}
