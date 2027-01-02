package main

import (
	"context"

	"github.com/seaweedfs/seaweed-block/core/host/master"
	"github.com/seaweedfs/seaweed-block/core/launcher"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
)

var newDeploymentClient = launcher.NewInClusterDeploymentClient // a test has a server of its own

// launcherWork returns what a launcher pass brings into line: the Deployments
// that are wanted, those that are there, and those to delete. If one is there
// that is neither wanted nor of a volume in held, the records can be others than those that it was started from. Nobody here
// knows its ports then, and a new volume can get them: its primary would write to
// a replica of the other volume. So the pass starts nothing, and ends only the
// replicas of volumes that this blockmaster has deleted.
func launcherWork(h *master.Host, client *launcher.KubernetesDeploymentClient, namespace string, wanted []launcher.RenderedManifest, held []lifecycle.BlockVolumeWorkloadPlan) (launcher.ReconcileDeploymentsInput, error) {
	work := launcher.ReconcileDeploymentsInput{Namespace: namespace, Client: client}
	existing, err := client.ListBlockVolumeDeployments(context.Background(), namespace)
	if err != nil {
		return work, err
	}
	asPlanned, deletable, unexplained, err := launcher.SortLive(h.Lifecycle().Volumes, namespace, existing, wanted, held)
	if err != nil {
		return work, err
	}
	var lines []string
	for _, d := range unexplained {
		lines = append(lines, h.WhyItStays(d.Namespace, d.Name, d.Labels[launcher.LabelVolume], d.LayoutID))
	}
	h.LogWhatStays(lines)
	work.Existing, work.Delete = existing, deletable
	if len(asPlanned) == len(existing) {
		work.Desired = wanted
	}
	return work, nil
}
