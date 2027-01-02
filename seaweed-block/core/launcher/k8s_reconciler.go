package launcher

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"gopkg.in/yaml.v3"
)

const (
	LabelApp       = "app"
	AppBlockVolume = "sw-blockvolume"
	LabelVolume    = "sw-block.seaweedfs.com/volume"
	LabelReplica   = "sw-block.seaweedfs.com/replica"
)

type DeploymentIdentity struct {
	Namespace    string
	Name         string
	Labels       map[string]string
	SpecReplicas *int
	// Of a listed one: which object it is, and in which state it was listed.
	UID             string
	ResourceVersion string
	ArgsVolume      string // what its args name (workloadSpec.runs)
	LayoutID        string
}

// ErrNotTheListed: the Deployment was not deleted, as it cannot be shown to be
// as it was listed. That is normal now and then: each change of its status is a
// change too. The next pass looks again.
var ErrNotTheListed = errors.New("launcher: not the Deployment that was listed")

// ErrDeploymentExists: the Deployment was not made, as there is one of its name.
var ErrDeploymentExists = errors.New("launcher: a Deployment of this name exists that was not in the list")

type DeploymentClient interface {
	CreateDeployment(context.Context, RenderedManifest) error
	DeleteDeployment(context.Context, DeploymentIdentity) error
}

type ReconcileDeploymentsInput struct {
	Namespace string
	Desired   []RenderedManifest
	Existing  []DeploymentIdentity // what is there: it is not made again, and nothing more
	Delete    []DeploymentIdentity // the only ones that are deleted (SortLive finds them)
	Client    DeploymentClient
}

type ReconcileDeploymentsResult struct {
	Applied int
	Deleted int
	Skipped int
	Actions []ReconcileDeploymentAction
}

type ReconcileDeploymentAction struct {
	Action    string
	Namespace string
	Name      string
	Reason    string
}

// ReconcileBlockVolumeDeployments creates desired generated blockvolume
// Deployments that do not exist, and deletes the ones in Delete that are clearly
// owned by the Seaweed Block launcher identity contract. One that exists and is
// not desired stays: that is no reason to delete it. One that is there by the
// time of the create stays as it is too. The rest of the pass is done then, and
// the error names it: the next list has it, or its labels are not ours.
func ReconcileBlockVolumeDeployments(ctx context.Context, in ReconcileDeploymentsInput) (ReconcileDeploymentsResult, error) {
	if in.Client == nil {
		return ReconcileDeploymentsResult{}, fmt.Errorf("launcher: deployment client is required")
	}
	var result ReconcileDeploymentsResult
	var exist []error
	existingByKey := make(map[string]DeploymentIdentity, len(in.Existing))
	for _, existing := range in.Existing {
		existingByKey[deploymentKey(existing)] = existing
	}
	for _, manifest := range in.Desired {
		identity, err := DecodeRenderedDeploymentIdentity(manifest)
		if err != nil {
			return result, err
		}
		if err := validateManagedDeployment(identity); err != nil {
			return result, fmt.Errorf("launcher: desired manifest %s: %w", manifest.Name, err)
		}
		if in.Namespace != "" && identity.Namespace != in.Namespace {
			return result, fmt.Errorf(
				"launcher: desired manifest %s namespace=%q does not match managed namespace=%q",
				manifest.Name, identity.Namespace, in.Namespace,
			)
		}
		if existing, ok := existingByKey[deploymentKey(identity)]; ok {
			reason := "already-exists"
			if existing.SpecReplicas != nil && *existing.SpecReplicas == 0 {
				reason = "preserve-replicas-zero"
			}
			result.Skipped++
			result.Actions = append(result.Actions, ReconcileDeploymentAction{
				Action:    "skip",
				Namespace: identity.Namespace,
				Name:      identity.Name,
				Reason:    reason,
			})
			continue
		}
		if err := in.Client.CreateDeployment(ctx, manifest); errors.Is(err, ErrDeploymentExists) {
			result.Skipped++
			exist = append(exist, fmt.Errorf("launcher: create %s: %w", manifest.Name, err))
			continue
		} else if err != nil {
			return result, errors.Join(append(exist, fmt.Errorf("launcher: create %s: %w", manifest.Name, err))...)
		}
		result.Applied++
		result.Actions = append(result.Actions, ReconcileDeploymentAction{
			Action:    "apply",
			Namespace: identity.Namespace,
			Name:      identity.Name,
			Reason:    "desired",
		})
	}

	for _, existing := range in.Delete {
		reason := skipDeleteReason(in.Namespace, existing)
		if reason != "" {
			result.Skipped++
			result.Actions = append(result.Actions, ReconcileDeploymentAction{
				Action:    "skip",
				Namespace: existing.Namespace,
				Name:      existing.Name,
				Reason:    reason,
			})
			continue
		}
		if err := in.Client.DeleteDeployment(ctx, existing); errors.Is(err, ErrNotTheListed) {
			result.Skipped++
			continue
		} else if err != nil {
			return result, errors.Join(append(exist, fmt.Errorf("launcher: delete %s/%s: %w", existing.Namespace, existing.Name, err))...)
		}
		result.Deleted++
		result.Actions = append(result.Actions, ReconcileDeploymentAction{
			Action:    "delete",
			Namespace: existing.Namespace,
			Name:      existing.Name,
			Reason:    "stale-owned",
		})
	}
	return result, errors.Join(exist...)
}

// SortLive sorts the live Deployments of namespace: those that are as planned,
// those that may be deleted, and those that are not explained and stay. live must
// be all of them and planned the whole plan: a manifest of another namespace is
// an error, as what runs there was not listed.
//
// As planned is one with the planned layout id in its args. One may be
// deleted only if this process has deleted the volume that it runs
// (lifecycle.FileStore.WasDeleted). That the plan lacks it is no reason: the
// records can be lost, older or incomplete.
func SortLive(volumes *lifecycle.FileStore, namespace string, live []DeploymentIdentity, plan []RenderedManifest) (asPlanned, deletable, unexplained []DeploymentIdentity, err error) {
	inUse := map[lifecycle.VolumeIdentity]bool{}
	plannedID := map[string]string{}
	for _, manifest := range plan {
		d, err := DecodeRenderedDeploymentIdentity(manifest)
		if err != nil {
			return nil, nil, nil, err
		}
		if d.Namespace != namespace {
			return nil, nil, nil, fmt.Errorf("launcher: manifest %s is for namespace %q, and the launcher has %q only", manifest.Name, d.Namespace, namespace)
		}
		plannedID[deploymentKey(d)] = d.LayoutID
		// A volume can be deleted after the plan was made: this pass may
		// still make its Deployment, and the next one has to delete it.
		inUse[lifecycle.VolumeIdentity{VolumeID: d.Labels[LabelVolume], LayoutID: d.LayoutID}] = true
	}
	for _, d := range live {
		runs := lifecycle.VolumeIdentity{VolumeID: d.Labels[LabelVolume], LayoutID: d.LayoutID}
		inUse[runs] = true
		clear := skipDeleteReason("", d) == "" && d.ArgsVolume == runs.VolumeID
		id, isPlanned := plannedID[deploymentKey(d)]
		switch {
		case clear && isPlanned && id == d.LayoutID:
			asPlanned = append(asPlanned, d)
		case clear && volumes.WasDeleted(runs):
			deletable = append(deletable, d)
		default:
			unexplained = append(unexplained, d)
		}
	}
	volumes.ForgetDeleted(inUse)
	return asPlanned, deletable, unexplained, nil
}

func skipDeleteReason(managedNamespace string, identity DeploymentIdentity) string {
	if managedNamespace != "" && identity.Namespace != managedNamespace {
		return "skip-out-of-namespace"
	}
	if identity.Labels[LabelApp] != AppBlockVolume {
		return "skip-unmanaged-app"
	}
	if identity.Labels[LabelVolume] == "" || identity.Labels[LabelReplica] == "" {
		return "skip-missing-identity-label"
	}
	if identity.Name != workloadName(identity.Labels[LabelVolume], identity.Labels[LabelReplica]) {
		return "skip-name-mismatch"
	}
	return ""
}

func validateManagedDeployment(identity DeploymentIdentity) error {
	if identity.Name == "" {
		return fmt.Errorf("missing deployment name")
	}
	if identity.Labels[LabelApp] != AppBlockVolume {
		return fmt.Errorf("missing %s=%s", LabelApp, AppBlockVolume)
	}
	if identity.Labels[LabelVolume] == "" {
		return fmt.Errorf("missing %s label", LabelVolume)
	}
	if identity.Labels[LabelReplica] == "" {
		return fmt.Errorf("missing %s label", LabelReplica)
	}
	if identity.Name != workloadName(identity.Labels[LabelVolume], identity.Labels[LabelReplica]) {
		return fmt.Errorf("deployment name %q does not match generated identity", identity.Name)
	}
	return nil
}

func deploymentKey(identity DeploymentIdentity) string {
	return identity.Namespace + "/" + identity.Name
}

func DecodeRenderedDeploymentIdentity(manifest RenderedManifest) (DeploymentIdentity, error) {
	var doc struct {
		Kind     string `yaml:"kind"`
		Metadata struct {
			Name      string            `yaml:"name"`
			Namespace string            `yaml:"namespace"`
			Labels    map[string]string `yaml:"labels"`
		} `yaml:"metadata"`
		Spec workloadSpec `yaml:"spec"`
	}
	if err := yaml.Unmarshal(manifest.YAML, &doc); err != nil {
		return DeploymentIdentity{}, fmt.Errorf("launcher: parse manifest %s: %w", manifest.Name, err)
	}
	if doc.Kind != "Deployment" {
		return DeploymentIdentity{}, fmt.Errorf("launcher: manifest %s kind=%q, expected Deployment", manifest.Name, doc.Kind)
	}
	if doc.Metadata.Name == "" {
		doc.Metadata.Name = manifest.Name
	}
	d := DeploymentIdentity{
		Namespace: doc.Metadata.Namespace,
		Name:      doc.Metadata.Name,
		Labels:    doc.Metadata.Labels,
	}
	d.ArgsVolume, d.LayoutID = doc.Spec.runs()
	return d, nil
}

// workloadSpec is the part of a Deployment's spec that is looked at, in JSON
// from the API and in YAML from the renderer.
type workloadSpec struct {
	Replicas *int
	Template struct {
		Spec struct {
			Containers []struct {
				Name          string
				Command, Args []string
			}
		}
	}
}

// The container of a volume, as each release from 1.0.0 on has rendered it.
const (
	volumeContainer = "blockvolume"
	volumeProgram   = "/usr/local/bin/blockvolume"
)

// runs returns the volume and the layout id in the args of the volume's own
// container, as the renderer writes them: --name=value, each once. Without a
// layout id that is empty. If the args are not clear, or not which container is
// the volume's, both are.
func (s workloadSpec) runs() (volume, layoutID string) {
	values, own := map[string][]string{}, 0
	for _, c := range s.Template.Spec.Containers {
		named, program := c.Name == volumeContainer, slices.Equal(c.Command, []string{volumeProgram})
		if !named && !program {
			continue // another program's: its args say nothing about the volume
		}
		if own++; own > 1 || !named || !program {
			return "", ""
		}
		for _, arg := range c.Args {
			flag, value, _ := strings.Cut(arg, "=")
			name := strings.TrimLeft(flag, "-")
			values[name] = append(values[name], value)
		}
	}
	volumes, ids := values["volume-id"], values["layout-id"]
	if len(volumes) != 1 || len(ids) > 1 {
		return "", ""
	}
	for _, id := range ids {
		if _, err := layout.ParseVolumeID(id); err != nil {
			return "", ""
		}
		layoutID = id
	}
	return volumes[0], layoutID
}
