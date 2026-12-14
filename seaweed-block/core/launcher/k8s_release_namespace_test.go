package launcher

import (
	"testing"

	"gopkg.in/yaml.v3"
)

const releaseNamespace = "sw-block-system"

func releaseConfig() K8sRenderConfig {
	return K8sRenderConfig{Namespace: releaseNamespace, MasterAddr: "m:9333", OwnerReferenceToPVC: true, MasterTLSSecretPrefix: "sw-block-node-tls"}
}

// A PVC in any application namespace gets its generated pod in the release
// namespace, next to the node TLS Secret it mounts: the Secret resolves, and
// no node key is needed in the application namespace.
func TestK8sRendererPlacesAPVCsPodInTheReleaseNamespace(t *testing.T) {
	for _, appNamespace := range []string{"default", "team-b"} {
		plan := sampleWorkloadPlan()
		plan.PVCNamespace = appNamespace
		manifests, err := RenderBlockVolumeDeployments(plan, releaseConfig())
		if err != nil {
			t.Fatal(err)
		}
		for i, m := range manifests {
			var d blockVolumeDeployment
			if err := yaml.Unmarshal(m.YAML, &d); err != nil {
				t.Fatal(err)
			}
			if d.Metadata.Namespace != releaseNamespace {
				t.Fatalf("PVC in %s: %s renders in namespace %q, want the release namespace %q, where its TLS Secret is", appNamespace, m.Name, d.Metadata.Namespace, releaseNamespace)
			}
			secret := ""
			for _, v := range d.Spec.Template.Spec.Volumes {
				if v.Secret != nil {
					secret = v.Secret.SecretName
				}
			}
			if want := "sw-block-node-tls-" + plan.Replicas[i].ServerID; secret != want {
				t.Fatalf("%s mounts Secret %q, want %q", m.Name, secret, want)
			}
			if got := d.Metadata.Annotations[AnnotationPVCNamespace]; got != appNamespace {
				t.Fatalf("%s names PVC namespace %q, want %q", m.Name, got, appNamespace)
			}
		}
	}
}
