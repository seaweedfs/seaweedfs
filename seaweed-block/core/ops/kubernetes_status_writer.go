package ops

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	SwBlockClusterPlural = "swblockclusters"
	SwBlockVolumePlural  = "swblockvolumes"

	serviceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	serviceAccountCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

// KubernetesStatusClient patches CRD status, emits Kubernetes Events, and
// supports the lifecycle owner's narrowly admitted SwBlockVolume finalizer
// patch. It deliberately has no methods for spec, workload, PVC/PV, Secret,
// StorageClass, or host mutation.
type KubernetesStatusClient struct {
	BaseURL        string
	BearerToken    string
	HTTPClient     *http.Client
	EventComponent string
}

func NewInClusterKubernetesStatusClient() (*KubernetesStatusClient, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	return newKubernetesStatusClient(host, port, serviceAccountTokenPath, serviceAccountCAPath)
}

func newKubernetesStatusClient(host, port, tokenPath, caPath string) (*KubernetesStatusClient, error) {
	if host == "" || port == "" {
		return nil, answer.Present(answer.LocalConfiguration(fmt.Errorf("KUBERNETES_SERVICE_HOST and KUBERNETES_SERVICE_PORT are required for non-dry-run operator status")), answer.Ops)
	}
	token, err := os.ReadFile(tokenPath)
	if err != nil {
		return nil, answer.Present(answer.LocalCredential(fmt.Errorf("read service account token: %w", err)), answer.Ops)
	}
	ca, err := os.ReadFile(caPath)
	if err != nil {
		return nil, answer.Present(answer.LocalCredential(fmt.Errorf("read service account CA: %w", err)), answer.Ops)
	}
	pool, err := answer.CertificatePool(caPath, ca, time.Now())
	if err != nil {
		return nil, answer.Present(fmt.Errorf("service account CA bundle is empty or invalid: %w", err), answer.Ops)
	}
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.TLSClientConfig = &tls.Config{RootCAs: pool}
	return &KubernetesStatusClient{
		BaseURL:     "https://" + netJoinHostPort(host, port),
		BearerToken: strings.TrimSpace(string(token)),
		HTTPClient:  &http.Client{Transport: transport, Timeout: 10 * time.Second},
	}, nil
}

func (c *KubernetesStatusClient) WriteClusterStatus(ctx context.Context, ref OperatorObjectRef, status SwBlockClusterCRDStatus) error {
	return c.patchStatus(ctx, ref.Namespace, SwBlockClusterPlural, ref.Name, status)
}

func (c *KubernetesStatusClient) WriteVolumeStatus(ctx context.Context, ref OperatorObjectRef, status SwBlockVolumeCRDStatus) error {
	return c.patchStatus(ctx, ref.Namespace, SwBlockVolumePlural, ref.Name, status)
}

func (c *KubernetesStatusClient) WriteReplicaEligibilityStatus(ctx context.Context, ref OperatorObjectRef, status SwBlockReplicaEligibilityCRDStatus) error {
	return c.patchStatus(ctx, ref.Namespace, SwBlockReplicaEligibilityPlural, ref.Name, status)
}

func (c *KubernetesStatusClient) WriteReplicaRebuildStatus(ctx context.Context, ref OperatorObjectRef, status SwBlockReplicaRebuildCRDStatus) error {
	return c.patchStatus(ctx, ref.Namespace, SwBlockReplicaRebuildPlural, ref.Name, status)
}

func (c *KubernetesStatusClient) WriteFrontendPublicationStatus(ctx context.Context, ref OperatorObjectRef, status SwBlockFrontendPublicationCRDStatus) error {
	return c.patchStatus(ctx, ref.Namespace, SwBlockFrontendPublicationPlural, ref.Name, status)
}

func (c *KubernetesStatusClient) WriteReplicaFailbackStatus(ctx context.Context, ref OperatorObjectRef, status SwBlockReplicaFailbackCRDStatus) error {
	return c.patchStatus(ctx, ref.Namespace, SwBlockReplicaFailbackPlural, ref.Name, status)
}

func IsKubernetesStatusNotFound(err error) bool {
	return err != nil && strings.Contains(err.Error(), "http 404")
}

func (c *KubernetesStatusClient) ListSwBlockVolumes(ctx context.Context, namespace string) ([]SwBlockVolumeObject, error) {
	if namespace == "" {
		return nil, fmt.Errorf("namespace is required for SwBlockVolume list")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.resourceCollectionURL(namespace, SwBlockVolumePlural), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("list %s failed: http %d %s", SwBlockVolumePlural, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
	}
	var list kubernetesSwBlockVolumeList
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil {
		return nil, fmt.Errorf("decode %s list: %w", SwBlockVolumePlural, err)
	}
	out := make([]SwBlockVolumeObject, 0, len(list.Items))
	for _, item := range list.Items {
		refNamespace := item.Metadata.Namespace
		if refNamespace == "" {
			refNamespace = namespace
		}
		out = append(out, SwBlockVolumeObject{
			Ref: OperatorObjectRef{
				APIVersion: SwBlockVolumeAPIVersion,
				Kind:       SwBlockVolumeKind,
				Namespace:  refNamespace,
				Name:       item.Metadata.Name,
			},
			Finalizers:        append([]string(nil), item.Metadata.Finalizers...),
			DeletionTimestamp: item.Metadata.DeletionTimestamp,
			Spec:              item.Spec,
			Status:            item.Status,
		})
	}
	return out, nil
}

func (c *KubernetesStatusClient) ListSwBlockReplicaEligibilities(ctx context.Context, namespace string) ([]SwBlockReplicaEligibilityObject, error) {
	if namespace == "" {
		return nil, fmt.Errorf("namespace is required for SwBlockReplicaEligibility list")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.resourceCollectionURL(namespace, SwBlockReplicaEligibilityPlural), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("list %s failed: http %d %s", SwBlockReplicaEligibilityPlural, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
	}
	var list kubernetesSwBlockReplicaEligibilityList
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil {
		return nil, fmt.Errorf("decode %s list: %w", SwBlockReplicaEligibilityPlural, err)
	}
	out := make([]SwBlockReplicaEligibilityObject, 0, len(list.Items))
	for _, item := range list.Items {
		refNamespace := item.Metadata.Namespace
		if refNamespace == "" {
			refNamespace = namespace
		}
		out = append(out, SwBlockReplicaEligibilityObject{
			Ref: OperatorObjectRef{
				APIVersion: SwBlockVolumeAPIVersion,
				Kind:       SwBlockReplicaEligibilityKind,
				Namespace:  refNamespace,
				Name:       item.Metadata.Name,
			},
			Spec:   item.Spec,
			Status: item.Status,
		})
	}
	return out, nil
}

func (c *KubernetesStatusClient) ListSwBlockReplicaRebuilds(ctx context.Context, namespace string) ([]SwBlockReplicaRebuildObject, error) {
	if namespace == "" {
		return nil, fmt.Errorf("namespace is required for SwBlockReplicaRebuild list")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.resourceCollectionURL(namespace, SwBlockReplicaRebuildPlural), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("list %s failed: http %d %s", SwBlockReplicaRebuildPlural, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
	}
	var list kubernetesSwBlockReplicaRebuildList
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil {
		return nil, fmt.Errorf("decode %s list: %w", SwBlockReplicaRebuildPlural, err)
	}
	out := make([]SwBlockReplicaRebuildObject, 0, len(list.Items))
	for _, item := range list.Items {
		refNamespace := item.Metadata.Namespace
		if refNamespace == "" {
			refNamespace = namespace
		}
		out = append(out, SwBlockReplicaRebuildObject{
			Ref: OperatorObjectRef{
				APIVersion: SwBlockVolumeAPIVersion,
				Kind:       SwBlockReplicaRebuildKind,
				Namespace:  refNamespace,
				Name:       item.Metadata.Name,
			},
			Spec:   item.Spec,
			Status: item.Status,
		})
	}
	return out, nil
}

func (c *KubernetesStatusClient) ListSwBlockFrontendPublications(ctx context.Context, namespace string) ([]SwBlockFrontendPublicationObject, error) {
	if namespace == "" {
		return nil, fmt.Errorf("namespace is required for SwBlockFrontendPublication list")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.resourceCollectionURL(namespace, SwBlockFrontendPublicationPlural), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("list %s failed: http %d %s", SwBlockFrontendPublicationPlural, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
	}
	var list kubernetesSwBlockFrontendPublicationList
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil {
		return nil, fmt.Errorf("decode %s list: %w", SwBlockFrontendPublicationPlural, err)
	}
	out := make([]SwBlockFrontendPublicationObject, 0, len(list.Items))
	for _, item := range list.Items {
		refNamespace := item.Metadata.Namespace
		if refNamespace == "" {
			refNamespace = namespace
		}
		out = append(out, SwBlockFrontendPublicationObject{
			Ref: OperatorObjectRef{
				APIVersion: SwBlockVolumeAPIVersion,
				Kind:       SwBlockFrontendPublicationKind,
				Namespace:  refNamespace,
				Name:       item.Metadata.Name,
			},
			Spec:   item.Spec,
			Status: item.Status,
		})
	}
	return out, nil
}

func (c *KubernetesStatusClient) ListSwBlockReplicaFailbacks(ctx context.Context, namespace string) ([]SwBlockReplicaFailbackObject, error) {
	if namespace == "" {
		return nil, fmt.Errorf("namespace is required for SwBlockReplicaFailback list")
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.resourceCollectionURL(namespace, SwBlockReplicaFailbackPlural), nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return nil, answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("list %s failed: http %d %s", SwBlockReplicaFailbackPlural, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
	}
	var list kubernetesSwBlockReplicaFailbackList
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&list); err != nil {
		return nil, fmt.Errorf("decode %s list: %w", SwBlockReplicaFailbackPlural, err)
	}
	out := make([]SwBlockReplicaFailbackObject, 0, len(list.Items))
	for _, item := range list.Items {
		refNamespace := item.Metadata.Namespace
		if refNamespace == "" {
			refNamespace = namespace
		}
		out = append(out, SwBlockReplicaFailbackObject{
			Ref: OperatorObjectRef{
				APIVersion: SwBlockVolumeAPIVersion,
				Kind:       SwBlockReplicaFailbackKind,
				Namespace:  refNamespace,
				Name:       item.Metadata.Name,
			},
			Spec:   item.Spec,
			Status: item.Status,
		})
	}
	return out, nil
}

func (c *KubernetesStatusClient) CreateSwBlockReplicaRebuild(ctx context.Context, namespace string, obj SwBlockReplicaRebuildObject) error {
	if namespace == "" || obj.Ref.Name == "" {
		return fmt.Errorf("namespace and name are required for SwBlockReplicaRebuild create")
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": SwBlockVolumeAPIVersion,
		"kind":       SwBlockReplicaRebuildKind,
		"metadata": kubernetesMetadata{
			Name:      obj.Ref.Name,
			Namespace: namespace,
		},
		"spec": obj.Spec,
	})
	if err != nil {
		return fmt.Errorf("marshal SwBlockReplicaRebuild create: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.resourceCollectionURL(namespace, SwBlockReplicaRebuildPlural), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("create %s/%s failed: http %d %s", SwBlockReplicaRebuildPlural, obj.Ref.Name, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
}

func (c *KubernetesStatusClient) CreateSwBlockFrontendPublication(ctx context.Context, namespace string, obj SwBlockFrontendPublicationObject) error {
	if namespace == "" || obj.Ref.Name == "" {
		return fmt.Errorf("namespace and name are required for SwBlockFrontendPublication create")
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": SwBlockVolumeAPIVersion,
		"kind":       SwBlockFrontendPublicationKind,
		"metadata": kubernetesMetadata{
			Name:      obj.Ref.Name,
			Namespace: namespace,
		},
		"spec": obj.Spec,
	})
	if err != nil {
		return fmt.Errorf("marshal SwBlockFrontendPublication create: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.resourceCollectionURL(namespace, SwBlockFrontendPublicationPlural), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("create %s/%s failed: http %d %s", SwBlockFrontendPublicationPlural, obj.Ref.Name, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
}

func (c *KubernetesStatusClient) CreateSwBlockReplicaFailback(ctx context.Context, namespace string, obj SwBlockReplicaFailbackObject) error {
	if namespace == "" || obj.Ref.Name == "" {
		return fmt.Errorf("namespace and name are required for SwBlockReplicaFailback create")
	}
	body, err := json.Marshal(map[string]any{
		"apiVersion": SwBlockVolumeAPIVersion,
		"kind":       SwBlockReplicaFailbackKind,
		"metadata": kubernetesMetadata{
			Name:      obj.Ref.Name,
			Namespace: namespace,
		},
		"spec": obj.Spec,
	})
	if err != nil {
		return fmt.Errorf("marshal SwBlockReplicaFailback create: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.resourceCollectionURL(namespace, SwBlockReplicaFailbackPlural), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("create %s/%s failed: http %d %s", SwBlockReplicaFailbackPlural, obj.Ref.Name, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
}

func (c *KubernetesStatusClient) PatchSwBlockVolumeFinalizers(ctx context.Context, ref OperatorObjectRef, finalizers []string) error {
	if ref.Namespace == "" || ref.Name == "" {
		return fmt.Errorf("namespace and name are required for SwBlockVolume finalizer patch")
	}
	body, err := json.Marshal(map[string]any{"metadata": map[string]any{"finalizers": finalizers}})
	if err != nil {
		return fmt.Errorf("marshal finalizer patch: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.resourceURL(ref.Namespace, SwBlockVolumePlural, ref.Name), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/merge-patch+json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("patch %s/%s finalizers failed: http %d %s", SwBlockVolumePlural, ref.Name, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
}

func (c *KubernetesStatusClient) patchStatus(ctx context.Context, namespace, resource, name string, status any) error {
	if namespace == "" || resource == "" || name == "" {
		return fmt.Errorf("namespace, resource, and name are required for status patch")
	}
	body, err := json.Marshal(map[string]any{"status": status})
	if err != nil {
		return fmt.Errorf("marshal status patch: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, c.statusURL(namespace, resource, name), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/merge-patch+json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("patch %s/%s status failed: http %d %s", resource, name, resp.StatusCode, strings.TrimSpace(string(raw)))), answer.Ops)
}

func (c *KubernetesStatusClient) EmitEvent(ctx context.Context, event OperatorKubernetesEvent) error {
	namespace := event.InvolvedObject.Namespace
	if namespace == "" {
		namespace = "default"
	}
	now := event.ObservedAt
	if now.IsZero() {
		now = time.Now().UTC()
	}
	body := kubernetesCoreEvent{
		APIVersion:     "v1",
		Kind:           "Event",
		Metadata:       kubernetesMetadata{Name: kubernetesEventName(event), Namespace: namespace},
		InvolvedObject: kubernetesObjectReferenceFromOperator(event.InvolvedObject),
		Type:           event.Type,
		Reason:         event.Reason,
		Message:        event.Message,
		Source:         kubernetesEventSource{Component: defaultString(c.EventComponent, "sw-block-operator-status")},
		FirstTimestamp: now.Format(time.RFC3339),
		LastTimestamp:  now.Format(time.RFC3339),
		Count:          1,
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal event: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.eventsURL(namespace), bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Content-Type", "application/json")
	if c.BearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+c.BearerToken)
	}
	client := c.HTTPClient
	if client == nil {
		client = http.DefaultClient
	}
	resp, err := answer.DoForContract(client, req, answer.Unsent, answer.Ops)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusConflict {
		return nil
	}
	rawResp, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return answer.Present(answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("create event %s failed: http %d %s", event.Reason, resp.StatusCode, strings.TrimSpace(string(rawResp)))), answer.Ops)
}

func (c *KubernetesStatusClient) statusURL(namespace, resource, name string) string {
	return c.resourceURL(namespace, resource, name) + "/status"
}

func (c *KubernetesStatusClient) resourcePath(namespace, resource, name string) string {
	return "/apis/block.seaweedfs.com/v1alpha1/namespaces/" +
		pathEscape(namespace) + "/" + pathEscape(resource) + "/" + pathEscape(name)
}

func (c *KubernetesStatusClient) resourceCollectionURL(namespace, resource string) string {
	base := strings.TrimRight(c.BaseURL, "/")
	return base + "/apis/block.seaweedfs.com/v1alpha1/namespaces/" +
		pathEscape(namespace) + "/" + pathEscape(resource)
}

func (c *KubernetesStatusClient) resourceURL(namespace, resource, name string) string {
	return strings.TrimRight(c.BaseURL, "/") + c.resourcePath(namespace, resource, name)
}

func (c *KubernetesStatusClient) eventsURL(namespace string) string {
	base := strings.TrimRight(c.BaseURL, "/")
	return base + "/api/v1/namespaces/" + pathEscape(namespace) + "/events"
}

func kubernetesObjectReferenceFromOperator(ref OperatorObjectRef) kubernetesObjectReference {
	return kubernetesObjectReference{
		APIVersion: ref.APIVersion,
		Kind:       ref.Kind,
		Namespace:  ref.Namespace,
		Name:       ref.Name,
	}
}

func kubernetesEventName(event OperatorKubernetesEvent) string {
	base := kubernetesName(event.InvolvedObject.Name + "-" + event.Type + "-" + event.Reason)
	if base == "unknown-volume" {
		base = "sw-block-event"
	}
	return base
}

func pathEscape(value string) string {
	return url.PathEscape(value)
}

func netJoinHostPort(host, port string) string {
	if strings.Contains(host, ":") && !strings.HasPrefix(host, "[") {
		return "[" + host + "]:" + port
	}
	return host + ":" + port
}

type kubernetesCoreEvent struct {
	APIVersion     string                    `json:"apiVersion"`
	Kind           string                    `json:"kind"`
	Metadata       kubernetesMetadata        `json:"metadata"`
	InvolvedObject kubernetesObjectReference `json:"involvedObject"`
	Type           string                    `json:"type"`
	Reason         string                    `json:"reason"`
	Message        string                    `json:"message"`
	Source         kubernetesEventSource     `json:"source"`
	FirstTimestamp string                    `json:"firstTimestamp"`
	LastTimestamp  string                    `json:"lastTimestamp"`
	Count          int                       `json:"count"`
}

type kubernetesMetadata struct {
	Name              string     `json:"name"`
	Namespace         string     `json:"namespace"`
	Finalizers        []string   `json:"finalizers,omitempty"`
	DeletionTimestamp *time.Time `json:"deletionTimestamp,omitempty"`
}

type kubernetesObjectReference struct {
	APIVersion string `json:"apiVersion,omitempty"`
	Kind       string `json:"kind,omitempty"`
	Namespace  string `json:"namespace,omitempty"`
	Name       string `json:"name,omitempty"`
}

type kubernetesEventSource struct {
	Component string `json:"component"`
}

type kubernetesSwBlockVolumeList struct {
	Items []kubernetesSwBlockVolume `json:"items"`
}

type kubernetesSwBlockVolume struct {
	Metadata kubernetesMetadata     `json:"metadata"`
	Spec     SwBlockVolumeSpec      `json:"spec"`
	Status   SwBlockVolumeCRDStatus `json:"status"`
}

type kubernetesSwBlockReplicaEligibilityList struct {
	Items []kubernetesSwBlockReplicaEligibility `json:"items"`
}

type kubernetesSwBlockReplicaEligibility struct {
	Metadata kubernetesMetadata                 `json:"metadata"`
	Spec     SwBlockReplicaEligibilitySpec      `json:"spec"`
	Status   SwBlockReplicaEligibilityCRDStatus `json:"status"`
}

type kubernetesSwBlockReplicaRebuildList struct {
	Items []kubernetesSwBlockReplicaRebuild `json:"items"`
}

type kubernetesSwBlockReplicaRebuild struct {
	Metadata kubernetesMetadata             `json:"metadata"`
	Spec     SwBlockReplicaRebuildSpec      `json:"spec"`
	Status   SwBlockReplicaRebuildCRDStatus `json:"status"`
}

type kubernetesSwBlockFrontendPublicationList struct {
	Items []kubernetesSwBlockFrontendPublication `json:"items"`
}

type kubernetesSwBlockFrontendPublication struct {
	Metadata kubernetesMetadata                  `json:"metadata"`
	Spec     SwBlockFrontendPublicationSpec      `json:"spec"`
	Status   SwBlockFrontendPublicationCRDStatus `json:"status"`
}

type kubernetesSwBlockReplicaFailbackList struct {
	Items []kubernetesSwBlockReplicaFailback `json:"items"`
}

type kubernetesSwBlockReplicaFailback struct {
	Metadata kubernetesMetadata              `json:"metadata"`
	Spec     SwBlockReplicaFailbackSpec      `json:"spec"`
	Status   SwBlockReplicaFailbackCRDStatus `json:"status"`
}
