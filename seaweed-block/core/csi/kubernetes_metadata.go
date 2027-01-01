package csi

import (
	"bytes"
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"io"
	"net"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	blockops "github.com/seaweedfs/seaweed-block/core/ops"
)

const (
	serviceAccountTokenPath = "/var/run/secrets/kubernetes.io/serviceaccount/token"
	serviceAccountCAPath    = "/var/run/secrets/kubernetes.io/serviceaccount/ca.crt"
)

type InClusterPVCMetadataResolver struct {
	client *http.Client
	host   string
	token  string
}

type InClusterSwBlockVolumeRegistrar struct {
	client    *http.Client
	host      string
	token     string
	namespace string
}

// InClusterVolumeAttachments reads the VolumeAttachments of the cluster.
type InClusterVolumeAttachments struct {
	client *http.Client
	host   string
	token  string
}

func NewInClusterVolumeAttachments() (*InClusterVolumeAttachments, error) {
	client, host, token, err := newInClusterKubernetesClient()
	if err != nil {
		return nil, err
	}
	return &InClusterVolumeAttachments{client: client, host: host, token: token}, nil
}

// OtherAttachment implements VolumeAttachments. It compares with the node that
// is being published to, not with the one on record: should the node IDs of the
// driver not be the node names of Kubernetes, every attachment is another one.
func (a *InClusterVolumeAttachments) OtherAttachment(ctx context.Context, volumeID, nodeID string) (string, error) {
	var attachments struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				Attacher string `json:"attacher"`
				NodeName string `json:"nodeName"`
				Source   struct {
					PersistentVolumeName string `json:"persistentVolumeName"`
				} `json:"source"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := a.list(ctx, "/apis/storage.k8s.io/v1/volumeattachments", "VolumeAttachmentList", &attachments); err != nil {
		return "", err
	}
	var volumes struct {
		Items []struct {
			Metadata struct {
				Name string `json:"name"`
			} `json:"metadata"`
			Spec struct {
				CSI struct {
					VolumeHandle string `json:"volumeHandle"`
				} `json:"csi"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := a.list(ctx, "/api/v1/persistentvolumes", "PersistentVolumeList", &volumes); err != nil {
		return "", err
	}
	handle := make(map[string]string, len(volumes.Items))
	for _, pv := range volumes.Items {
		handle[pv.Metadata.Name] = pv.Spec.CSI.VolumeHandle
	}
	for _, va := range attachments.Items {
		if va.Spec.Attacher != DriverName || va.Spec.NodeName == nodeID {
			continue
		}
		// One whose PV is not known may be one of this volume.
		if h := handle[va.Spec.Source.PersistentVolumeName]; h == volumeID || h == "" {
			return va.Metadata.Name, nil
		}
	}
	return "", nil
}

// list reads all objects at path. An answer that is no such list is an error,
// never an empty list.
func (a *InClusterVolumeAttachments) list(ctx context.Context, path, kind string, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, a.host+path, nil)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+a.token)
	resp, err := answer.DoHTTP(a.client, req, answer.Unsent)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("kubernetes api: GET %s: status %d: %.200s", path, resp.StatusCode, body)
	}
	var is struct {
		Kind string `json:"kind"`
	}
	if err := json.Unmarshal(body, &is); err != nil {
		return err
	}
	if is.Kind != kind {
		return fmt.Errorf("kubernetes api: GET %s answered a %q, not a %s", path, is.Kind, kind)
	}
	return json.Unmarshal(body, out)
}

func NewInClusterPVCMetadataResolver() (*InClusterPVCMetadataResolver, error) {
	client, host, token, err := newInClusterKubernetesClient()
	if err != nil {
		return nil, err
	}
	return &InClusterPVCMetadataResolver{client: client, host: host, token: token}, nil
}

func NewInClusterSwBlockVolumeRegistrar(namespace string) (*InClusterSwBlockVolumeRegistrar, error) {
	namespace = strings.TrimSpace(namespace)
	if namespace == "" {
		return nil, fmt.Errorf("SwBlockVolume namespace is required")
	}
	client, host, token, err := newInClusterKubernetesClient()
	if err != nil {
		return nil, err
	}
	return &InClusterSwBlockVolumeRegistrar{client: client, host: host, token: token, namespace: namespace}, nil
}

func newInClusterKubernetesClient() (*http.Client, string, string, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, "", "", fmt.Errorf("KUBERNETES_SERVICE_HOST/PORT are not set")
	}
	tokenBytes, err := os.ReadFile(serviceAccountTokenPath)
	if err != nil {
		return nil, "", "", fmt.Errorf("read service account token: %w", err)
	}
	caBytes, err := os.ReadFile(serviceAccountCAPath)
	if err != nil {
		return nil, "", "", fmt.Errorf("read service account ca: %w", err)
	}
	roots := x509.NewCertPool()
	if !roots.AppendCertsFromPEM(caBytes) {
		return nil, "", "", fmt.Errorf("parse service account ca")
	}
	client := &http.Client{
		Timeout: 10 * time.Second,
		Transport: currentToken{serviceAccountTokenPath, &http.Transport{TLSClientConfig: &tls.Config{
			RootCAs:    roots,
			MinVersion: tls.VersionTLS12,
		}}},
	}
	return client, "https://" + net.JoinHostPort(host, port), strings.TrimSpace(string(tokenBytes)), nil
}

// currentToken sends the token that the file has now: Kubernetes replaces it
// before it expires. If the file cannot be read, the request keeps its own.
type currentToken struct {
	path string
	next http.RoundTripper
}

func (c currentToken) RoundTrip(req *http.Request) (*http.Response, error) {
	if b, err := os.ReadFile(c.path); err == nil && len(bytes.TrimSpace(b)) > 0 {
		req = req.Clone(req.Context())
		req.Header.Set("Authorization", "Bearer "+string(bytes.TrimSpace(b)))
	}
	return c.next.RoundTrip(req)
}

func (r *InClusterPVCMetadataResolver) ResolvePVCUID(ctx context.Context, name, namespace string) (string, error) {
	if r == nil || r.client == nil {
		return "", fmt.Errorf("resolver not configured")
	}
	if name == "" || namespace == "" {
		return "", fmt.Errorf("pvc name and namespace are required")
	}
	endpoint := r.host + "/api/v1/namespaces/" + url.PathEscape(namespace) + "/persistentvolumeclaims/" + url.PathEscape(name)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return "", err
	}
	req.Header.Set("Authorization", "Bearer "+r.token)
	resp, err := answer.DoHTTP(r.client, req, answer.Unsent)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return "", fmt.Errorf("kubernetes api status %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}
	var out struct {
		Metadata struct {
			UID string `json:"uid"`
		} `json:"metadata"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&out); err != nil {
		return "", err
	}
	if out.Metadata.UID == "" {
		return "", fmt.Errorf("kubernetes api response missing metadata.uid")
	}
	return out.Metadata.UID, nil
}

func (r *InClusterSwBlockVolumeRegistrar) EnsureVolumeObject(ctx context.Context, spec VolumeSpec) error {
	if r == nil || r.client == nil {
		return fmt.Errorf("registrar not configured")
	}
	name := blockops.SwBlockVolumeObjectName(blockops.ManagedVolumeOperatorStatus{
		VolumeID: spec.VolumeID,
		PVCName:  spec.PVCName,
	})
	body := swBlockVolumeObject{
		APIVersion: blockops.SwBlockVolumeAPIVersion,
		Kind:       blockops.SwBlockVolumeKind,
		Metadata: swBlockVolumeMetadata{
			Name:      name,
			Namespace: r.namespace,
		},
		Spec: swBlockVolumeSpec{
			PVCName:      spec.PVCName,
			StorageClass: spec.StorageClass,
		},
	}
	raw, err := json.Marshal(body)
	if err != nil {
		return fmt.Errorf("marshal SwBlockVolume: %w", err)
	}
	endpoint := r.host + "/apis/block.seaweedfs.com/v1alpha1/namespaces/" + url.PathEscape(r.namespace) + "/swblockvolumes"
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	r.setJSONHeaders(req)
	resp, err := answer.DoHTTP(r.client, req, answer.Unsent)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	if resp.StatusCode == http.StatusConflict {
		return r.patchVolumeSpec(ctx, name, body.Spec)
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("create SwBlockVolume %s/%s failed: http %d %s", r.namespace, name, resp.StatusCode, strings.TrimSpace(string(respBody)))
}

func (r *InClusterSwBlockVolumeRegistrar) patchVolumeSpec(ctx context.Context, name string, spec swBlockVolumeSpec) error {
	raw, err := json.Marshal(map[string]any{"spec": spec})
	if err != nil {
		return fmt.Errorf("marshal SwBlockVolume spec patch: %w", err)
	}
	endpoint := r.host + "/apis/block.seaweedfs.com/v1alpha1/namespaces/" + url.PathEscape(r.namespace) + "/swblockvolumes/" + url.PathEscape(name)
	req, err := http.NewRequestWithContext(ctx, http.MethodPatch, endpoint, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	r.setJSONHeaders(req)
	req.Header.Set("Content-Type", "application/merge-patch+json")
	resp, err := answer.DoHTTP(r.client, req, answer.Unsent)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		return nil
	}
	respBody, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
	return fmt.Errorf("patch SwBlockVolume %s/%s spec failed: http %d %s", r.namespace, name, resp.StatusCode, strings.TrimSpace(string(respBody)))
}

func (r *InClusterSwBlockVolumeRegistrar) setJSONHeaders(req *http.Request) {
	req.Header.Set("Accept", "application/json")
	if req.Header.Get("Content-Type") == "" {
		req.Header.Set("Content-Type", "application/json")
	}
	if r.token != "" {
		req.Header.Set("Authorization", "Bearer "+r.token)
	}
}

type swBlockVolumeObject struct {
	APIVersion string                `json:"apiVersion"`
	Kind       string                `json:"kind"`
	Metadata   swBlockVolumeMetadata `json:"metadata"`
	Spec       swBlockVolumeSpec     `json:"spec"`
}

type swBlockVolumeMetadata struct {
	Name      string `json:"name"`
	Namespace string `json:"namespace"`
}

type swBlockVolumeSpec struct {
	PVCName      string `json:"pvcName,omitempty"`
	StorageClass string `json:"storageClass,omitempty"`
}
