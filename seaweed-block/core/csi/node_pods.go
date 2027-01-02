package csi

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// InClusterNodePods is NodePods by the Kubernetes API, as the plugin's service
// account.
type InClusterNodePods struct {
	client *http.Client
	host   string
	node   string
	token  func() (string, error) // read for each request: kubelet renews it
}

func NewInClusterNodePods(node string) (*InClusterNodePods, error) {
	client, host, _, err := newInClusterKubernetesClient()
	if err != nil {
		return nil, err
	}
	return &InClusterNodePods{client: client, host: host, node: node, token: func() (string, error) {
		b, err := os.ReadFile(serviceAccountTokenPath)
		return strings.TrimSpace(string(b)), err
	}}, nil
}

func (p *InClusterNodePods) List(ctx context.Context) ([]NodePod, error) {
	var list struct {
		Items []struct {
			Metadata struct {
				Name              string  `json:"name"`
				Namespace         string  `json:"namespace"`
				UID               string  `json:"uid"`
				DeletionTimestamp *string `json:"deletionTimestamp"`
				OwnerReferences   []struct {
					Kind       string `json:"kind"`
					Controller bool   `json:"controller"`
				} `json:"ownerReferences"`
			} `json:"metadata"`
			Spec struct {
				RestartPolicy string `json:"restartPolicy"`
			} `json:"spec"`
		} `json:"items"`
	}
	if err := p.do(ctx, http.MethodGet, "/api/v1/pods?fieldSelector="+url.QueryEscape("spec.nodeName="+p.node), nil, &list); err != nil {
		return nil, err
	}
	pods := make([]NodePod, 0, len(list.Items))
	for _, item := range list.Items {
		m := item.Metadata
		pod := NodePod{Namespace: m.Namespace, Name: m.Name, UID: m.UID, Ending: m.DeletionTimestamp != nil}
		for _, owner := range m.OwnerReferences {
			pod.Replaced = pod.Replaced || owner.Controller && owner.Kind != "Node" && item.Spec.RestartPolicy == "Always"
		}
		pods = append(pods, pod)
	}
	return pods, nil
}

// Delete asks for the pod's normal end, with its grace period. The
// precondition keeps a new pod of the same name.
func (p *InClusterNodePods) Delete(ctx context.Context, pod NodePod) error {
	options, err := json.Marshal(map[string]any{
		"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": pod.UID},
	})
	if err != nil {
		return err
	}
	return p.do(ctx, http.MethodDelete, "/api/v1/namespaces/"+url.PathEscape(pod.Namespace)+"/pods/"+url.PathEscape(pod.Name), options, nil)
}

func (p *InClusterNodePods) do(ctx context.Context, method, path string, body []byte, out any) error {
	token, err := p.token()
	if err != nil {
		return fmt.Errorf("read service account token: %w", err)
	}
	req, err := http.NewRequestWithContext(ctx, method, p.host+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := answer.DoHTTP(p.client, req, answer.Unsent)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch {
	case method == http.MethodDelete && (resp.StatusCode == http.StatusNotFound || resp.StatusCode == http.StatusConflict):
		return nil // gone, or another pod has the name
	case resp.StatusCode/100 != 2:
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("kubernetes api status %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	case out == nil:
		return nil
	}
	return json.NewDecoder(resp.Body).Decode(out)
}
