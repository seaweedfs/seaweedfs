package launcher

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
	"path/filepath"
	"strings"
	"sync/atomic"
	"time"
)

const defaultFieldManager = "sw-block-launcher"

// defaultServiceAccountRoot is where a pod finds its token and CA file. A
// variable so that a test can point it at a directory of its own.
var defaultServiceAccountRoot = "/var/run/secrets/kubernetes.io/serviceaccount"

// inClusterHTTP is the HTTP client that the in-cluster deployment clients
// share. The launcher takes a deployment client on every pass, and an
// http.Client that is new has to connect to the API server, and leaves its
// connection open for 90 seconds after its last use. A request that fails
// takes the client out, so that the next pass connects anew and reads the CA
// file again.
var inClusterHTTP atomic.Pointer[http.Client]

type KubernetesDeploymentClientConfig struct {
	BaseURL      string
	Token        string
	CAFile       string
	FieldManager string
	HTTPClient   *http.Client
}

type KubernetesDeploymentClient struct {
	baseURL      string
	base         *url.URL // baseURL parsed once; never nil
	token        string
	fieldManager string
	httpClient   *http.Client
	configErr    error
}

func NewKubernetesDeploymentClient(cfg KubernetesDeploymentClientConfig) *KubernetesDeploymentClient {
	if cfg.FieldManager == "" {
		cfg.FieldManager = defaultFieldManager
	}
	var configErr error
	if cfg.HTTPClient == nil {
		transport := http.DefaultTransport.(*http.Transport).Clone()
		if cfg.CAFile != "" {
			caRaw, err := os.ReadFile(cfg.CAFile)
			if err != nil {
				configErr = fmt.Errorf("launcher: read Kubernetes CA file: %w", err)
			} else {
				pool := x509.NewCertPool()
				if !pool.AppendCertsFromPEM(caRaw) {
					configErr = fmt.Errorf("launcher: parse Kubernetes CA file %s", cfg.CAFile)
				} else {
					transport.TLSClientConfig = &tls.Config{
						RootCAs:    pool,
						MinVersion: tls.VersionTLS12,
					}
				}
			}
		}
		cfg.HTTPClient = &http.Client{Transport: transport, Timeout: 10 * time.Second}
	}
	baseURL := strings.TrimRight(cfg.BaseURL, "/")
	// The base URL is parsed here, once. One that does not parse is kept as
	// a configuration error, as a bad CA file is: every call returns it and
	// sends nothing.
	base, err := url.Parse(baseURL)
	if err != nil {
		base = &url.URL{}
		if configErr == nil {
			configErr = fmt.Errorf("launcher: parse Kubernetes base URL: %w", err)
		}
	}
	return &KubernetesDeploymentClient{
		baseURL:      baseURL,
		base:         base,
		token:        cfg.Token,
		fieldManager: cfg.FieldManager,
		httpClient:   cfg.HTTPClient,
		configErr:    configErr,
	}
}

func NewInClusterDeploymentClient() (*KubernetesDeploymentClient, error) {
	host := os.Getenv("KUBERNETES_SERVICE_HOST")
	port := os.Getenv("KUBERNETES_SERVICE_PORT")
	if host == "" || port == "" {
		return nil, fmt.Errorf("launcher: in-cluster Kubernetes service env is not set")
	}
	tokenPath := filepath.Join(defaultServiceAccountRoot, "token")
	tokenRaw, err := os.ReadFile(tokenPath)
	if err != nil {
		return nil, fmt.Errorf("launcher: read service account token: %w", err)
	}
	client := inClusterHTTP.Load()
	if client == nil {
		caPath := filepath.Join(defaultServiceAccountRoot, "ca.crt")
		transport := http.DefaultTransport.(*http.Transport).Clone()
		if caRaw, err := os.ReadFile(caPath); err == nil {
			pool := x509.NewCertPool()
			if !pool.AppendCertsFromPEM(caRaw) {
				return nil, fmt.Errorf("launcher: parse service account ca.crt")
			}
			transport.TLSClientConfig = &tls.Config{
				RootCAs:    pool,
				MinVersion: tls.VersionTLS12,
			}
		}
		client = &http.Client{Transport: transport, Timeout: 10 * time.Second}
		inClusterHTTP.Store(client)
	}
	return NewKubernetesDeploymentClient(KubernetesDeploymentClientConfig{
		BaseURL:    "https://" + net.JoinHostPort(host, port), // brackets for an IPv6 host
		Token:      strings.TrimSpace(string(tokenRaw)),
		HTTPClient: client,
	}), nil
}

func (c *KubernetesDeploymentClient) ListBlockVolumeDeployments(ctx context.Context, namespace string) ([]DeploymentIdentity, error) {
	endpoint := c.apiPath(namespace, "deployments")
	q := endpoint.Query()
	q.Set("labelSelector", LabelApp+"="+AppBlockVolume)
	endpoint.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint.String(), nil)
	if err != nil {
		return nil, err
	}
	var out struct {
		Items []struct {
			Metadata struct {
				Name      string            `json:"name"`
				Namespace string            `json:"namespace"`
				Labels    map[string]string `json:"labels"`
				UID       string            `json:"uid"`
				Version   string            `json:"resourceVersion"`
			} `json:"metadata"`
			Spec workloadSpec `json:"spec"`
		} `json:"items"`
	}
	if err := c.doJSON(req, http.StatusOK, &out); err != nil {
		return nil, err
	}
	identities := make([]DeploymentIdentity, 0, len(out.Items))
	for _, item := range out.Items {
		d := DeploymentIdentity{
			Namespace:       item.Metadata.Namespace,
			Name:            item.Metadata.Name,
			Labels:          item.Metadata.Labels,
			SpecReplicas:    item.Spec.Replicas,
			UID:             item.Metadata.UID,
			ResourceVersion: item.Metadata.Version,
		}
		d.ArgsVolume, d.LayoutID = item.Spec.runs()
		identities = append(identities, d)
	}
	return identities, nil
}

// CreateDeployment makes the Deployment. If one of its name is there, that one
// stays as it is and the error is ErrDeploymentExists.
func (c *KubernetesDeploymentClient) CreateDeployment(ctx context.Context, manifest RenderedManifest) error {
	identity, err := DecodeRenderedDeploymentIdentity(manifest)
	if err != nil {
		return err
	}
	endpoint := c.apiPath(identity.Namespace, "deployments")
	q := endpoint.Query()
	q.Set("fieldManager", c.fieldManager)
	q.Set("fieldValidation", "Strict") // or the API drops a field that it does not know
	endpoint.RawQuery = q.Encode()
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint.String(), bytes.NewReader(manifest.YAML))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/yaml")
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusCreated:
		c.finish(resp)
		return nil
	case http.StatusConflict:
		// A quota that is being changed is a 409 too, with another reason.
		raw, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		var status struct{ Reason string }
		if json.Unmarshal(raw, &status) == nil && status.Reason == "AlreadyExists" {
			c.finish(resp)
			return ErrDeploymentExists
		}
		resp.Body = struct {
			io.Reader
			io.Closer
		}{io.MultiReader(bytes.NewReader(raw), resp.Body), resp.Body}
	}
	return c.responseError(resp)
}

// DeleteDeployment deletes the Deployment only as it was listed: the same one
// (UID), and not changed since (version), as it can run another volume by then.
// Without both, or if the API has others, it is ErrNotTheListed.
func (c *KubernetesDeploymentClient) DeleteDeployment(ctx context.Context, identity DeploymentIdentity) error {
	if identity.UID == "" || identity.ResourceVersion == "" {
		return ErrNotTheListed
	}
	body, err := json.Marshal(map[string]any{"apiVersion": "v1", "kind": "DeleteOptions", "preconditions": map[string]string{"uid": identity.UID, "resourceVersion": identity.ResourceVersion}})
	if err != nil {
		return err
	}
	endpoint := c.apiPath(identity.Namespace, "deployments/"+url.PathEscape(identity.Name))
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, endpoint.String(), bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	switch resp.StatusCode {
	case http.StatusOK, http.StatusAccepted, http.StatusNoContent, http.StatusNotFound:
		c.finish(resp)
		return nil
	case http.StatusConflict:
		c.finish(resp)
		return ErrNotTheListed
	}
	return c.responseError(resp)
}

func (c *KubernetesDeploymentClient) apiPath(namespace, resource string) *url.URL {
	u := *c.base
	u.Path = "/apis/apps/v1/namespaces/" + url.PathEscape(namespace) + "/" + resource
	return &u
}

func (c *KubernetesDeploymentClient) doJSON(req *http.Request, want int, out any) error {
	resp, err := c.send(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != want {
		return c.responseError(resp)
	}
	if err := json.NewDecoder(resp.Body).Decode(out); err != nil {
		resp.Body.Close()
		c.dropSharedClient()
		return fmt.Errorf("launcher: decode Kubernetes response: %w", err)
	}
	c.finish(resp)
	return nil
}

func (c *KubernetesDeploymentClient) send(req *http.Request) (*http.Response, error) {
	if c.configErr != nil {
		return nil, c.configErr
	}
	if c.token != "" {
		req.Header.Set("Authorization", "Bearer "+c.token)
	}
	resp, err := answer.DoHTTP(c.httpClient, req, answer.Unsent)
	if err != nil {
		c.dropSharedClient()
		return nil, fmt.Errorf("launcher: Kubernetes %s %s: %w", req.Method, req.URL.Path, err)
	}
	return resp, nil
}

// finish reads the rest of an accepted answer. The request has succeeded, so
// an answer that stops half-way only takes the shared client out.
func (c *KubernetesDeploymentClient) finish(resp *http.Response) {
	if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		resp.Body.Close()
		c.dropSharedClient()
	}
}

// dropSharedClient takes the shared client out and closes its connections. A
// connection counts as idle only after the body of its response is closed.
func (c *KubernetesDeploymentClient) dropSharedClient() {
	if inClusterHTTP.CompareAndSwap(c.httpClient, nil) {
		c.httpClient.CloseIdleConnections()
	}
}

func (c *KubernetesDeploymentClient) responseError(resp *http.Response) error {
	raw, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil {
		resp.Body.Close()
		c.dropSharedClient()
	}
	body := strings.TrimSpace(string(raw))
	if body == "" {
		body = resp.Status
	}
	return fmt.Errorf("launcher: Kubernetes %s %s: status=%d body=%s", resp.Request.Method, resp.Request.URL.Path, resp.StatusCode, body)
}
