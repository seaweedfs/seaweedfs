package seaweedfs

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"sort"
	"strings"
	"time"
)

type s3TableBucket struct {
	ARN            string    `json:"arn"`
	Name           string    `json:"name"`
	OwnerAccountID string    `json:"ownerAccountId"`
	CreatedAt      time.Time `json:"createdAt"`
	Format         string    `json:"format"`
	Tags           map[string]string
}

type s3TableNamespace struct {
	Namespace      []string          `json:"namespace"`
	CreatedAt      time.Time         `json:"createdAt"`
	OwnerAccountID string            `json:"ownerAccountId"`
	Properties     map[string]string `json:"properties"`
}

type s3Table struct {
	Name             string          `json:"name"`
	TableARN         string          `json:"tableARN"`
	Namespace        []string        `json:"namespace"`
	Format           string          `json:"format"`
	CreatedAt        time.Time       `json:"createdAt"`
	ModifiedAt       time.Time       `json:"modifiedAt"`
	OwnerAccountID   string          `json:"ownerAccountId"`
	MetadataLocation string          `json:"metadataLocation"`
	VersionToken     string          `json:"versionToken"`
	Metadata         json.RawMessage `json:"metadata"`
	Tags             map[string]string
}

func (c *iamClient) S3TablesRequest(ctx context.Context, method, requestPath string, query url.Values, body, out any) error {
	bodyString := ""
	contentType := ""
	if body != nil {
		encoded, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("encode S3 Tables request: %w", err)
		}
		bodyString = string(encoded)
		contentType = "application/json"
	}
	requestURL := c.endpoint + requestPath
	if len(query) > 0 {
		requestURL += "?" + query.Encode()
	}
	response, err := c.doSignedRequest(ctx, "s3tables", method, requestURL, contentType, bodyString, nil)
	if err != nil {
		return err
	}
	if out != nil && len(response) > 0 {
		if err := json.Unmarshal(response, out); err != nil {
			return fmt.Errorf("decode S3 Tables response: %w", err)
		}
	}
	return nil
}

func (c *iamClient) CreateS3TableBucket(ctx context.Context, name, format string, tags map[string]string) (string, error) {
	request := struct {
		Name   string            `json:"name"`
		Format string            `json:"format,omitempty"`
		Tags   map[string]string `json:"tags,omitempty"`
	}{Name: name, Format: format, Tags: tags}
	var response struct {
		ARN string `json:"arn"`
	}
	err := c.S3TablesRequest(ctx, http.MethodPut, "/buckets", nil, request, &response)
	if err != nil {
		return "", fmt.Errorf("create S3 table bucket: %w", err)
	}
	return response.ARN, nil
}

func (c *iamClient) GetS3TableBucket(ctx context.Context, arn string) (s3TableBucket, error) {
	var response s3TableBucket
	if err := c.S3TablesRequest(ctx, http.MethodGet, "/buckets/"+url.PathEscape(arn), nil, nil, &response); err != nil {
		return s3TableBucket{}, fmt.Errorf("get S3 table bucket: %w", err)
	}
	tags, err := c.GetS3TableTags(ctx, arn)
	if err != nil {
		return s3TableBucket{}, err
	}
	response.Tags = tags
	return response, nil
}

func (c *iamClient) DeleteS3TableBucket(ctx context.Context, arn string) error {
	if err := c.S3TablesRequest(ctx, http.MethodDelete, "/buckets/"+url.PathEscape(arn), nil, nil, nil); err != nil {
		return fmt.Errorf("delete S3 table bucket: %w", err)
	}
	return nil
}

func (c *iamClient) CreateS3TableNamespace(ctx context.Context, bucketARN, namespace string) error {
	request := struct {
		Namespace []string `json:"namespace"`
	}{Namespace: []string{namespace}}
	if err := c.S3TablesRequest(ctx, http.MethodPut, "/namespaces/"+url.PathEscape(bucketARN), nil, request, nil); err != nil {
		return fmt.Errorf("create S3 table namespace: %w", err)
	}
	return nil
}

func (c *iamClient) GetS3TableNamespace(ctx context.Context, bucketARN, namespace string) (s3TableNamespace, error) {
	var response s3TableNamespace
	if err := c.S3TablesRequest(ctx, http.MethodGet, "/namespaces/"+url.PathEscape(bucketARN)+"/"+url.PathEscape(namespace), nil, nil, &response); err != nil {
		return s3TableNamespace{}, fmt.Errorf("get S3 table namespace: %w", err)
	}
	return response, nil
}

func (c *iamClient) DeleteS3TableNamespace(ctx context.Context, bucketARN, namespace string) error {
	if err := c.S3TablesRequest(ctx, http.MethodDelete, "/namespaces/"+url.PathEscape(bucketARN)+"/"+url.PathEscape(namespace), nil, nil, nil); err != nil {
		return fmt.Errorf("delete S3 table namespace: %w", err)
	}
	return nil
}

func (c *iamClient) CreateS3Table(ctx context.Context, bucketARN, namespace, name, format string, metadata json.RawMessage, tags map[string]string) (s3Table, error) {
	request := struct {
		Name     string            `json:"name"`
		Format   string            `json:"format"`
		Metadata json.RawMessage   `json:"metadata,omitempty"`
		Tags     map[string]string `json:"tags,omitempty"`
	}{Name: name, Format: format, Metadata: metadata, Tags: tags}
	var response struct {
		TableARN     string `json:"tableARN"`
		VersionToken string `json:"versionToken"`
	}
	requestPath := "/tables/" + url.PathEscape(bucketARN) + "/" + url.PathEscape(namespace)
	if err := c.S3TablesRequest(ctx, http.MethodPut, requestPath, nil, request, &response); err != nil {
		return s3Table{}, fmt.Errorf("create S3 table: %w", err)
	}
	return s3Table{TableARN: response.TableARN, VersionToken: response.VersionToken}, nil
}

func (c *iamClient) GetS3Table(ctx context.Context, bucketARN, namespace, name string) (s3Table, error) {
	query := url.Values{}
	query.Set("tableBucketARN", bucketARN)
	query.Set("namespace", namespace)
	query.Set("name", name)
	var response s3Table
	if err := c.S3TablesRequest(ctx, http.MethodGet, "/get-table", query, nil, &response); err != nil {
		return s3Table{}, fmt.Errorf("get S3 table: %w", err)
	}
	tags, err := c.GetS3TableTags(ctx, response.TableARN)
	if err != nil {
		return s3Table{}, err
	}
	response.Tags = tags
	return response, nil
}

func (c *iamClient) DeleteS3Table(ctx context.Context, bucketARN, namespace, name, versionToken string) error {
	query := url.Values{}
	if versionToken != "" {
		query.Set("versionToken", versionToken)
	}
	requestPath := "/tables/" + url.PathEscape(bucketARN) + "/" + url.PathEscape(namespace) + "/" + url.PathEscape(name)
	if err := c.S3TablesRequest(ctx, http.MethodDelete, requestPath, query, nil, nil); err != nil {
		return fmt.Errorf("delete S3 table: %w", err)
	}
	return nil
}

func (c *iamClient) PutS3TablePolicy(ctx context.Context, bucketARN, namespace, name, policy string) error {
	request := struct {
		ResourcePolicy string `json:"resourcePolicy"`
	}{ResourcePolicy: policy}
	if namespace == "" {
		if err := c.S3TablesRequest(ctx, http.MethodPut, "/buckets/"+url.PathEscape(bucketARN)+"/policy", nil, request, nil); err != nil {
			return fmt.Errorf("put S3 table bucket policy: %w", err)
		}
		return nil
	}
	requestPath := "/tables/" + url.PathEscape(bucketARN) + "/" + url.PathEscape(namespace) + "/" + url.PathEscape(name) + "/policy"
	if err := c.S3TablesRequest(ctx, http.MethodPut, requestPath, nil, request, nil); err != nil {
		return fmt.Errorf("put S3 table policy: %w", err)
	}
	return nil
}

func (c *iamClient) GetS3TablePolicy(ctx context.Context, bucketARN, namespace, name string) (string, error) {
	requestPath := "/buckets/" + url.PathEscape(bucketARN) + "/policy"
	if namespace != "" {
		requestPath = "/tables/" + url.PathEscape(bucketARN) + "/" + url.PathEscape(namespace) + "/" + url.PathEscape(name) + "/policy"
	}
	var response struct {
		ResourcePolicy string `json:"resourcePolicy"`
	}
	if err := c.S3TablesRequest(ctx, http.MethodGet, requestPath, nil, nil, &response); err != nil {
		return "", fmt.Errorf("get S3 table policy: %w", err)
	}
	return response.ResourcePolicy, nil
}

func (c *iamClient) DeleteS3TablePolicy(ctx context.Context, bucketARN, namespace, name string) error {
	requestPath := "/buckets/" + url.PathEscape(bucketARN) + "/policy"
	if namespace != "" {
		requestPath = "/tables/" + url.PathEscape(bucketARN) + "/" + url.PathEscape(namespace) + "/" + url.PathEscape(name) + "/policy"
	}
	if err := c.S3TablesRequest(ctx, http.MethodDelete, requestPath, nil, nil, nil); err != nil {
		return fmt.Errorf("delete S3 table policy: %w", err)
	}
	return nil
}

func (c *iamClient) GetS3TableTags(ctx context.Context, arn string) (map[string]string, error) {
	var response struct {
		Tags map[string]string `json:"tags"`
	}
	if err := c.S3TablesRequest(ctx, http.MethodGet, "/tag/"+url.PathEscape(arn), nil, nil, &response); err != nil {
		return nil, fmt.Errorf("list S3 Tables tags: %w", err)
	}
	if response.Tags == nil {
		response.Tags = map[string]string{}
	}
	return response.Tags, nil
}

func (c *iamClient) TagS3TableResource(ctx context.Context, arn string, tags map[string]string) error {
	request := struct {
		ResourceARN string            `json:"resourceArn"`
		Tags        map[string]string `json:"tags"`
	}{ResourceARN: arn, Tags: tags}
	if err := c.S3TablesRequest(ctx, http.MethodPost, "/tag/"+url.PathEscape(arn), nil, request, nil); err != nil {
		return fmt.Errorf("tag S3 Tables resource: %w", err)
	}
	return nil
}

func (c *iamClient) UntagS3TableResource(ctx context.Context, arn string, keys []string) error {
	query := url.Values{}
	for _, key := range keys {
		query.Add("tagKeys", key)
	}
	if err := c.S3TablesRequest(ctx, http.MethodDelete, "/tag/"+url.PathEscape(arn), query, nil, nil); err != nil {
		return fmt.Errorf("untag S3 Tables resource: %w", err)
	}
	return nil
}

func (c *iamClient) SetS3TableTags(ctx context.Context, arn string, desired map[string]string) error {
	current, err := c.GetS3TableTags(ctx, arn)
	if err != nil {
		return err
	}
	var remove []string
	for key := range current {
		if _, exists := desired[key]; !exists {
			remove = append(remove, key)
		}
	}
	sort.Strings(remove)
	if len(remove) > 0 {
		if err := c.UntagS3TableResource(ctx, arn, remove); err != nil {
			return err
		}
	}
	if len(desired) > 0 {
		if err := c.TagS3TableResource(ctx, arn, desired); err != nil {
			return err
		}
	}
	return nil
}

func isNoSuchS3TablesEntityError(err error) bool {
	var apiErr iamError
	if !errors.As(err, &apiErr) {
		return false
	}
	return strings.HasPrefix(apiErr.Code, "NoSuch")
}
