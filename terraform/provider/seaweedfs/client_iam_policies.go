package seaweedfs

import (
	"context"
	"fmt"
	"strings"
)

type iamManagedPolicy struct {
	Name           string `xml:"PolicyName"`
	ARN            string `xml:"Arn"`
	DefaultVersion string `xml:"DefaultVersionId"`
}

func (c *iamClient) CreateManagedPolicy(ctx context.Context, name, document string) (iamManagedPolicy, error) {
	values := iamActionValues("CreatePolicy")
	values.Set("PolicyName", name)
	values.Set("PolicyDocument", document)
	var response struct {
		Result struct {
			Policy iamManagedPolicy `xml:"Policy"`
		} `xml:"CreatePolicyResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamManagedPolicy{}, fmt.Errorf("create managed policy: %w", err)
	}
	return response.Result.Policy, nil
}

func (c *iamClient) GetManagedPolicy(ctx context.Context, arn string) (iamManagedPolicy, error) {
	values := iamActionValues("GetPolicy")
	values.Set("PolicyArn", arn)
	var response struct {
		Result struct {
			Policy iamManagedPolicy `xml:"Policy"`
		} `xml:"GetPolicyResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamManagedPolicy{}, fmt.Errorf("get managed policy: %w", err)
	}
	return response.Result.Policy, nil
}

func (c *iamClient) GetManagedPolicyDocument(ctx context.Context, arn, version string) (string, error) {
	values := iamActionValues("GetPolicyVersion")
	values.Set("PolicyArn", arn)
	values.Set("VersionId", version)
	var response struct {
		Result struct {
			Version struct {
				Document string `xml:"Document"`
			} `xml:"PolicyVersion"`
		} `xml:"GetPolicyVersionResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return "", fmt.Errorf("get managed policy document: %w", err)
	}
	document, err := decodeIAMDocument(response.Result.Version.Document)
	if err != nil {
		return "", fmt.Errorf("decode managed policy document: %w", err)
	}
	return document, nil
}

func (c *iamClient) UpdateManagedPolicy(ctx context.Context, arn, document string) error {
	values := iamActionValues("CreatePolicyVersion")
	values.Set("PolicyArn", arn)
	values.Set("PolicyDocument", document)
	values.Set("SetAsDefault", "true")
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("update managed policy: %w", err)
	}
	return nil
}

func (c *iamClient) DeleteManagedPolicy(ctx context.Context, arn string) error {
	values := iamActionValues("DeletePolicy")
	values.Set("PolicyArn", arn)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("delete managed policy: %w", err)
	}
	return nil
}

func iamPolicyARN(name string) string {
	return "arn:aws:iam:::policy/" + name
}

func iamPolicyNameFromARN(arn string) (string, error) {
	const delimiter = ":policy/"
	found := strings.LastIndex(arn, delimiter)
	if found < 0 {
		return "", fmt.Errorf("invalid managed policy ARN %q", arn)
	}
	name := arn[found+len(delimiter):]
	if name == "" || strings.Contains(name, "/") {
		return "", fmt.Errorf("invalid managed policy ARN %q", arn)
	}
	return name, nil
}
