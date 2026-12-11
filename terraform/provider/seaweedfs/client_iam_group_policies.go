package seaweedfs

import (
	"context"
	"fmt"
)

func (c *iamClient) PutGroupPolicy(ctx context.Context, groupName, policyName, document string) error {
	values := iamActionValues("PutGroupPolicy")
	values.Set("GroupName", groupName)
	values.Set("PolicyName", policyName)
	values.Set("PolicyDocument", document)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("put group policy: %w", err)
	}
	return nil
}

func (c *iamClient) GetGroupPolicy(ctx context.Context, groupName, policyName string) (string, error) {
	values := iamActionValues("GetGroupPolicy")
	values.Set("GroupName", groupName)
	values.Set("PolicyName", policyName)
	var response struct {
		Result struct {
			PolicyDocument string `xml:"PolicyDocument"`
		} `xml:"GetGroupPolicyResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return "", fmt.Errorf("get group policy: %w", err)
	}
	document, err := decodeIAMDocument(response.Result.PolicyDocument)
	if err != nil {
		return "", fmt.Errorf("decode group policy: %w", err)
	}
	return document, nil
}

func (c *iamClient) DeleteGroupPolicy(ctx context.Context, groupName, policyName string) error {
	values := iamActionValues("DeleteGroupPolicy")
	values.Set("GroupName", groupName)
	values.Set("PolicyName", policyName)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("delete group policy: %w", err)
	}
	return nil
}
