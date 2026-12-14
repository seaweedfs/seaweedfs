package seaweedfs

import (
	"context"
	"fmt"
)

type iamAttachedPolicy struct {
	Name string `xml:"PolicyName"`
	ARN  string `xml:"PolicyArn"`
}

func (c *iamClient) AttachManagedPolicy(ctx context.Context, principalType, principalName, policyARN string, attach bool) error {
	action := "Attach" + titleIAMPrincipal(principalType) + "Policy"
	if !attach {
		action = "Detach" + titleIAMPrincipal(principalType) + "Policy"
	}
	values := iamActionValues(action)
	values.Set(titleIAMPrincipal(principalType)+"Name", principalName)
	values.Set("PolicyArn", policyARN)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("%s managed policy: %w", action, err)
	}
	return nil
}

func (c *iamClient) ListAttachedManagedPolicies(ctx context.Context, principalType, principalName string) ([]iamAttachedPolicy, error) {
	action := "ListAttached" + titleIAMPrincipal(principalType) + "Policies"
	values := iamActionValues(action)
	values.Set(titleIAMPrincipal(principalType)+"Name", principalName)

	var response struct {
		UserResult struct {
			Policies []iamAttachedPolicy `xml:"AttachedPolicies>member"`
		} `xml:"ListAttachedUserPoliciesResult"`
		GroupResult struct {
			Policies []iamAttachedPolicy `xml:"AttachedPolicies>member"`
		} `xml:"ListAttachedGroupPoliciesResult"`
		RoleResult struct {
			Policies []iamAttachedPolicy `xml:"AttachedPolicies>member"`
		} `xml:"ListAttachedRolePoliciesResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return nil, fmt.Errorf("%s: %w", action, err)
	}

	switch principalType {
	case "user":
		return response.UserResult.Policies, nil
	case "group":
		return response.GroupResult.Policies, nil
	case "role":
		return response.RoleResult.Policies, nil
	default:
		return nil, fmt.Errorf("unsupported IAM principal type %q", principalType)
	}
}

func titleIAMPrincipal(principalType string) string {
	switch principalType {
	case "user":
		return "User"
	case "group":
		return "Group"
	case "role":
		return "Role"
	default:
		return ""
	}
}
