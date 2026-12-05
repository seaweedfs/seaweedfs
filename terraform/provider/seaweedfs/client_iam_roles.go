package seaweedfs

import (
	"context"
	"fmt"
	"net/url"
	"strconv"
	"strings"
)

type iamRole struct {
	Name               string `xml:"RoleName"`
	ID                 string `xml:"RoleId"`
	ARN                string `xml:"Arn"`
	Path               string `xml:"Path"`
	AssumeRolePolicy   string `xml:"AssumeRolePolicyDocument"`
	Description        string `xml:"Description"`
	MaxSessionDuration int64  `xml:"MaxSessionDuration"`
}

func (c *iamClient) CreateRole(ctx context.Context, name, trustPolicy, description string, maxSessionDuration int64) (iamRole, error) {
	values := iamActionValues("CreateRole")
	values.Set("RoleName", name)
	values.Set("AssumeRolePolicyDocument", trustPolicy)
	if description != "" {
		values.Set("Description", description)
	}
	if maxSessionDuration != 0 {
		values.Set("MaxSessionDuration", strconv.FormatInt(maxSessionDuration, 10))
	}

	var response struct {
		Result struct {
			Role iamRole `xml:"Role"`
		} `xml:"CreateRoleResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamRole{}, fmt.Errorf("create role: %w", err)
	}
	decoded, err := decodeIAMDocument(response.Result.Role.AssumeRolePolicy)
	if err != nil {
		return iamRole{}, fmt.Errorf("decode role trust policy: %w", err)
	}
	response.Result.Role.AssumeRolePolicy = decoded
	return response.Result.Role, nil
}

func (c *iamClient) GetRole(ctx context.Context, name string) (iamRole, error) {
	values := iamActionValues("GetRole")
	values.Set("RoleName", name)

	var response struct {
		Result struct {
			Role iamRole `xml:"Role"`
		} `xml:"GetRoleResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamRole{}, fmt.Errorf("get role: %w", err)
	}
	var err error
	response.Result.Role.AssumeRolePolicy, err = decodeIAMDocument(response.Result.Role.AssumeRolePolicy)
	if err != nil {
		return iamRole{}, fmt.Errorf("decode role trust policy: %w", err)
	}
	return response.Result.Role, nil
}

func (c *iamClient) UpdateAssumeRolePolicy(ctx context.Context, name, trustPolicy string) error {
	values := iamActionValues("UpdateAssumeRolePolicy")
	values.Set("RoleName", name)
	values.Set("PolicyDocument", trustPolicy)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("update role trust policy: %w", err)
	}
	return nil
}

func (c *iamClient) DeleteRole(ctx context.Context, name string) error {
	values := iamActionValues("DeleteRole")
	values.Set("RoleName", name)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("delete role: %w", err)
	}
	return nil
}

func iamActionValues(action string) url.Values {
	values := url.Values{}
	values.Set("Action", action)
	values.Set("Version", "2010-05-08")
	return values
}

func parseIAMImportID(id string) (string, error) {
	if id == "" || strings.TrimSpace(id) != id {
		return "", fmt.Errorf("expected a non-empty IAM resource name")
	}
	return id, nil
}

func decodeIAMDocument(document string) (string, error) {
	if document == "" {
		return "", nil
	}
	decoded, err := url.QueryUnescape(document)
	if err != nil {
		return "", err
	}
	return decoded, nil
}
