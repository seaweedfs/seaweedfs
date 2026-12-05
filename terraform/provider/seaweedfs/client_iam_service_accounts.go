package seaweedfs

import (
	"context"
	"fmt"
)

type iamServiceAccount struct {
	ID              string `xml:"ServiceAccountId"`
	ParentUser      string `xml:"ParentUser"`
	Description     string `xml:"Description"`
	AccessKeyID     string `xml:"AccessKeyId"`
	SecretAccessKey string `xml:"SecretAccessKey"`
	Status          string `xml:"Status"`
	CreateDate      string `xml:"CreateDate"`
	Expiration      string `xml:"Expiration"`
}

func (c *iamClient) CreateServiceAccount(ctx context.Context, parentUser, description, expiration string) (iamServiceAccount, error) {
	values := iamActionValues("CreateServiceAccount")
	values.Set("ParentUser", parentUser)
	values.Set("Description", description)
	if expiration != "" {
		values.Set("Expiration", expiration)
	}
	var response struct {
		Result struct {
			Account iamServiceAccount `xml:"ServiceAccount"`
		} `xml:"CreateServiceAccountResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamServiceAccount{}, fmt.Errorf("create service account: %w", err)
	}
	return response.Result.Account, nil
}

func (c *iamClient) GetServiceAccount(ctx context.Context, id string) (iamServiceAccount, error) {
	values := iamActionValues("GetServiceAccount")
	values.Set("ServiceAccountId", id)
	var response struct {
		Result struct {
			Account iamServiceAccount `xml:"ServiceAccount"`
		} `xml:"GetServiceAccountResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamServiceAccount{}, fmt.Errorf("get service account: %w", err)
	}
	return response.Result.Account, nil
}

func (c *iamClient) UpdateServiceAccount(ctx context.Context, id, status, description string, expiration *string) error {
	values := iamActionValues("UpdateServiceAccount")
	values.Set("ServiceAccountId", id)
	if status != "" {
		values.Set("Status", status)
	}
	values.Set("Description", description)
	if expiration != nil {
		values.Set("Expiration", *expiration)
	}
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("update service account: %w", err)
	}
	return nil
}

func (c *iamClient) DeleteServiceAccount(ctx context.Context, id string) error {
	values := iamActionValues("DeleteServiceAccount")
	values.Set("ServiceAccountId", id)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("delete service account: %w", err)
	}
	return nil
}
