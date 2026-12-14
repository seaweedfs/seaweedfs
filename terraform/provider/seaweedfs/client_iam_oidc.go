package seaweedfs

import (
	"context"
	"fmt"
	"net/url"
)

type iamOIDCProvider struct {
	ARN         string   `xml:"OpenIDConnectProviderArn"`
	URL         string   `xml:"Url"`
	ClientIDs   []string `xml:"ClientIDList>member"`
	Thumbprints []string `xml:"ThumbprintList>member"`
}

func (c *iamClient) CreateOIDCProvider(ctx context.Context, providerURL string, clientIDs, thumbprints []string) (string, error) {
	values := iamActionValues("CreateOpenIDConnectProvider")
	values.Set("Url", providerURL)
	setIAMMembers(values, "ClientIDList", clientIDs)
	setIAMMembers(values, "ThumbprintList", thumbprints)
	var response struct {
		Result struct {
			ARN string `xml:"OpenIDConnectProviderArn"`
		} `xml:"CreateOpenIDConnectProviderResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return "", fmt.Errorf("create OIDC provider: %w", err)
	}
	return response.Result.ARN, nil
}

func (c *iamClient) GetOIDCProvider(ctx context.Context, arn string) (iamOIDCProvider, error) {
	values := iamActionValues("GetOpenIDConnectProvider")
	values.Set("OpenIDConnectProviderArn", arn)
	var response struct {
		Result iamOIDCProvider `xml:"GetOpenIDConnectProviderResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamOIDCProvider{}, fmt.Errorf("get OIDC provider: %w", err)
	}
	response.Result.ARN = arn
	return response.Result, nil
}

func (c *iamClient) DeleteOIDCProvider(ctx context.Context, arn string) error {
	values := iamActionValues("DeleteOpenIDConnectProvider")
	values.Set("OpenIDConnectProviderArn", arn)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("delete OIDC provider: %w", err)
	}
	return nil
}

func (c *iamClient) AddOIDCClientID(ctx context.Context, arn, clientID string) error {
	values := iamActionValues("AddClientIDToOpenIDConnectProvider")
	values.Set("OpenIDConnectProviderArn", arn)
	values.Set("ClientID", clientID)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("add OIDC client ID: %w", err)
	}
	return nil
}

func (c *iamClient) RemoveOIDCClientID(ctx context.Context, arn, clientID string) error {
	values := iamActionValues("RemoveClientIDFromOpenIDConnectProvider")
	values.Set("OpenIDConnectProviderArn", arn)
	values.Set("ClientID", clientID)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("remove OIDC client ID: %w", err)
	}
	return nil
}

func (c *iamClient) UpdateOIDCThumbprints(ctx context.Context, arn string, thumbprints []string) error {
	values := iamActionValues("UpdateOpenIDConnectProviderThumbprint")
	values.Set("OpenIDConnectProviderArn", arn)
	setIAMMembers(values, "ThumbprintList", thumbprints)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("update OIDC thumbprints: %w", err)
	}
	return nil
}

func setIAMMembers(values url.Values, key string, members []string) {
	for index, member := range members {
		values.Set(fmt.Sprintf("%s.member.%d", key, index+1), member)
	}
}
