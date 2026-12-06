package seaweedfs

import (
	"context"
	"fmt"
)

type iamGroup struct {
	Name  string         `xml:"GroupName"`
	Users []iamGroupUser `xml:"Users>member"`
}

type iamGroupUser struct {
	Name string `xml:"UserName"`
}

func (c *iamClient) CreateGroup(ctx context.Context, name string) error {
	values := iamActionValues("CreateGroup")
	values.Set("GroupName", name)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("create group: %w", err)
	}
	return nil
}

func (c *iamClient) GetGroup(ctx context.Context, name string) (iamGroup, error) {
	values := iamActionValues("GetGroup")
	values.Set("GroupName", name)

	var response struct {
		Result struct {
			Group struct {
				Name string `xml:"GroupName"`
			} `xml:"Group"`
			Users []iamGroupUser `xml:"Users>member"`
		} `xml:"GetGroupResult"`
	}
	if err := c.doIAMAction(ctx, values, &response); err != nil {
		return iamGroup{}, fmt.Errorf("get group: %w", err)
	}
	return iamGroup{Name: response.Result.Group.Name, Users: response.Result.Users}, nil
}

func (c *iamClient) DeleteGroup(ctx context.Context, name string) error {
	values := iamActionValues("DeleteGroup")
	values.Set("GroupName", name)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("delete group: %w", err)
	}
	return nil
}

func (c *iamClient) AddUserToGroup(ctx context.Context, groupName, userName string) error {
	values := iamActionValues("AddUserToGroup")
	values.Set("GroupName", groupName)
	values.Set("UserName", userName)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("add user %q to group %q: %w", userName, groupName, err)
	}
	return nil
}

func (c *iamClient) RemoveUserFromGroup(ctx context.Context, groupName, userName string) error {
	values := iamActionValues("RemoveUserFromGroup")
	values.Set("GroupName", groupName)
	values.Set("UserName", userName)
	if err := c.doIAMAction(ctx, values, nil); err != nil {
		return fmt.Errorf("remove user %q from group %q: %w", userName, groupName, err)
	}
	return nil
}
