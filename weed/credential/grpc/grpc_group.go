package grpc

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

func (store *IamGrpcStore) changeStoredGroup(ctx context.Context, groupName string, change func(stored *iam_pb.Group) (*iam_pb.Group, error)) error {
	return store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		return credential.ChangeGroupOfFiler(ctx, client, groupName, func(stored *iam_pb.Group) (*iam_pb.Group, error) {
			if stored == nil {
				return nil, credential.ErrGroupNotFound
			}
			return change(stored)
		})
	})
}

func (store *IamGrpcStore) CreateGroup(ctx context.Context, group *iam_pb.Group) error {
	if group == nil || group.Name == "" {
		return fmt.Errorf("group name is required")
	}
	return store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		return credential.ChangeGroupOfFiler(ctx, client, group.Name, func(stored *iam_pb.Group) (*iam_pb.Group, error) {
			if stored != nil {
				return nil, credential.ErrGroupAlreadyExists
			}
			return group, nil
		})
	})
}

func (store *IamGrpcStore) GetGroup(ctx context.Context, groupName string) (*iam_pb.Group, error) {
	config, err := store.LoadConfiguration(ctx)
	if err != nil {
		return nil, err
	}
	for _, g := range config.Groups {
		if g.Name == groupName {
			return g, nil
		}
	}
	return nil, credential.ErrGroupNotFound
}

func (store *IamGrpcStore) DeleteGroup(ctx context.Context, groupName string) error {
	return store.changeStoredGroup(ctx, groupName, func(*iam_pb.Group) (*iam_pb.Group, error) { return nil, nil })
}

func (store *IamGrpcStore) ListGroups(ctx context.Context) ([]string, error) {
	config, err := store.LoadConfiguration(ctx)
	if err != nil {
		return nil, err
	}
	var names []string
	for _, g := range config.Groups {
		names = append(names, g.Name)
	}
	return names, nil
}

func (store *IamGrpcStore) UpdateGroup(ctx context.Context, group *iam_pb.Group) error {
	if group == nil || group.Name == "" {
		return fmt.Errorf("group name is required")
	}
	return store.changeStoredGroup(ctx, group.Name, func(*iam_pb.Group) (*iam_pb.Group, error) { return group, nil })
}

// ChangeGroup implements credential.RecordChanger
func (store *IamGrpcStore) ChangeGroup(ctx context.Context, groupName string, change func(group *iam_pb.Group) error) error {
	return store.changeStoredGroup(ctx, groupName, func(stored *iam_pb.Group) (*iam_pb.Group, error) {
		return stored, change(stored)
	})
}
