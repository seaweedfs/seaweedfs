package credential

import (
	"context"
	"fmt"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// maxChangeAttempts bounds how often ChangeUserOfFiler, ChangeUserActions and ChangeGroupOfFiler
// start over. Each time somebody else has changed the user, its policies or the group.
const maxChangeAttempts = 30

// ChangeUserOfFiler is ChangeUser through the IAM service of a filer. If somebody else changes the
// user while change runs, it runs again on the user as it is then. It answers ErrUserNotFound for a
// user that is not stored, or deleted meanwhile.
func ChangeUserOfFiler(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient, username string, change func(identity *iam_pb.Identity) error) error {
	for range maxChangeAttempts {
		resp, err := client.GetUser(ctx, &iam_pb.GetUserRequest{Username: username})
		if err == nil && resp.Identity == nil {
			err = fmt.Errorf("user %s has no record", username)
		}
		if err == nil {
			identity := proto.Clone(resp.Identity).(*iam_pb.Identity)
			if err := change(identity); err != nil {
				return err
			}
			if proto.Equal(identity, resp.Identity) {
				return nil
			}
			_, err = client.UpdateUser(ctx, &iam_pb.UpdateUserRequest{Username: username, Identity: identity, Stored: resp.Identity})
			if status.Code(err) == codes.Aborted {
				continue
			}
		}
		if status.Code(err) == codes.NotFound {
			return ErrUserNotFound
		}
		return err
	}
	return fmt.Errorf("gave up after %d attempts, user %s keeps changing", maxChangeAttempts, username)
}

// ChangeGroupOfFiler changes one group through the IAM service of a filer, and nothing else. change
// gets the stored group, nil if there is none, and returns the group to store, nil to delete it. If
// somebody else changes the group meanwhile, it runs again on the group as it is then.
func ChangeGroupOfFiler(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient, groupName string, change func(stored *iam_pb.Group) (*iam_pb.Group, error)) error {
	for range maxChangeAttempts {
		resp, err := client.GetConfiguration(ctx, &iam_pb.GetConfigurationRequest{})
		if err != nil {
			return err
		}
		config := resp.GetConfiguration()
		if config == nil {
			config = &iam_pb.S3ApiConfiguration{}
		}
		var stored *iam_pb.Group
		index := slices.IndexFunc(config.Groups, func(g *iam_pb.Group) bool { return g.Name == groupName })
		if index >= 0 {
			stored = config.Groups[index]
		}
		group, err := change(proto.Clone(stored).(*iam_pb.Group))
		if err != nil {
			return err
		}
		if proto.Equal(stored, group) {
			return nil
		}
		_, err = client.ChangeGroup(ctx, &iam_pb.ChangeGroupRequest{Stored: stored, Group: group})
		switch status.Code(err) {
		case codes.Aborted:
			continue
		case codes.Unimplemented:
			// An earlier filer saves the groups with everything else only.
			if index >= 0 {
				config.Groups = slices.Delete(config.Groups, index, index+1)
			}
			if group != nil {
				config.Groups = append(config.Groups, group)
			}
			_, err = client.PutConfiguration(ctx, &iam_pb.PutConfigurationRequest{Configuration: config})
		}
		return err
	}
	return fmt.Errorf("gave up after %d attempts, group %s keeps changing", maxChangeAttempts, groupName)
}
