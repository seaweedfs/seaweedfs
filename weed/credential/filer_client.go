package credential

import (
	"context"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// maxChangeAttempts bounds how often ChangeUserOfFiler and ChangeUserActions start over. Each time
// somebody else has changed the user or its policies.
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
