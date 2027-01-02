package dash

import (
	"cmp"
	"context"

	weediam "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/iam/integration"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// rolePrincipalArns returns the ARN of each role as stored: an OIDC role mapping
// is written against it, and it need not have the form a new role gets (see
// integration.PrepareRoleDefinition). A role that cannot be read is left out.
func rolePrincipalArns(ctx context.Context, store integration.RoleStore, filerAddress string) ([]string, error) {
	roleNames, err := store.ListRoles(ctx, filerAddress)
	if err != nil {
		return nil, err
	}
	arns := make([]string, 0, len(roleNames))
	for _, roleName := range roleNames {
		role, err := store.GetRole(ctx, filerAddress, roleName)
		if err != nil {
			glog.Warningf("GetPrincipalSuggestions: failed to read role %s: %v", roleName, err)
			continue
		}
		arns = append(arns, cmp.Or(role.RoleArn, "arn:aws:iam:::role/"+roleName))
	}
	return arns, nil
}

// GetPrincipalSuggestions returns candidate ARNs for the policy editor's
// Principal/NotPrincipal autocomplete: one per S3 user, plus one per IAM
// role. Service accounts are deliberately not listed separately - a service
// account is just an additional credential for its parent user, so its ARN
// is identical to the one already suggested for that user.
//
// Role listing is best-effort: if the filer or role store is unavailable,
// the error is logged and suggestions fall back to users only, since an
// incomplete autocomplete list is far less disruptive than blocking policy
// editing over a suggestions-only feature.
func (s *AdminServer) GetPrincipalSuggestions(ctx context.Context) ([]string, error) {
	var suggestions []string

	users, err := s.GetObjectStoreUsers(ctx)
	if err != nil {
		return nil, err
	}
	for _, u := range users {
		suggestions = append(suggestions, weediam.UserArn(u.Username))
	}

	roleStore, err := integration.NewFilerRoleStore(nil, func() string { return s.GetFilerAddress() })
	if err != nil {
		glog.Warningf("GetPrincipalSuggestions: failed to create role store: %v", err)
		return suggestions, nil
	}
	roleStore.SetGrpcDialOption(s.grpcDialOption)
	roleArns, err := rolePrincipalArns(ctx, roleStore, s.GetFilerAddress())
	if err != nil {
		glog.Warningf("GetPrincipalSuggestions: failed to list roles: %v", err)
		return suggestions, nil
	}
	suggestions = append(suggestions, roleArns...)

	return suggestions, nil
}
