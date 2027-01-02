package grpc

import (
	"context"
	"encoding/json"
	"fmt"

	"github.com/seaweedfs/seaweedfs/weed/credential"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func (store *IamGrpcStore) GetPolicies(ctx context.Context) (map[string]policy_engine.PolicyDocument, error) {
	return store.readPolicies(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) (*iam_pb.ListPoliciesResponse, error) {
		return client.ListPolicies(ctx, &iam_pb.ListPoliciesRequest{})
	})
}

func (store *IamGrpcStore) ReadUserInlinePolicies(ctx context.Context, userName string) (map[string]policy_engine.PolicyDocument, error) {
	return store.readPolicies(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) (*iam_pb.ListPoliciesResponse, error) {
		return client.ListUserInlinePolicies(ctx, &iam_pb.ListUserInlinePoliciesRequest{Username: userName})
	})
}

func (store *IamGrpcStore) ReadGroupInlinePolicies(ctx context.Context, groupName string) (map[string]policy_engine.PolicyDocument, error) {
	return store.readPolicies(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) (*iam_pb.ListPoliciesResponse, error) {
		return client.ListGroupInlinePolicies(ctx, &iam_pb.ListGroupInlinePoliciesRequest{GroupName: groupName})
	})
}

func (store *IamGrpcStore) readPolicies(ctx context.Context, list func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) (*iam_pb.ListPoliciesResponse, error)) (map[string]policy_engine.PolicyDocument, error) {
	policies := make(map[string]policy_engine.PolicyDocument)
	err := store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		resp, err := list(ctx, client)
		if err != nil {
			return err
		}
		for _, p := range resp.Policies {
			var doc policy_engine.PolicyDocument
			if err := json.Unmarshal([]byte(p.Content), &doc); err != nil {
				return fmt.Errorf("failed to unmarshal policy %s: %v", p.Name, err)
			}
			policies[p.Name] = doc
		}
		return nil
	})
	return policies, err
}

func (store *IamGrpcStore) PutPolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	return store.putPolicy(ctx, name, document, false)
}

func (store *IamGrpcStore) putPolicy(ctx context.Context, name string, document policy_engine.PolicyDocument, createOnly bool) error {
	content, err := json.Marshal(document)
	if err != nil {
		return err
	}
	return store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		_, err := client.PutPolicy(ctx, &iam_pb.PutPolicyRequest{
			Name:       name,
			Content:    string(content),
			CreateOnly: createOnly,
		})
		if createOnly && status.Code(err) == codes.AlreadyExists {
			return credential.ErrPolicyAlreadyExists
		}
		return err
	})
}

func (store *IamGrpcStore) DeletePolicy(ctx context.Context, name string) error {
	return store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		_, err := client.DeletePolicy(ctx, &iam_pb.DeletePolicyRequest{
			Name: name,
		})
		return err
	})
}

func (store *IamGrpcStore) GetPolicy(ctx context.Context, name string) (*policy_engine.PolicyDocument, error) {
	var doc policy_engine.PolicyDocument
	err := store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		resp, err := client.GetPolicy(ctx, &iam_pb.GetPolicyRequest{
			Name: name,
		})
		if err != nil {
			return err
		}
		return json.Unmarshal([]byte(resp.Content), &doc)
	})
	if err != nil {
		// If policy not found, return nil instead of error (consistent with other stores)
		if st, ok := status.FromError(err); ok && st.Code() == codes.NotFound {
			return nil, nil
		}
		return nil, err
	}
	return &doc, nil
}

// CreatePolicy creates a new policy
func (store *IamGrpcStore) CreatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	return store.putPolicy(ctx, name, document, true)
}

// ListPolicyNames retrieves names of all IAM policies via gRPC.
func (store *IamGrpcStore) ListPolicyNames(ctx context.Context) ([]string, error) {
	var names []string
	err := store.withIamClient(ctx, func(ctx context.Context, client iam_pb.SeaweedIdentityAccessManagementClient) error {
		resp, err := client.ListPolicies(ctx, &iam_pb.ListPoliciesRequest{})
		if err != nil {
			return err
		}
		for _, policy := range resp.Policies {
			names = append(names, policy.Name)
		}
		return nil
	})
	return names, err
}

// UpdatePolicy updates an existing policy (delegates to PutPolicy)
func (store *IamGrpcStore) UpdatePolicy(ctx context.Context, name string, document policy_engine.PolicyDocument) error {
	return store.PutPolicy(ctx, name, document)
}
