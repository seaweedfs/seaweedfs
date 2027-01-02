package s3api

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go/service/iam"
	"github.com/seaweedfs/seaweedfs/weed/credential"
	iamlib "github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/pb/iam_pb"
)

// newPolicyDetails returns the description and the tags that a CreatePolicy request has.
func newPolicyDetails(policyName string, values url.Values) (details credential.PolicyDetails, iamErr *iamError) {
	details.Description = values.Get("Description")
	if utf8.RuneCountInString(details.Description) > MaxDescriptionLength {
		return details, &iamError{Code: "ValidationError", Error: fmt.Errorf("the description has more than %d characters", MaxDescriptionLength)}
	}
	if details.Tags, iamErr = parseTagListParams(values); iamErr != nil {
		return details, iamErr
	}
	if len(details.Tags) > MaxTagsPerPolicy {
		return details, tooManyPolicyTags(policyName)
	}
	return details, nil
}

func tooManyPolicyTags(policyName string) *iamError {
	return &iamError{Code: iam.ErrCodeLimitExceededException, Error: fmt.Errorf("policy %s cannot have more than %d tags", policyName, MaxTagsPerPolicy)}
}

func policyErrCode(err error) string {
	if errors.Is(err, credential.ErrPolicyNotFound) {
		return iam.ErrCodeNoSuchEntityException
	}
	return iam.ErrCodeServiceFailureException
}

// TagPolicy adds tags to a managed policy, and replaces those that it has with the same keys.
func (e *EmbeddedIamApi) TagPolicy(ctx context.Context, values url.Values) (*iamlib.TagPolicyResponse, *iamError) {
	tags, iamErr := parseTagListParams(values)
	if iamErr != nil {
		return nil, iamErr
	}
	if len(tags) == 0 {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("at least one tag is required")}
	}
	return &iamlib.TagPolicyResponse{}, e.changePolicyTags(ctx, values, func(stored []*iam_pb.UserTag) []*iam_pb.UserTag {
		return mergeUserTags(stored, tags)
	})
}

// UntagPolicy removes tags from a managed policy. Keys that it does not have are no error.
func (e *EmbeddedIamApi) UntagPolicy(ctx context.Context, values url.Values) (*iamlib.UntagPolicyResponse, *iamError) {
	keys, iamErr := parseTagKeysParams(values)
	if iamErr != nil {
		return nil, iamErr
	}
	if len(keys) == 0 {
		return nil, &iamError{Code: iam.ErrCodeInvalidInputException, Error: errors.New("at least one TagKeys entry is required")}
	}
	return &iamlib.UntagPolicyResponse{}, e.changePolicyTags(ctx, values, func(stored []*iam_pb.UserTag) []*iam_pb.UserTag {
		return slices.DeleteFunc(stored, func(tag *iam_pb.UserTag) bool { return slices.Contains(keys, tag.Key) })
	})
}

func (e *EmbeddedIamApi) changePolicyTags(ctx context.Context, values url.Values, change func(stored []*iam_pb.UserTag) []*iam_pb.UserTag) *iamError {
	policyName, iamErr := e.policyNameOf(values)
	if iamErr != nil {
		return iamErr
	}
	var refused *iamError
	err := e.credentialManager.ChangePolicyDetails(ctx, policyName, func(details *credential.PolicyDetails) error {
		refused = nil
		if details.Tags = change(details.Tags); len(details.Tags) > MaxTagsPerPolicy {
			refused = tooManyPolicyTags(policyName)
			return refused.Error
		}
		return nil
	})
	if refused != nil {
		return refused
	}
	if err != nil {
		return &iamError{Code: policyErrCode(err), Error: fmt.Errorf("policy %s: %w", policyName, err)}
	}
	return nil
}

// ListPolicyTags lists the tags of a managed policy. All of them fit in one answer.
func (e *EmbeddedIamApi) ListPolicyTags(ctx context.Context, values url.Values) (*iamlib.ListPolicyTagsResponse, *iamError) {
	policyName, iamErr := e.policyNameOf(values)
	if iamErr != nil {
		return nil, iamErr
	}
	details, err := e.credentialManager.GetPolicyDetails(ctx, policyName)
	if err != nil {
		return nil, &iamError{Code: policyErrCode(err), Error: fmt.Errorf("policy %s: %w", policyName, err)}
	}
	resp := &iamlib.ListPolicyTagsResponse{}
	resp.ListPolicyTagsResult.Tags = sortedTags(details.Tags)
	return resp, nil
}

func (e *EmbeddedIamApi) policyNameOf(values url.Values) (string, *iamError) {
	policyName, err := iamPolicyNameFromArn(values.Get("PolicyArn"))
	if err != nil {
		return "", &iamError{Code: iam.ErrCodeInvalidInputException, Error: err}
	}
	if e.credentialManager == nil {
		return "", &iamError{Code: iam.ErrCodeServiceFailureException, Error: errors.New("credential manager not configured")}
	}
	return policyName, nil
}
