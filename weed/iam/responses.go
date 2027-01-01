package iam

import (
	"encoding/xml"

	"github.com/aws/aws-sdk-go/service/iam"
)

// CommonResponse is embedded in IAM success response types to provide RequestId.
type CommonResponse struct {
	ResponseMetadata struct {
		RequestId string `xml:"RequestId"`
	} `xml:"ResponseMetadata"`
}

// IAMTag mirrors AWS IAM's Tag list element with the Key/Value pair shape.
type IAMTag struct {
	Key   string `xml:"Key"`
	Value string `xml:"Value"`
}

// IAMTags is the Tags element of what can have tags. Without any, AWS leaves the element
// out, which omitempty does not do for a path such as Tags>member.
type IAMTags []*IAMTag

type iamTagList struct {
	Member []*IAMTag `xml:"member"`
}

func (tags IAMTags) MarshalXML(e *xml.Encoder, start xml.StartElement) error {
	if len(tags) == 0 {
		return nil
	}
	return e.EncodeElement(iamTagList{tags}, start)
}

func (tags *IAMTags) UnmarshalXML(d *xml.Decoder, start xml.StartElement) error {
	var list iamTagList
	if err := d.DecodeElement(&list, &start); err != nil {
		return err
	}
	*tags = list.Member
	return nil
}

// IAMUser is the User element of CreateUser and GetUser. The actions that list
// users return them without their tags, as AWS does.
type IAMUser struct {
	iam.User
	Tags IAMTags `xml:"Tags"`
}

// OpenIDConnectProviderListEntry is one element of ListOpenIDConnectProviders.
type OpenIDConnectProviderListEntry struct {
	Arn string `xml:"Arn"`
}

// ListOpenIDConnectProvidersResponse is the response for ListOpenIDConnectProviders.
type ListOpenIDConnectProvidersResponse struct {
	XMLName                          xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListOpenIDConnectProvidersResponse"`
	ListOpenIDConnectProvidersResult struct {
		OpenIDConnectProviderList []*OpenIDConnectProviderListEntry `xml:"OpenIDConnectProviderList>member"`
	} `xml:"ListOpenIDConnectProvidersResult"`
	CommonResponse
}

// GetOpenIDConnectProviderResponse is the response for GetOpenIDConnectProvider.
type GetOpenIDConnectProviderResponse struct {
	XMLName                        xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetOpenIDConnectProviderResponse"`
	GetOpenIDConnectProviderResult struct {
		Url            string    `xml:"Url"`
		ClientIDList   []string  `xml:"ClientIDList>member,omitempty"`
		ThumbprintList []string  `xml:"ThumbprintList>member,omitempty"`
		Tags           []*IAMTag `xml:"Tags>member,omitempty"`
		CreateDate     string    `xml:"CreateDate,omitempty"`
	} `xml:"GetOpenIDConnectProviderResult"`
	CommonResponse
}

// CreateOpenIDConnectProviderResponse is the response for CreateOpenIDConnectProvider.
type CreateOpenIDConnectProviderResponse struct {
	XMLName                           xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreateOpenIDConnectProviderResponse"`
	CreateOpenIDConnectProviderResult struct {
		OpenIDConnectProviderArn string    `xml:"OpenIDConnectProviderArn"`
		Tags                     []*IAMTag `xml:"Tags>member,omitempty"`
	} `xml:"CreateOpenIDConnectProviderResult"`
	CommonResponse
}

// DeleteOpenIDConnectProviderResponse is the response for DeleteOpenIDConnectProvider.
type DeleteOpenIDConnectProviderResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteOpenIDConnectProviderResponse"`
	CommonResponse
}

// AddClientIDToOpenIDConnectProviderResponse is the response for AddClientIDToOpenIDConnectProvider.
type AddClientIDToOpenIDConnectProviderResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ AddClientIDToOpenIDConnectProviderResponse"`
	CommonResponse
}

// RemoveClientIDFromOpenIDConnectProviderResponse is the response for RemoveClientIDFromOpenIDConnectProvider.
type RemoveClientIDFromOpenIDConnectProviderResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ RemoveClientIDFromOpenIDConnectProviderResponse"`
	CommonResponse
}

// UpdateOpenIDConnectProviderThumbprintResponse is the response for UpdateOpenIDConnectProviderThumbprint.
type UpdateOpenIDConnectProviderThumbprintResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateOpenIDConnectProviderThumbprintResponse"`
	CommonResponse
}

// TagOpenIDConnectProviderResponse is the response for TagOpenIDConnectProvider.
type TagOpenIDConnectProviderResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ TagOpenIDConnectProviderResponse"`
	CommonResponse
}

// UntagOpenIDConnectProviderResponse is the response for UntagOpenIDConnectProvider.
type UntagOpenIDConnectProviderResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UntagOpenIDConnectProviderResponse"`
	CommonResponse
}

// SetRequestId stores the request ID generated for the current HTTP request.
func (r *CommonResponse) SetRequestId(requestID string) {
	r.ResponseMetadata.RequestId = requestID
}

// RequestIDSetter is implemented by IAM responses that can carry a RequestId.
type RequestIDSetter interface {
	SetRequestId(string)
}

// ListUsersResponse is the response for ListUsers action.
type ListUsersResponse struct {
	XMLName         xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListUsersResponse"`
	ListUsersResult struct {
		Users       []*iam.User `xml:"Users>member"`
		IsTruncated bool        `xml:"IsTruncated"`
	} `xml:"ListUsersResult"`
	CommonResponse
}

// ListAccessKeysResponse is the response for ListAccessKeys action.
type ListAccessKeysResponse struct {
	XMLName              xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListAccessKeysResponse"`
	ListAccessKeysResult struct {
		AccessKeyMetadata []*iam.AccessKeyMetadata `xml:"AccessKeyMetadata>member"`
		IsTruncated       bool                     `xml:"IsTruncated"`
	} `xml:"ListAccessKeysResult"`
	CommonResponse
}

// DeleteAccessKeyResponse is the response for DeleteAccessKey action.
type DeleteAccessKeyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteAccessKeyResponse"`
	CommonResponse
}

// CreatePolicyResponse is the response for CreatePolicy action.
type CreatePolicyResponse struct {
	XMLName            xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreatePolicyResponse"`
	CreatePolicyResult struct {
		Policy IAMPolicy `xml:"Policy"`
	} `xml:"CreatePolicyResult"`
	CommonResponse
}

// IAMPolicy is the Policy element of CreatePolicy and GetPolicy, with the tags as a list of
// members.
type IAMPolicy struct {
	iam.Policy
	Tags IAMTags `xml:"Tags"`
}

// TagPolicyResponse is the response for TagPolicy.
type TagPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ TagPolicyResponse"`
	CommonResponse
}

// UntagPolicyResponse is the response for UntagPolicy.
type UntagPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UntagPolicyResponse"`
	CommonResponse
}

// ListPolicyTagsResponse is the response for ListPolicyTags.
type ListPolicyTagsResponse struct {
	XMLName              xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListPolicyTagsResponse"`
	ListPolicyTagsResult struct {
		Tags        []*IAMTag `xml:"Tags>member"`
		IsTruncated bool      `xml:"IsTruncated"`
	} `xml:"ListPolicyTagsResult"`
	CommonResponse
}

// DeletePolicyResponse is the response for DeletePolicy action.
type DeletePolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeletePolicyResponse"`
	CommonResponse
}

// ListPoliciesResponse is the response for ListPolicies action.
type ListPoliciesResponse struct {
	XMLName            xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListPoliciesResponse"`
	ListPoliciesResult struct {
		Policies    []*iam.Policy `xml:"Policies>member"`
		IsTruncated bool          `xml:"IsTruncated"`
		Marker      string        `xml:"Marker,omitempty"`
	} `xml:"ListPoliciesResult"`
	CommonResponse
}

// ListEntitiesForPolicyResponse is the response for ListEntitiesForPolicy action.
type ListEntitiesForPolicyResponse struct {
	XMLName                     xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListEntitiesForPolicyResponse"`
	ListEntitiesForPolicyResult struct {
		PolicyGroups []*iam.PolicyGroup `xml:"PolicyGroups>member"`
		PolicyUsers  []*iam.PolicyUser  `xml:"PolicyUsers>member"`
		PolicyRoles  []*iam.PolicyRole  `xml:"PolicyRoles>member"`
		IsTruncated  bool               `xml:"IsTruncated"`
	} `xml:"ListEntitiesForPolicyResult"`
	CommonResponse
}

// GetPolicyResponse is the response for GetPolicy action.
type GetPolicyResponse struct {
	XMLName         xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetPolicyResponse"`
	GetPolicyResult struct {
		Policy IAMPolicy `xml:"Policy"`
	} `xml:"GetPolicyResult"`
	CommonResponse
}

// ListPolicyVersionsResponse is the response for ListPolicyVersions action.
type ListPolicyVersionsResponse struct {
	XMLName                  xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListPolicyVersionsResponse"`
	ListPolicyVersionsResult struct {
		Versions    []*iam.PolicyVersion `xml:"Versions>member"`
		IsTruncated bool                 `xml:"IsTruncated"`
		Marker      string               `xml:"Marker,omitempty"`
	} `xml:"ListPolicyVersionsResult"`
	CommonResponse
}

// GetPolicyVersionResponse is the response for GetPolicyVersion action.
type GetPolicyVersionResponse struct {
	XMLName                xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetPolicyVersionResponse"`
	GetPolicyVersionResult struct {
		PolicyVersion iam.PolicyVersion `xml:"PolicyVersion"`
	} `xml:"GetPolicyVersionResult"`
	CommonResponse
}

// CreatePolicyVersionResponse is the response for CreatePolicyVersion action.
type CreatePolicyVersionResponse struct {
	XMLName                   xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreatePolicyVersionResponse"`
	CreatePolicyVersionResult struct {
		PolicyVersion iam.PolicyVersion `xml:"PolicyVersion"`
	} `xml:"CreatePolicyVersionResult"`
	CommonResponse
}

// DeletePolicyVersionResponse is the response for DeletePolicyVersion action.
type DeletePolicyVersionResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeletePolicyVersionResponse"`
	CommonResponse
}

// CreateUserResponse is the response for CreateUser action.
type CreateUserResponse struct {
	XMLName          xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreateUserResponse"`
	CreateUserResult struct {
		User IAMUser `xml:"User"`
	} `xml:"CreateUserResult"`
	CommonResponse
}

// DeleteUserResponse is the response for DeleteUser action.
type DeleteUserResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteUserResponse"`
	CommonResponse
}

// GetUserResponse is the response for GetUser action.
type GetUserResponse struct {
	XMLName       xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetUserResponse"`
	GetUserResult struct {
		User IAMUser `xml:"User"`
	} `xml:"GetUserResult"`
	CommonResponse
}

// UpdateUserResponse is the response for UpdateUser action.
type UpdateUserResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateUserResponse"`
	CommonResponse
}

// CreateAccessKeyResponse is the response for CreateAccessKey action.
type CreateAccessKeyResponse struct {
	XMLName               xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreateAccessKeyResponse"`
	CreateAccessKeyResult struct {
		AccessKey iam.AccessKey `xml:"AccessKey"`
	} `xml:"CreateAccessKeyResult"`
	CommonResponse
}

// PutUserPolicyResponse is the response for PutUserPolicy action.
type PutUserPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ PutUserPolicyResponse"`
	CommonResponse
}

// DeleteUserPolicyResponse is the response for DeleteUserPolicy action.
type DeleteUserPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteUserPolicyResponse"`
	CommonResponse
}

// AttachUserPolicyResponse is the response for AttachUserPolicy action.
type AttachUserPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ AttachUserPolicyResponse"`
	CommonResponse
}

// DetachUserPolicyResponse is the response for DetachUserPolicy action.
type DetachUserPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DetachUserPolicyResponse"`
	CommonResponse
}

// ListAttachedUserPoliciesResponse is the response for ListAttachedUserPolicies action.
type ListAttachedUserPoliciesResponse struct {
	XMLName                        xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListAttachedUserPoliciesResponse"`
	ListAttachedUserPoliciesResult struct {
		AttachedPolicies []*iam.AttachedPolicy `xml:"AttachedPolicies>member"`
		IsTruncated      bool                  `xml:"IsTruncated"`
		Marker           string                `xml:"Marker,omitempty"`
	} `xml:"ListAttachedUserPoliciesResult"`
	CommonResponse
}

// ListUserPoliciesResponse is the response for ListUserPolicies action.
type ListUserPoliciesResponse struct {
	XMLName                xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListUserPoliciesResponse"`
	ListUserPoliciesResult struct {
		PolicyNames []string `xml:"PolicyNames>member"`
		IsTruncated bool     `xml:"IsTruncated"`
		Marker      string   `xml:"Marker,omitempty"`
	} `xml:"ListUserPoliciesResult"`
	CommonResponse
}

// GetUserPolicyResponse is the response for GetUserPolicy action.
type GetUserPolicyResponse struct {
	XMLName             xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetUserPolicyResponse"`
	GetUserPolicyResult struct {
		UserName       string `xml:"UserName"`
		PolicyName     string `xml:"PolicyName"`
		PolicyDocument string `xml:"PolicyDocument"`
	} `xml:"GetUserPolicyResult"`
	CommonResponse
}

// ErrorResponse is the IAM error response format.
// AWS IAM uses a bare <RequestId> at root level for errors, not <ResponseMetadata>.
type ErrorResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ErrorResponse"`
	Error   struct {
		iam.ErrorDetails
		Type string `xml:"Type"`
	} `xml:"Error"`
	RequestId string `xml:"RequestId"`
}

// SetRequestId stores the request ID generated for the current HTTP request.
func (r *ErrorResponse) SetRequestId(requestID string) {
	r.RequestId = requestID
}

// Error represents an IAM API error with code and underlying error.
type Error struct {
	Code  string
	Error error
}

// Policies stores IAM policies (used for managed policy storage).
type Policies struct {
	Policies map[string]interface{} `json:"policies"`
}

// SetUserStatusResponse is the response for SetUserStatus action.
// This is a SeaweedFS extension to enable/disable users without deleting them.
type SetUserStatusResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ SetUserStatusResponse"`
	CommonResponse
}

// UpdateAccessKeyResponse is the response for UpdateAccessKey action.
type UpdateAccessKeyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateAccessKeyResponse"`
	CommonResponse
}

// GetAccessKeyLastUsedResponse is the response for GetAccessKeyLastUsed action.
type GetAccessKeyLastUsedResponse struct {
	XMLName                    xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetAccessKeyLastUsedResponse"`
	GetAccessKeyLastUsedResult struct {
		AccessKeyLastUsed iam.AccessKeyLastUsed `xml:"AccessKeyLastUsed"`
		UserName          *string               `xml:"UserName"`
	} `xml:"GetAccessKeyLastUsedResult"`
	CommonResponse
}

// ServiceAccountInfo contains service account details for API responses.
type ServiceAccountInfo struct {
	ServiceAccountId string  `xml:"ServiceAccountId"`
	ParentUser       string  `xml:"ParentUser"`
	Description      string  `xml:"Description,omitempty"`
	AccessKeyId      string  `xml:"AccessKeyId"`
	SecretAccessKey  *string `xml:"SecretAccessKey,omitempty"` // Only returned in Create response
	Status           string  `xml:"Status"`
	Expiration       *string `xml:"Expiration,omitempty"` // ISO 8601 format, nil = no expiration
	CreateDate       string  `xml:"CreateDate"`
}

// CreateServiceAccountResponse is the response for CreateServiceAccount action.
type CreateServiceAccountResponse struct {
	XMLName                    xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreateServiceAccountResponse"`
	CreateServiceAccountResult struct {
		ServiceAccount ServiceAccountInfo `xml:"ServiceAccount"`
	} `xml:"CreateServiceAccountResult"`
	CommonResponse
}

// DeleteServiceAccountResponse is the response for DeleteServiceAccount action.
type DeleteServiceAccountResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteServiceAccountResponse"`
	CommonResponse
}

// ListServiceAccountsResponse is the response for ListServiceAccounts action.
type ListServiceAccountsResponse struct {
	XMLName                   xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListServiceAccountsResponse"`
	ListServiceAccountsResult struct {
		ServiceAccounts []*ServiceAccountInfo `xml:"ServiceAccounts>member"`
		IsTruncated     bool                  `xml:"IsTruncated"`
	} `xml:"ListServiceAccountsResult"`
	CommonResponse
}

// GetServiceAccountResponse is the response for GetServiceAccount action.
type GetServiceAccountResponse struct {
	XMLName                 xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetServiceAccountResponse"`
	GetServiceAccountResult struct {
		ServiceAccount ServiceAccountInfo `xml:"ServiceAccount"`
	} `xml:"GetServiceAccountResult"`
	CommonResponse
}

// UpdateServiceAccountResponse is the response for UpdateServiceAccount action.
type UpdateServiceAccountResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateServiceAccountResponse"`
	CommonResponse
}

// CreateGroupResponse is the response for CreateGroup action.
type CreateGroupResponse struct {
	XMLName           xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreateGroupResponse"`
	CreateGroupResult struct {
		Group iam.Group `xml:"Group"`
	} `xml:"CreateGroupResult"`
	CommonResponse
}

// DeleteGroupResponse is the response for DeleteGroup action.
type DeleteGroupResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteGroupResponse"`
	CommonResponse
}

// UpdateGroupResponse is the response for UpdateGroup action.
type UpdateGroupResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateGroupResponse"`
	CommonResponse
}

// GetGroupResponse is the response for GetGroup action.
type GetGroupResponse struct {
	XMLName        xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetGroupResponse"`
	GetGroupResult struct {
		Group       iam.Group   `xml:"Group"`
		Users       []*iam.User `xml:"Users>member"`
		IsTruncated bool        `xml:"IsTruncated"`
		Marker      string      `xml:"Marker,omitempty"`
	} `xml:"GetGroupResult"`
	CommonResponse
}

// ListGroupsResponse is the response for ListGroups action.
type ListGroupsResponse struct {
	XMLName          xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListGroupsResponse"`
	ListGroupsResult struct {
		Groups      []*iam.Group `xml:"Groups>member"`
		IsTruncated bool         `xml:"IsTruncated"`
		Marker      string       `xml:"Marker,omitempty"`
	} `xml:"ListGroupsResult"`
	CommonResponse
}

// AddUserToGroupResponse is the response for AddUserToGroup action.
type AddUserToGroupResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ AddUserToGroupResponse"`
	CommonResponse
}

// RemoveUserFromGroupResponse is the response for RemoveUserFromGroup action.
type RemoveUserFromGroupResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ RemoveUserFromGroupResponse"`
	CommonResponse
}

// AttachGroupPolicyResponse is the response for AttachGroupPolicy action.
type AttachGroupPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ AttachGroupPolicyResponse"`
	CommonResponse
}

// DetachGroupPolicyResponse is the response for DetachGroupPolicy action.
type DetachGroupPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DetachGroupPolicyResponse"`
	CommonResponse
}

// ListAttachedGroupPoliciesResponse is the response for ListAttachedGroupPolicies action.
type ListAttachedGroupPoliciesResponse struct {
	XMLName                         xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListAttachedGroupPoliciesResponse"`
	ListAttachedGroupPoliciesResult struct {
		AttachedPolicies []*iam.AttachedPolicy `xml:"AttachedPolicies>member"`
		IsTruncated      bool                  `xml:"IsTruncated"`
		Marker           string                `xml:"Marker,omitempty"`
	} `xml:"ListAttachedGroupPoliciesResult"`
	CommonResponse
}

// PutGroupPolicyResponse is the response for PutGroupPolicy action.
type PutGroupPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ PutGroupPolicyResponse"`
	CommonResponse
}

// GetGroupPolicyResponse is the response for GetGroupPolicy action.
type GetGroupPolicyResponse struct {
	XMLName              xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetGroupPolicyResponse"`
	GetGroupPolicyResult struct {
		GroupName      string `xml:"GroupName"`
		PolicyName     string `xml:"PolicyName"`
		PolicyDocument string `xml:"PolicyDocument"`
	} `xml:"GetGroupPolicyResult"`
	CommonResponse
}

// DeleteGroupPolicyResponse is the response for DeleteGroupPolicy action.
type DeleteGroupPolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteGroupPolicyResponse"`
	CommonResponse
}

// ListGroupPoliciesResponse is the response for ListGroupPolicies action.
type ListGroupPoliciesResponse struct {
	XMLName                 xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListGroupPoliciesResponse"`
	ListGroupPoliciesResult struct {
		PolicyNames []string `xml:"PolicyNames>member"`
		IsTruncated bool     `xml:"IsTruncated"`
		Marker      string   `xml:"Marker,omitempty"`
	} `xml:"ListGroupPoliciesResult"`
	CommonResponse
}

// ListGroupsForUserResponse is the response for ListGroupsForUser action.
type ListGroupsForUserResponse struct {
	XMLName                 xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListGroupsForUserResponse"`
	ListGroupsForUserResult struct {
		Groups      []*iam.Group `xml:"Groups>member"`
		IsTruncated bool         `xml:"IsTruncated"`
		Marker      string       `xml:"Marker,omitempty"`
	} `xml:"ListGroupsForUserResult"`
	CommonResponse
}

// TagUserResponse is the response for TagUser action.
type TagUserResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ TagUserResponse"`
	CommonResponse
}

// UntagUserResponse is the response for UntagUser action.
type UntagUserResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UntagUserResponse"`
	CommonResponse
}

// ListUserTagsResponse is the response for ListUserTags action.
type ListUserTagsResponse struct {
	XMLName            xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListUserTagsResponse"`
	ListUserTagsResult struct {
		Tags        []*IAMTag `xml:"Tags>member"`
		IsTruncated bool      `xml:"IsTruncated"`
		Marker      string    `xml:"Marker,omitempty"`
	} `xml:"ListUserTagsResult"`
	CommonResponse
}

// IAMRole is the Role element returned by the role actions. ListRoles returns the
// roles without their tags, as AWS does.
type IAMRole struct {
	Path                     string  `xml:"Path"`
	RoleName                 string  `xml:"RoleName"`
	RoleId                   string  `xml:"RoleId"`
	Arn                      string  `xml:"Arn"`
	CreateDate               string  `xml:"CreateDate,omitempty"`
	AssumeRolePolicyDocument string  `xml:"AssumeRolePolicyDocument,omitempty"`
	Description              string  `xml:"Description,omitempty"`
	MaxSessionDuration       int64   `xml:"MaxSessionDuration,omitempty"`
	Tags                     IAMTags `xml:"Tags"`
}

// IAMAttachedPolicy is one element of ListAttachedRolePolicies.
type IAMAttachedPolicy struct {
	PolicyName string `xml:"PolicyName"`
	PolicyArn  string `xml:"PolicyArn"`
}

// CreateRoleResponse is the response for CreateRole.
type CreateRoleResponse struct {
	XMLName          xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ CreateRoleResponse"`
	CreateRoleResult struct {
		Role IAMRole `xml:"Role"`
	} `xml:"CreateRoleResult"`
	CommonResponse
}

// GetRoleResponse is the response for GetRole.
type GetRoleResponse struct {
	XMLName       xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetRoleResponse"`
	GetRoleResult struct {
		Role IAMRole `xml:"Role"`
	} `xml:"GetRoleResult"`
	CommonResponse
}

// ListRolesResponse is the response for ListRoles.
type ListRolesResponse struct {
	XMLName         xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListRolesResponse"`
	ListRolesResult struct {
		Roles       []*IAMRole `xml:"Roles>member"`
		IsTruncated bool       `xml:"IsTruncated"`
	} `xml:"ListRolesResult"`
	CommonResponse
}

// DeleteRoleResponse is the response for DeleteRole.
type DeleteRoleResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteRoleResponse"`
	CommonResponse
}

// UpdateAssumeRolePolicyResponse is the response for UpdateAssumeRolePolicy.
type UpdateAssumeRolePolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateAssumeRolePolicyResponse"`
	CommonResponse
}

// UpdateRoleResponse is the response for UpdateRole.
type UpdateRoleResponse struct {
	XMLName          xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateRoleResponse"`
	UpdateRoleResult struct{} `xml:"UpdateRoleResult"`
	CommonResponse
}

// UpdateRoleDescriptionResponse is the response for UpdateRoleDescription.
type UpdateRoleDescriptionResponse struct {
	XMLName                     xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UpdateRoleDescriptionResponse"`
	UpdateRoleDescriptionResult struct {
		Role IAMRole `xml:"Role"`
	} `xml:"UpdateRoleDescriptionResult"`
	CommonResponse
}

// AttachRolePolicyResponse is the response for AttachRolePolicy.
type AttachRolePolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ AttachRolePolicyResponse"`
	CommonResponse
}

// DetachRolePolicyResponse is the response for DetachRolePolicy.
type DetachRolePolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DetachRolePolicyResponse"`
	CommonResponse
}

// ListAttachedRolePoliciesResponse is the response for ListAttachedRolePolicies.
type ListAttachedRolePoliciesResponse struct {
	XMLName                        xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListAttachedRolePoliciesResponse"`
	ListAttachedRolePoliciesResult struct {
		AttachedPolicies []*IAMAttachedPolicy `xml:"AttachedPolicies>member"`
		IsTruncated      bool                 `xml:"IsTruncated"`
	} `xml:"ListAttachedRolePoliciesResult"`
	CommonResponse
}

// ListRolePoliciesResponse is the response for ListRolePolicies.
type ListRolePoliciesResponse struct {
	XMLName                xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListRolePoliciesResponse"`
	ListRolePoliciesResult struct {
		PolicyNames []string `xml:"PolicyNames>member"`
		IsTruncated bool     `xml:"IsTruncated"`
	} `xml:"ListRolePoliciesResult"`
	CommonResponse
}

// PutRolePolicyResponse is the response for PutRolePolicy.
type PutRolePolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ PutRolePolicyResponse"`
	CommonResponse
}

// GetRolePolicyResponse is the response for GetRolePolicy.
type GetRolePolicyResponse struct {
	XMLName             xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ GetRolePolicyResponse"`
	GetRolePolicyResult struct {
		RoleName       string `xml:"RoleName"`
		PolicyName     string `xml:"PolicyName"`
		PolicyDocument string `xml:"PolicyDocument"`
	} `xml:"GetRolePolicyResult"`
	CommonResponse
}

// DeleteRolePolicyResponse is the response for DeleteRolePolicy.
type DeleteRolePolicyResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ DeleteRolePolicyResponse"`
	CommonResponse
}

// TagRoleResponse is the response for TagRole.
type TagRoleResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ TagRoleResponse"`
	CommonResponse
}

// UntagRoleResponse is the response for UntagRole.
type UntagRoleResponse struct {
	XMLName xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ UntagRoleResponse"`
	CommonResponse
}

// ListRoleTagsResponse is the response for ListRoleTags.
type ListRoleTagsResponse struct {
	XMLName            xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListRoleTagsResponse"`
	ListRoleTagsResult struct {
		Tags        []*IAMTag `xml:"Tags>member"`
		IsTruncated bool      `xml:"IsTruncated"`
	} `xml:"ListRoleTagsResult"`
	CommonResponse
}

// ListInstanceProfilesForRoleResponse is the response for
// ListInstanceProfilesForRole.
type ListInstanceProfilesForRoleResponse struct {
	XMLName                           xml.Name `xml:"https://iam.amazonaws.com/doc/2010-05-08/ ListInstanceProfilesForRoleResponse"`
	ListInstanceProfilesForRoleResult struct {
		InstanceProfiles []string `xml:"InstanceProfiles>member"`
		IsTruncated      bool     `xml:"IsTruncated"`
	} `xml:"ListInstanceProfilesForRoleResult"`
	CommonResponse
}
