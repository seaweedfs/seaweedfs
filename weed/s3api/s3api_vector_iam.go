package s3api

import (
	"context"
	"net/http"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/iam/integration"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

func (s3a *S3ApiServer) EvaluateIAMPolicy(r *http.Request, action, resource string, policyContext *s3tables.PolicyContext) (allowed, denied bool) {
	identity, _ := s3_constants.GetIdentityFromContext(r).(*Identity)
	if identity == nil || s3a.iam == nil {
		return false, false
	}
	conditions := make(map[string][]string)
	for key, value := range policyContext.ResourceTags {
		conditions["aws:ResourceTag/"+key] = []string{value}
	}
	bucketTagKey := "s3vectors:VectorBucketTag/"
	tables := strings.HasPrefix(action, "s3tables:")
	if tables {
		bucketTagKey = "s3tables:TableBucketTag/"
	}
	for key, value := range policyContext.TableBucketTags {
		conditions[bucketTagKey+key] = []string{value}
	}
	if tables {
		for key, value := range map[string]string{
			"s3tables:namespace":       policyContext.Namespace,
			"s3tables:tableName":       policyContext.TableName,
			"s3tables:tableBucketName": policyContext.TableBucketName,
			"s3tables:SSEAlgorithm":    policyContext.SSEAlgorithm,
			"s3tables:KMSKeyArn":       policyContext.KMSKeyArn,
			"s3tables:StorageClass":    policyContext.StorageClass,
		} {
			if value != "" {
				conditions[key] = []string{value}
			}
		}
	}
	for key, value := range policyContext.RequestTags {
		conditions["aws:RequestTag/"+key] = []string{value}
	}
	if len(policyContext.TagKeys) > 0 {
		conditions["aws:TagKeys"] = policyContext.TagKeys
	}
	r = r.WithContext(context.WithValue(r.Context(), vectorIAMConditionsKey{}, conditions))

	if policyContext.StatedDenyOnly {
		r = r.WithContext(integration.WithStatedDenyOnly(r.Context()))
	}

	result := s3a.iam.evaluateAttachedIAMPolicies(r, identity, Action(action), resource, "")
	denied = result == attachedIAMPolicyDeny || s3a.iam.isActionExplicitlyDeniedByIAM(r, identity, buildPrincipalARN(identity, r), action, resource)
	if denied {
		return false, true
	}
	// S3 Tables keeps a session's owner and table bucket policy grants, so a
	// session whose role does not allow the action is not refused here.
	if !tables && s3a.iam.authorizationRoute(r, identity) == authorizeViaIAMIntegration {
		allowed = s3a.iam.VerifyActionPermission(r, identity, Action(action), resource, "") == s3err.ErrNone
		return allowed, hasSessionToken(r) && !allowed
	}
	return result == attachedIAMPolicyAllow && identity.allowsPermissionBoundary(r, Action(action), resource, ""), false
}

type vectorIAMConditionsKey struct{}

func vectorIAMConditions(r *http.Request) map[string][]string {
	conditions, _ := r.Context().Value(vectorIAMConditionsKey{}).(map[string][]string)
	return conditions
}
