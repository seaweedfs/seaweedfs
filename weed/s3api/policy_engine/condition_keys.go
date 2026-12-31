package policy_engine

import "strings"

// conditionKeys maps the lowercase name of a condition key to the spelling that
// its value is stored under. After a name with a slash comes a tag key.
var conditionKeys = make(map[string]string)

func init() {
	for _, name := range []string{
		"aws:CurrentTime",
		"aws:FederatedProvider",
		"aws:PrincipalAccount",
		"aws:PrincipalArn",
		"aws:PrincipalServiceName",
		"aws:PrincipalTag/",
		"aws:principaltype",
		"aws:Referer",
		"aws:RequestTag/",
		"aws:RequestTime",
		"aws:ResourceTag/",
		"aws:SecureTransport",
		"aws:SourceIp",
		"aws:TagKeys",
		"aws:UserAgent",
		"aws:userid",
		"aws:username",
		"s3:authType",
		"s3:delimiter",
		"s3:if-match",
		"s3:if-none-match",
		"s3:max-keys",
		objectLockLegalHoldKey,
		objectLockModeKey,
		objectLockRemainingDaysKey,
		objectLockRetainUntilKey,
		"s3:ObjectCreationOperation",
		"s3:prefix",
		"s3:RequestMethod",
		"s3:VersionId",
		ExistingObjectTagPrefix,
		RequestObjectTagPrefix,
		RequestObjectTagKeys,
		"s3:signatureAge",
		"s3:signatureversion",
		"s3:TlsVersion",
		"s3tables:KMSKeyArn",
		"s3tables:namespace",
		"s3tables:SSEAlgorithm",
		"s3tables:StorageClass",
		"s3tables:TableBucketTag/",
		"s3tables:tableBucketName",
		"s3tables:tableName",
		"s3vectors:VectorBucketTag/",
		"sts:DurationSeconds",
		"sts:ExternalId",
		"sts:RoleSessionName",
	} {
		conditionKeys[strings.ToLower(name)] = name
	}
}

// CanonicalConditionKey returns the spelling that the value of a condition key
// is stored under. Key names are not case-sensitive. A tag key in the name is
// left as it is: objects can have two tags that differ only in case.
func CanonicalConditionKey(key string) string {
	name, tagKey := key, ""
	if i := strings.IndexByte(key, '/'); i >= 0 {
		name, tagKey = key[:i+1], key[i+1:]
	}
	lower := strings.ToLower(name)
	if canonical, ok := conditionKeys[lower]; ok {
		return canonical + tagKey
	}
	if strings.HasPrefix(lower, "s3:x-amz-") {
		return lower + tagKey // a request header
	}
	return key
}
