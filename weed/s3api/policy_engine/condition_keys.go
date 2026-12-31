package policy_engine

import (
	"net/url"
	"slices"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
)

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

// CopySourceKey has the object that a request copies as its value, as bucket/key.
// CopySourceVersionKey has the version, if the request names one. No header has a slash in its
// name, so a client cannot set it.
const (
	CopySourceKey        = "s3:x-amz-copy-source"
	CopySourceVersionKey = CopySourceKey + "/versionId"
)

// escapeCharacters writes the characters that are special in a pattern so that they stand for
// themselves, and encodedCharacters does so for those that are percent-encoded.
var (
	escapeCharacters  = strings.NewReplacer("*", "${*}", "?", "${?}", "$", "${$}")
	encodedCharacters = strings.NewReplacer("%2A", "${*}", "%2a", "${*}", "%3F", "${?}", "%3f", "${?}",
		"%24", "${$}", "$%7B", "${$}{", "$%7b", "${$}{")
)

// normalizeCopySource normalizes a pattern as an object key, but not the names of its variables,
// which can be URLs.
func normalizeCopySource(pattern string) string {
	var normalized strings.Builder
	text := func(s string) {
		// Only the slash that the pattern begins with is dropped, not one after a variable.
		normalized.WriteString(s3_constants.NormalizeObjectKey("$" + s)[1:])
	}
	end := 0
	for _, at := range PolicyVariableRegex.FindAllStringIndex(pattern, -1) {
		text(pattern[end:at[0]])
		normalized.WriteString(pattern[at[0]:at[1]])
		end = at[1]
	}
	text(pattern[end:])
	return strings.TrimPrefix(normalized.String(), "/")
}

// CopySourcePatterns returns the values that a policy has for CopySourceKey in the form in
// which a request has it. A policy may write them as clients write the header: with a leading
// slash, or percent-encoded. One with a version is left out if the request is for another one;
// versions are those of the request, and like is whether the operator knows wildcards. expand
// returns the value of a policy variable.
func CopySourcePatterns(values, versions []string, like bool, expand func(string) string) []string {
	patterns := make([]string, 0, len(values))
	add := func(pattern string) {
		pattern, version, named := strings.Cut(pattern, "?versionId=")
		if named && !slices.ContainsFunc(versions, func(v string) bool {
			if like {
				return wildcard.MatchesExpandedWildcard(version, PolicyVariableRegex, expand, v, false)
			}
			return expand(version) == v
		}) {
			return
		}
		pattern = strings.TrimPrefix(pattern, "/")
		if at := PolicyVariableRegex.FindStringIndex(pattern); at != nil && at[0] == 0 {
			if source, slash := strings.CutPrefix(expand(pattern[:at[1]]), "/"); slash {
				pattern = escapeCharacters.Replace(source) + pattern[at[1]:]
			}
		}
		patterns = append(patterns, normalizeCopySource(pattern))
	}
	for _, value := range values {
		add(value)
		if decoded, err := url.PathUnescape(encodedCharacters.Replace(value)); err == nil && decoded != value {
			add(decoded)
		}
	}
	return patterns
}
