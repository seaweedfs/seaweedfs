package policy_engine

import (
	"fmt"
	"net/url"
	"slices"
	"strconv"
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
		LDAPUsernameKey,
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

// LDAPUsernameKey is the condition key with the name that an LDAP provider has for the
// user who logged in.
const LDAPUsernameKey = "ldap:username"

// ServerConditionKey reports whether only the server may set key, from the request or from what it
// knows of the caller, so a claim of that name must not fill it in. Of the aws: keys, only the
// tags, the user and some of the session come from the identity.
func ServerConditionKey(key string) bool {
	lower := strings.ToLower(key)
	for _, ns := range []string{"s3:", "s3vectors:", "s3tables:", "s3express:", "sts:"} {
		if strings.HasPrefix(lower, ns) {
			return true
		}
	}
	if !strings.HasPrefix(lower, "aws:") {
		return false
	}
	switch lower {
	case "aws:userid", "aws:username", "aws:sourceidentity", "aws:tokenissuetime":
		return false
	case "aws:principalaccount", "aws:principalarn", "aws:principaltype":
		return true
	}
	return !strings.HasPrefix(lower, "aws:principal") && !strings.HasPrefix(lower, "aws:multifactorauth")
}

// AddIdentityClaims adds the claims of the caller to the context that its policies are decided on:
// under their names, unless the key is the server's or has a value, and under jwt:<name>. A claim
// that is itself named jwt:<name> does not stand in for the claim of that name. is_admin as a bool
// is a flag of the gateway, not a claim, which would be text.
func AddIdentityClaims(requestContext, claims map[string]interface{}) {
	for name, value := range claims {
		if _, exists := requestContext[name]; !exists && !ServerConditionKey(name) {
			requestContext[name] = value
		}
	}
	for name, value := range claims {
		if flag, _ := value.(bool); flag && name == "is_admin" {
			continue
		}
		if !strings.HasPrefix(name, "jwt:") {
			requestContext["jwt:"+name] = value
		}
	}
}

// ClaimValues returns what a condition compares for a claim: its value, or those of a list.
func ClaimValues(claim interface{}) []string {
	switch v := claim.(type) {
	case nil:
		return nil
	case []string:
		return v
	case []interface{}:
		values := make([]string, len(v))
		for i, item := range v {
			values[i] = claimString(item)
		}
		return values
	}
	return []string{claimString(claim)}
}

// claimString writes a claim as text, and a number, which JSON has as a float64, without
// an exponent if it is a whole one.
func claimString(claim interface{}) string {
	if v, ok := claim.(float64); ok && v == float64(int64(v)) {
		return strconv.FormatInt(int64(v), 10)
	}
	return fmt.Sprintf("%v", claim)
}

// CopySourceKey has the object that a request copies as its value, as bucket/key.
// CopySourceVersionKey has the version, if the request names one, and CopySourceHeaderKey the
// header as the client sent it. No header has a slash in its name, so a client cannot set them.
const (
	CopySourceKey        = "s3:x-amz-copy-source"
	CopySourceVersionKey = CopySourceKey + "/versionId"
	CopySourceHeaderKey  = CopySourceKey + "/header"
)

// ComparesCopySourceHeader reports whether a condition on CopySourceKey is also compared with the
// header as sent, and the policy as written. That is where a match refuses the copy and there was
// none: a policy on the spelling of the header can refuse a copy, but not let one through.
func ComparesCopySourceHeader(operator string, deny, satisfied bool) bool {
	negated := strings.Contains(operator, "Not")
	return satisfied != deny && negated != deny
}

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

// cutCopySourceVersion splits a pattern where ParseCopySource splits a header, but not in the name
// of a variable. In a pattern with wildcards, an earlier question mark is one of them.
func cutCopySourceVersion(pattern string, like bool) (path, version string, named bool) {
	masked := maskVariables(pattern)
	path, query, named := strings.Cut(masked, "?versionId=")
	if !named || !like && strings.Contains(path, "?") {
		return pattern, "", false
	}
	if _, err := url.ParseQuery(query); err != nil {
		return pattern, "", false
	}
	version, _, _ = strings.Cut(query, "&")
	start := len(masked) - len(query)
	return pattern[:len(path)], pattern[start : start+len(version)], true
}

// percentDecoded returns a pattern as it is, and decoded if that is another one.
func percentDecoded(pattern string, unescape func(string) (string, error)) []string {
	if decoded, err := unescape(encodedCharacters.Replace(pattern)); err == nil && decoded != pattern {
		return []string{pattern, decoded}
	}
	return []string{pattern}
}

// CopySourcePatterns returns the values that a policy has for CopySourceKey in the form in
// which a request has it. A policy may write them as clients write the header: with a leading
// slash, or percent-encoded. One with a version is left out if the request is for another one;
// versions are those of the request. expand returns the value of a policy variable.
func CopySourcePatterns(operator string, values, versions []string, expand func(string) string) []string {
	like := strings.Contains(operator, "Like") || strings.Contains(operator, "Arn")
	ignoreCase := strings.Contains(operator, "IgnoreCase")
	matchesVersion := func(pattern string) bool {
		return slices.ContainsFunc(versions, func(version string) bool {
			if like {
				return wildcard.MatchesExpandedWildcard(pattern, PolicyVariableRegex, expand, version, ignoreCase)
			}
			expanded := expand(pattern)
			return expanded == version || ignoreCase && strings.EqualFold(expanded, version)
		})
	}
	patterns := make([]string, 0, len(values))
	for _, value := range values {
		path, version, named := cutCopySourceVersion(value, like)
		if named && !slices.ContainsFunc(percentDecoded(version, url.QueryUnescape), matchesVersion) {
			continue
		}
		for _, pattern := range percentDecoded(path, url.PathUnescape) {
			pattern = strings.TrimPrefix(pattern, "/")
			if at := PolicyVariableRegex.FindStringIndex(pattern); at != nil && at[0] == 0 {
				if source, slash := strings.CutPrefix(expand(pattern[:at[1]]), "/"); slash {
					pattern = escapeCharacters.Replace(source) + pattern[at[1]:]
				}
			}
			patterns = append(patterns, normalizeCopySource(pattern))
		}
	}
	return patterns
}
