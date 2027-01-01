package policy_engine

import (
	"maps"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/iam"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// AnonymousPrincipal is the principal of a request without credentials.
const AnonymousPrincipal = "*"

// AnonymousArn is the ARN that the IAM API and the admin UI have for the anonymous identity.
// A policy can keep the anonymous caller out by it, but not let it in: public access is
// granted to AnonymousPrincipal, which is what the public access block looks for.
var AnonymousArn = iam.UserArn(s3_constants.AccountAnonymousId)

var anonymousValues = map[string]string{
	PrincipalArnKey:     AnonymousArn,
	"aws:username":      s3_constants.AccountAnonymousId,
	"aws:userid":        s3_constants.AccountAnonymousId,
	"aws:principaltype": "Anonymous",
}

// SatisfiedByAnonymous reports whether a condition on key holds for the anonymous caller.
// Its requests have no value for the key. The one in anonymousValues counts only where it
// keeps the caller out: where it makes a Deny match, or an Allow not match. satisfies
// evaluates the condition with a value, or on the request as it is if that is empty. known
// is false for other keys, and for a Null, which is about the request having no value.
func SatisfiedByAnonymous(operator, key string, deny bool, satisfies func(value string) bool) (satisfied, known bool) {
	value := anonymousValues[CanonicalConditionKey(key)]
	if value == "" || strings.Contains(operator, "Null") {
		return false, false
	}
	satisfied = satisfies("")
	if negated := strings.Contains(operator, "Not"); satisfied != deny && negated != deny {
		satisfied = satisfies(value)
	}
	return satisfied, true
}

// anonymousConditions checks the conditions that SatisfiedByAnonymous is for, and returns
// the other ones.
func (args *PolicyEvaluationArgs) anonymousConditions(conditions PolicyConditions, effect PolicyEffect) (others PolicyConditions, satisfied bool) {
	others = make(PolicyConditions, len(conditions))
	for operator, block := range conditions {
		others[operator] = maps.Clone(block)
		for key, expected := range block {
			satisfied, known := SatisfiedByAnonymous(operator, key, effect == PolicyEffectDeny, func(value string) bool {
				values := args.Conditions
				if value != "" {
					values = map[string][]string{}
					maps.Copy(values, args.Conditions)
					values[CanonicalConditionKey(key)] = []string{value}
				}
				return evaluateConditions(PolicyConditions{operator: {key: expected}}, values, args.ObjectEntry, args.Claims, nil, effect)
			})
			if !known {
				continue
			}
			if !satisfied {
				return nil, false
			}
			delete(others[operator], key)
		}
	}
	return others, true
}
