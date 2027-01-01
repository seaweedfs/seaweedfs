package policy

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/policy_engine"
)

// What a Resource names, a NotResource leaves out, in both policy engines: the ARN with
// the account of the server, without one, or with the placeholder, and not the one with
// another account.
func TestResourceAccountInBothEngines(t *testing.T) {
	const own = "111122223333"
	engine := newMemoryPolicyEngine(t)
	s3Engine := policy_engine.NewPolicyEngine()

	type target struct {
		action, prefix, name string
		forAllRoles          bool
	}
	for _, target := range []target{
		{"sts:GetFederationToken", "arn:aws:sts::", "federated-user/app", false},
		{"sts:AssumeRole", "arn:aws:iam::", "user/app", true},
		{"sts:AssumeRole", "arn:aws:iam::", "role/app", true},
	} {
		asked := target.prefix + own + ":" + target.name
		for pattern, named := range map[string]bool{
			target.prefix + own + ":" + target.name:            true,
			target.prefix + ":" + target.name:                  true,
			target.prefix + target.name:                        true,
			target.prefix + "000000000000:" + target.name:      true,
			target.prefix + "*:" + target.name:                 true,
			target.prefix + own + ":*":                         true,
			"*":                                                true,
			target.prefix + "999999999999:" + target.name:      false,
			target.prefix + "999999999999:*":                   false,
			target.prefix + own + ":" + target.name + "2":      false,
			target.prefix + "${aws:username}:" + target.name:   false,
			strings.ToUpper(target.prefix) + ":" + target.name: false,
			"arn:aws:s3:::*":                                   false,
		} {
			for _, effect := range []string{"Allow", "Deny"} {
				for _, element := range []string{"Resource", "NotResource"} {
					text := `{"Version":"2012-10-17","Statement":[{"Effect":"` + effect + `","Action":"` + target.action + `","` + element + `":"` + pattern + `"}]}`
					want := named == (element == "Resource")
					if element == "NotResource" && effect == "Allow" && strings.Contains(pattern, "${") {
						want = false // a variable without a value
					}
					if strings.HasPrefix(pattern, "ARN:") {
						want = effect == "Deny" // refused in a new policy
					}

					var document PolicyDocument
					if err := json.Unmarshal([]byte(text), &document); err != nil {
						t.Fatal(err)
					}
					result, err := engine.EvaluatePolicyDocument(context.Background(), &EvaluationContext{
						Action: target.action, Resource: asked, RequestContext: map[string]interface{}{},
					}, "p", &document, EffectDeny)
					if err != nil {
						t.Fatal(err)
					}
					// This engine has a Deny of assuming roles hold for every role.
					wantHere := want || target.forAllRoles && effect == "Deny" && element == "Resource"
					if got := len(result.MatchingStatements) > 0; got != wantHere {
						t.Errorf("IAM engine: %s on %s: %v", text, asked, got)
					}

					if err := s3Engine.SetBucketPolicy("p", text); err != nil {
						t.Fatal(err)
					}
					got := s3Engine.EvaluatePolicy("p", &policy_engine.PolicyEvaluationArgs{Action: target.action, Resource: asked}) != policy_engine.PolicyResultIndeterminate
					if got != want {
						t.Errorf("S3 engine: %s on %s: %v", text, asked, got)
					}
				}
			}
		}
	}
}
