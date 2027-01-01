package policy

import "context"

func (e *PolicyEngine) OtherConfigPolicies(ctx context.Context, policies map[string]*PolicyDocument) ([]string, error) {
	return e.filerStore().otherConfigPolicies(ctx, policies)
}
