package sts

import (
	"encoding/json"
	"fmt"
	"strings"

	lru "github.com/hashicorp/golang-lru/v2"

	"github.com/seaweedfs/seaweedfs/weed/iam/policy"
)

// sessionPolicies has the session policies that were parsed last, by their text.
var sessionPolicies, _ = lru.New[string, *policy.PolicyDocument](1024)

// ParseSessionPolicy returns the document of a session policy, as a session has it. All
// requests of the session get the same document and must not change it.
func ParseSessionPolicy(policyJSON string) (*policy.PolicyDocument, error) {
	if document, ok := sessionPolicies.Get(policyJSON); ok {
		return document, nil
	}
	document := &policy.PolicyDocument{}
	if err := json.Unmarshal([]byte(policyJSON), document); err != nil {
		return nil, fmt.Errorf("invalid session policy JSON: %w", err)
	}
	if err := policy.ValidatePolicyDocument(document); err != nil {
		return nil, fmt.Errorf("invalid session policy document: %w", err)
	}
	sessionPolicies.Add(policyJSON, document)
	return document, nil
}

// NormalizeSessionPolicy validates and normalizes inline session policy JSON.
// It returns an empty string if the input is empty or whitespace.
func NormalizeSessionPolicy(policyJSON string) (string, error) {
	trimmed := strings.TrimSpace(policyJSON)
	if trimmed == "" {
		return "", nil
	}
	const maxSessionPolicySize = 2048
	if len(trimmed) > maxSessionPolicySize {
		return "", fmt.Errorf("session policy exceeds maximum size of %d characters", maxSessionPolicySize)
	}

	var submitted policy.SubmittedPolicy
	if err := json.Unmarshal([]byte(trimmed), &submitted); err != nil {
		return "", fmt.Errorf("invalid session policy JSON: %w", err)
	}
	if err := policy.ValidatePolicyDocument(&submitted.PolicyDocument); err != nil {
		return "", fmt.Errorf("invalid session policy document: %w", err)
	}
	if err := submitted.CheckResources(); err != nil {
		return "", fmt.Errorf("invalid session policy document: %w", err)
	}
	normalized, err := json.Marshal(&submitted.PolicyDocument)
	if err != nil {
		return "", fmt.Errorf("failed to normalize session policy: %w", err)
	}
	return string(normalized), nil
}
