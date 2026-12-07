package main

import (
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/wsclient"
)

// cliJSONError is additive: legacy result fields and the process exit remain
// owned by the command. It renders an already-selected shared policy.
type cliJSONError struct {
	Code      string `json:"code"`
	Retryable bool   `json:"retryable"`
	Message   string `json:"message"`
	ExitCode  int    `json:"exit_code"`
}

func newCLIJSONError(policy answer.Policy, message string, exit int) *cliJSONError {
	if message == "" {
		message = policy.Cure
	}
	return &cliJSONError{Code: policy.Code, Retryable: policy.Retryable, Message: message, ExitCode: exit}
}

func cliJSONFailure(err error, contract answer.Contract, exit int) *cliJSONError {
	if contract == answer.Workspace {
		if selected, ok := wsclient.PolicyOf(err); ok {
			return newCLIJSONError(selected, err.Error(), exit)
		}
	}
	policy, detail := operatorAnswer(err, contract)
	return newCLIJSONError(policy, detail.Error(), exit)
}

func cliJSONGuard(code, message string, contract answer.Contract, exit int) *cliJSONError {
	policy, check := answer.Lookup(answer.Unsent, answer.ForContract(contract, answer.Guard(code)))
	if check != nil {
		policy, _ = answer.Lookup(answer.Unsent, answer.ForContract(contract, answer.Guard("unsupported_error_code")))
		message += "; " + check.Error()
	}
	return newCLIJSONError(policy, message, exit)
}
