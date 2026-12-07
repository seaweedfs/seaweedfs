package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"strconv"
	"strings"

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

// stringJSONRequested reads an existing string selector even when parsing
// stops at an earlier error. Known option values are skipped, so a value
// containing "-o" cannot itself select output mode.
func stringJSONRequested(fs *flag.FlagSet, args []string) bool {
	return selectedStringOption(fs, args, "o", "text") == "json"
}

func selectedStringOption(fs *flag.FlagSet, args []string, selector, defaultValue string) string {
	mode := defaultValue
	for i := 0; i < len(args); i++ {
		a := args[i]
		if a == "--" {
			break
		}
		if !strings.HasPrefix(a, "-") {
			continue
		}
		name, value, equals := strings.Cut(strings.TrimLeft(a, "-"), "=")
		f := fs.Lookup(name)
		if f == nil {
			continue
		}
		boolFlag, ok := f.Value.(interface{ IsBoolFlag() bool })
		if !equals && !(ok && boolFlag.IsBoolFlag()) {
			if i+1 >= len(args) {
				continue
			}
			i++
			value = args[i]
		}
		if name == selector {
			mode = value
		}
	}
	return mode
}

func writeCLIJSONError(stdout, stderr io.Writer, failure *cliJSONError) {
	if err := json.NewEncoder(stdout).Encode(struct {
		Error *cliJSONError `json:"error"`
	}{failure}); err != nil {
		fmt.Fprintf(stderr, "JSON output: %v\n", err)
	}
}

// A local evidence-loading error has no remote outcome to infer. Preserve
// typed remote provenance when present, otherwise use the existing internal
// guard for a local read/serialization failure.
func cliJSONObservationFailure(err error, exit int) *cliJSONError {
	if _, listed := answer.ErrorKind(err); listed {
		return cliJSONFailure(err, answer.Shell, exit)
	}
	return cliJSONGuard("internal", err.Error(), answer.Shell, exit)
}

// Preserve unknown fields and integer identities exactly when an existing
// error reply is relayed. Successful receipts never enter this renderer.
func appendCLIJSONError(raw []byte, failure *cliJSONError) ([]byte, error) {
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(raw, &fields); err != nil {
		return nil, err
	}
	if fields == nil {
		return nil, fmt.Errorf("JSON error reply is not an object")
	}
	nested, err := json.Marshal(failure)
	if err != nil {
		return nil, err
	}
	fields["error"] = nested
	return json.Marshal(fields)
}

func chunkJSONReplyFailure(raw []byte, code, message string, retryable bool, exit int) ([]byte, error) {
	policy, check := answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(answer.Chunk, answer.Domain(code, retryable, message)))
	if check != nil {
		policy, _ = answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(answer.Chunk, answer.Guard("unsupported_error_code")))
	}
	return appendCLIJSONError(raw, newCLIJSONError(policy, message, exit))
}

func inspectionJSONRequested(line string) bool {
	words, _ := inspectionWords(line)
	mode := "text"
	// Match the inspection parser's existing exact -o selector, without adding
	// flag aliases. Only complete words before a malformed suffix participate.
	for i := 0; i < len(words); i++ {
		if words[i] == "-o" {
			i++
			if i < len(words) {
				mode = words[i]
			}
		}
	}
	return mode == "json"
}

// Consume option values exactly as the registered FlagSet does before using
// the selector for an early parse-error answer. A request ID is never a flag.
func jsonRequestedFor(fs *flag.FlagSet, args []string) bool {
	value := selectedStringOption(fs, args, "json", "false")
	if value == "" {
		return true
	}
	selected, err := strconv.ParseBool(value)
	return err == nil && selected
}
