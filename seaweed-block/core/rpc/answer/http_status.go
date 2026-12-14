package answer

import (
	"fmt"
	"google.golang.org/grpc/codes"
	"net/http"
	"strconv"
)

// HTTPStatusFailure records a response the caller has decided is a failure.
// It does not decide whether a 404/409 is protocol state or an error.
func HTTPStatusFailure(status int, cause error) error {
	if cause == nil {
		cause = fmt.Errorf("HTTP %d", status)
	}
	// The response status belongs to this attempt; a nested body-read
	// failure cannot replace it. Keep outer operation records authoritative.
	kind := httpStatusKind(status)
	if _, listed := registry[key{PossiblyAdmitted, kind}]; !listed {
		// A proxy status outside the registry cannot establish the origin's
		// outcome. Use the canonical unknown policy for every wire contract;
		// keep the actual HTTP status and cause in the error chain.
		kind = rpcKindKey(codes.Unknown)
	}
	return &failure{phase: PossiblyAdmitted, kind: kind, cause: &httpStatusFailure{status: status, cause: cause}}
}

type httpStatusFailure struct {
	status int
	cause  error
}

func (f *httpStatusFailure) Error() string { return f.cause.Error() }
func (f *httpStatusFailure) Unwrap() error { return f.cause }

func httpStatusKind(status int) Kind { return Kind{Name: "http/" + strconv.Itoa(status)} }

// HTTP adapters supply status facts. These cells derive their policy from
// the same canonical rows as RPC; no adapter owns a parallel decision table.
func addHTTPStatusCells(registry map[key]Policy) {
	for status, rpc := range map[int]codes.Code{
		http.StatusBadRequest: codes.InvalidArgument, http.StatusUnauthorized: codes.Unauthenticated,
		http.StatusForbidden: codes.PermissionDenied, http.StatusNotFound: codes.NotFound,
		http.StatusMethodNotAllowed: codes.Unimplemented, http.StatusNotAcceptable: codes.InvalidArgument,
		http.StatusConflict: codes.FailedPrecondition, http.StatusGone: codes.NotFound,
		http.StatusPreconditionFailed: codes.FailedPrecondition, http.StatusRequestEntityTooLarge: codes.InvalidArgument,
		http.StatusUnsupportedMediaType: codes.InvalidArgument, http.StatusUnprocessableEntity: codes.InvalidArgument,
		http.StatusPreconditionRequired: codes.FailedPrecondition, http.StatusTooManyRequests: codes.ResourceExhausted,
		http.StatusInternalServerError: codes.Internal, http.StatusNotImplemented: codes.Unimplemented,
		http.StatusBadGateway: codes.Unavailable, http.StatusServiceUnavailable: codes.Unavailable,
		http.StatusGatewayTimeout: codes.DeadlineExceeded, http.StatusInsufficientStorage: codes.ResourceExhausted,
		http.StatusLoopDetected: codes.Internal,
	} {
		canonical := rpcKindKey(rpc)
		for cell, policy := range registry {
			if cell.kind != ForContract(cell.kind.Contract, canonical) {
				continue
			}
			if status == http.StatusUnauthorized {
				policy.Cure = "fix authentication credentials for the HTTP peer before retrying"
			}
			if status == http.StatusForbidden {
				policy.Cure = "fix the HTTP peer's access policy or the caller's credentials before retrying"
			}
			registry[key{cell.phase, ForContract(cell.kind.Contract, httpStatusKind(status))}] = policy
		}
	}
}
