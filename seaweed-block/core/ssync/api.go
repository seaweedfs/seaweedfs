// Package ssync defines the client-facing seam for slice-1 synchronization.
package ssync

import (
	"context"
	"errors"
)

// RequestID identifies a request within an attachment. Sequence numbers increase
// within the attachment and the original ID is kept when querying an outcome.
type RequestID struct {
	AttachmentGeneration uint64
	Sequence             uint64
}

// Request binds an ID to a volume incarnation and its parameters. Parameters
// holds the caller's canonical representation, including the empty value for a
// request with no parameters.
type Request struct {
	VolumeIncarnation string
	ID                RequestID
	Parameters        string
}

// Client submits ssync requests and queries their outcomes. Transport loss and
// context errors do not establish a terminal outcome.
type Client interface {
	// Submit can start a new execution for a current attachment.
	Submit(context.Context, Request) (Outcome, error)
	// Lookup is read-only and uses the original request binding. A terminal
	// outcome can be looked up after the attachment generation changes.
	Lookup(context.Context, Request) (Outcome, error)
}

// Outcomes describe an execution. Refusals and transport errors are returned
// separately as errors.
type Outcome interface {
	ssyncOutcome()
}

// Pending means the request was accepted and has no terminal outcome yet.
type Pending struct{}

// Success identifies the recorded frontier and that execution's receipt CAS
// generation. The frontier identifies coverage, not an addressable snapshot.
type Success struct {
	Frontier       uint64
	HeadGeneration uint64
}

// Failure is a recorded terminal failure whose fate has been resolved.
type Failure struct {
	Class FailureClass
}

func (Pending) ssyncOutcome() {}
func (Success) ssyncOutcome() {}
func (Failure) ssyncOutcome() {}

// FailureClass identifies the reason for a recorded terminal failure.
type FailureClass string

const (
	FailureMedia   FailureClass = "media"
	FailureFenced  FailureClass = "fenced"
	FailureDeleted FailureClass = "deleted"
	FailureStore   FailureClass = "store"
)

var (
	// ErrOldGeneration refuses new execution under an old attachment label.
	ErrOldGeneration = errors.New("ssync: old attachment generation")
	// ErrNotReady refuses admission when the volume is not ready to serve.
	ErrNotReady = errors.New("ssync: volume not ready")
	// ErrUnknown means no accept record was found. It does not establish cancellation.
	ErrUnknown = errors.New("ssync: outcome unknown")
	// ErrExpired refuses a request at or below the expiry watermark with no record.
	ErrExpired = errors.New("ssync: request expired")
	// ErrParameterMismatch refuses a different binding for an existing request.
	ErrParameterMismatch = errors.New("ssync: request binding mismatch")
)
