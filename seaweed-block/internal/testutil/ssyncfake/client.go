// Package ssyncfake provides an ssync client for tests to script.
package ssyncfake

import (
	"context"

	"github.com/seaweedfs/seaweed-block/core/ssync"
)

// Client dispatches each operation to its test-supplied callback. Set a callback
// for each operation the test expects to receive.
type Client struct {
	SubmitFunc func(context.Context, ssync.Request) (ssync.Outcome, error)
	LookupFunc func(context.Context, ssync.Request) (ssync.Outcome, error)
}

var _ ssync.Client = Client{}

func (c Client) Submit(ctx context.Context, req ssync.Request) (ssync.Outcome, error) {
	return c.SubmitFunc(ctx, req)
}

func (c Client) Lookup(ctx context.Context, req ssync.Request) (ssync.Outcome, error) {
	return c.LookupFunc(ctx, req)
}
