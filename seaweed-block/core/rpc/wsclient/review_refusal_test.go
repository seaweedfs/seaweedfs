package wsclient

import (
	"context"
	"errors"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestReviewWorkspaceRefusalPreservesOrigin(t *testing.T) {
	_, remote := New(failedWorkspaceRead{err: status.Error(codes.InvalidArgument, "server rejected volume")}).Show(context.Background(), "volume")
	local := classifyLocal("forced move", "bad_request", errors.New("invalid confirmation"))
	for _, row := range []struct {
		name string
		err  error
		want Outcome
	}{
		{"server", remote, OutcomeRefused},
		{"local", local, OutcomeRefusedLocally},
	} {
		t.Run(row.name, func(t *testing.T) {
			var classified *Error
			if !errors.As(row.err, &classified) || classified.PolicyExit != 2 || OutcomeOf(row.err) != row.want {
				t.Fatalf("outcome=%v want=%v err=%+v", OutcomeOf(row.err), row.want, row.err)
			}
		})
	}
}
