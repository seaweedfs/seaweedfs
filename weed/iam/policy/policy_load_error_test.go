package policy

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// policyFiler has the content of the files of the policy directory, or the error that
// reading one ends with.
type policyFiler struct {
	filer_pb.SeaweedFilerClient
	files map[string]any
	miss  error

	deadline time.Time // of the last lookup
}

func (f *policyFiler) withFilerClient(_ context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(f)
}

func (f *policyFiler) LookupDirectoryEntry(ctx context.Context, req *filer_pb.LookupDirectoryEntryRequest, _ ...grpc.CallOption) (*filer_pb.LookupDirectoryEntryResponse, error) {
	if err := ctx.Err(); err != nil {
		return nil, status.FromContextError(err).Err()
	}
	f.deadline, _ = ctx.Deadline()
	switch file := f.files[req.Name].(type) {
	case error:
		return nil, file
	case string:
		return &filer_pb.LookupDirectoryEntryResponse{Entry: &filer_pb.Entry{Name: req.Name, Content: []byte(file)}}, nil
	}
	return nil, f.miss
}

func TestEvaluateNeedsEveryPolicyThatExists(t *testing.T) {
	const (
		allow = `{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:*","Resource":"*"}]}`
		deny  = `{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:*","Resource":"*"}]}`
	)
	for name, config := range map[string]map[string]interface{}{"cached": nil, "not cached": {"noCache": true}} {
		t.Run(name, func(t *testing.T) {
			filer := &policyFiler{
				files: map[string]any{"allow.json": allow, "deny.json": deny},
				miss:  status.Error(codes.NotFound, filer_pb.ErrNotFound.Error()),
			}
			engine := NewPolicyEngine()
			require.NoError(t, engine.InitializeWithProvider(&PolicyEngineConfig{DefaultEffect: "Deny", StoreType: "filer", StoreConfig: config}, func() string { return "filer:8888" }))
			engine.SetFilerClient(filer.withFilerClient)
			evaluate := func(ctx context.Context, names ...string) (*EvaluationResult, error) {
				return engine.Evaluate(ctx, "", &EvaluationContext{
					Principal: "arn:aws:iam::111122223333:user/test",
					Action:    "s3:GetObject",
					Resource:  "arn:aws:s3:::docs/key",
				}, names, nil)
			}
			requireEffect := func(want Effect, ctx context.Context, names ...string) {
				t.Helper()
				result, err := evaluate(ctx, names...)
				require.NoError(t, err)
				require.Equal(t, want, result.Effect)
			}

			requireEffect(EffectAllow, context.Background(), "allow", "missing", "")
			// An older filer has no code for it.
			filer.miss = status.Error(codes.Unknown, filer_pb.ErrNotFound.Error())
			requireEffect(EffectAllow, context.Background(), "allow", "missing")

			for _, failure := range []any{
				status.Error(codes.Unavailable, "filer is down"),
				status.Error(codes.Unknown, "store read failed"),
				errors.New("no connection"),
				`{"Version":`,
			} {
				filer.files["deny.json"] = failure
				for _, names := range [][]string{{"allow", "deny"}, {"deny", "allow"}} {
					_, err := evaluate(context.Background(), names...)
					require.ErrorIs(t, err, ErrPolicyNotLoaded, "%v", failure)
				}
				// The file of an earlier release is not read in its place.
				filer.files["policy_deny.json"] = allow
				_, err := evaluate(context.Background(), "deny")
				require.ErrorIs(t, err, ErrPolicyNotLoaded, "%v", failure)
				delete(filer.files, "policy_deny.json")
			}
			filer.files["deny.json"] = deny

			closed, cancel := context.WithCancel(context.Background())
			cancel()
			requireEffect(EffectDeny, closed, "allow", "deny")

			// A policy that was deleted does not keep its users out.
			requireEffect(EffectDeny, context.Background(), "allow", "deny")
			delete(filer.files, "deny.json")
			engine.SetRuntimePolicies(nil)
			requireEffect(EffectAllow, context.Background(), "allow", "deny")
		})
	}
}

// A policy is read within one deadline, which the filers that are asked share.
func TestPolicyReadHasOneDeadline(t *testing.T) {
	filer := &policyFiler{files: map[string]any{"allow.json": `{"Version":"2012-10-17","Statement":[]}`}}
	store, err := NewFilerPolicyStore(nil, func() string { return "filer:8888" })
	require.NoError(t, err)

	var deadlines []time.Time
	store.filerClient = func(ctx context.Context, _ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
		deadline, ok := ctx.Deadline()
		require.True(t, ok)
		deadlines = append(deadlines, deadline)
		for range 2 {
			require.NoError(t, fn(filer))
			deadlines = append(deadlines, filer.deadline)
		}
		return nil
	}
	_, err = store.GetPolicy(context.Background(), "", "allow")
	require.NoError(t, err)
	require.Len(t, deadlines, 3)
	require.Equal(t, deadlines[0], deadlines[1])
	require.Equal(t, deadlines[0], deadlines[2])
}
