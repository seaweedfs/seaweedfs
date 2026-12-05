package wsclient

import (
	"context"
	"crypto/x509"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/auth/authtest"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
)

type failedWorkspaceRead struct {
	control.WorkspaceServiceClient
	err error
}

func (rpc failedWorkspaceRead) QueryWorkspace(context.Context, *control.WorkspaceVolume, ...grpc.CallOption) (*control.WorkspaceStatus, error) {
	return nil, rpc.err
}

func TestWorkspaceUsesSharedCredentialPolicies(t *testing.T) {
	ca := authtest.NewCA(t, "workspace")
	leaf := ca.Issue(t, "peer", time.Now().Add(time.Hour))
	_, trust := leaf.Cert.Verify(x509.VerifyOptions{Roots: x509.NewCertPool()})
	if trust == nil {
		t.Fatal("untrusted certificate verified")
	}
	dir := t.TempDir()
	_, local := link.ClientCredentials(link.TLSFiles{Cert: filepath.Join(dir, "missing"), Key: filepath.Join(dir, "key"), CA: filepath.Join(dir, "ca")}, "")
	if local == nil {
		t.Fatal("missing credentials accepted")
	}
	for _, row := range []struct {
		name    string
		err     error
		outcome Outcome
	}{
		{"trust", answer.Record(answer.Unsent, trust), OutcomeNotAuthorized},
		{"local", local, OutcomeRefusedLocally},
	} {
		t.Run(row.name, func(t *testing.T) {
			_, err := New(failedWorkspaceRead{err: row.err}).Show(context.Background(), "volume")
			if got := OutcomeOf(err); got != row.outcome {
				t.Fatalf("outcome=%v want=%v: %v", got, row.outcome, err)
			}
		})
	}
}

func TestReviewUnsentCallerCancellationIsNotMasterRefusal(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	err := classifyCode("forced move", answer.RecordContext(ctx, answer.Unsent, context.Canceled))
	if OutcomeOf(err) != OutcomeUnsent {
		t.Fatalf("no master answer: outcome=%v err=%v", OutcomeOf(err), err)
	}
}
