package answer_test

import (
	"context"
	"crypto/x509"
	"errors"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestCanonicalExitProjectionGrid(t *testing.T) {
	cert := serverCertificate(t, time.Now().Add(-time.Hour), time.Now().Add(time.Hour))
	leaf, err := x509.ParseCertificate(cert.Certificate[0])
	if err != nil {
		t.Fatal(err)
	}
	_, trust := leaf.Verify(x509.VerifyOptions{Roots: x509.NewCertPool()})
	_, missing := os.ReadFile(filepath.Join(t.TempDir(), "absent-key"))
	_, badAddress := net.DialTimeout("tcp", "127.0.0.1", time.Second)
	ctx, cancel := context.WithTimeout(context.Background(), -time.Second)
	defer cancel()
	for _, row := range []struct {
		name  string
		err   error
		phase answer.Phase
		exit  int
	}{
		{"unsent", refusedDial(t), answer.Unsent, 75},
		{"unknown", resetConnection(t), answer.PossiblyAdmitted, 3},
		{"trust", trust, answer.Unsent, 5},
		{"local-credential", answer.LocalCredential(missing), answer.Unsent, 78},
		{"local-configuration", answer.LocalConfiguration(badAddress), answer.Unsent, 78},
		{"canceled", canceledCall(t), answer.Unsent, 1},
		{"caller-deadline", answer.RecordContext(ctx, answer.Unsent, ctx.Err()), answer.Unsent, 1},
		{"readout-unproven", status.Error(codes.DataLoss, "unproven"), answer.PossiblyAdmitted, 4},
	} {
		for _, contract := range []answer.Contract{"", answer.Chunk, answer.ChunkVerify, answer.Workspace, answer.VolumeCreate, answer.VolumeResolve, answer.Cluster, answer.Restore, answer.Failover, answer.VolumeJob, answer.VolumeStop, answer.VolumePlacement, answer.Shell, answer.Ops} {
			t.Run(string(contract)+"/"+row.name, func(t *testing.T) {
				got, check := answer.PolicyOf(answer.Record(row.phase, row.err), contract)
				want := row.exit
				if contract == answer.ChunkVerify && row.name == "unknown" {
					want = 1
				}
				if contract == answer.Failover && (row.name == "unsent" || row.name == "caller-deadline") {
					want = 3
				}
				if (contract == answer.VolumeCreate || contract == answer.VolumeResolve) && row.name == "unknown" {
					want = 75
				}
				if (contract == answer.VolumeCreate || contract == answer.VolumeResolve) && row.name == "trust" {
					want = 78
				}
				if check != nil || got.Exit != want {
					t.Fatalf("policy=%+v wantExit=%d check=%v", got, want, check)
				}
				if row.name == "unknown" && contract != answer.ChunkVerify && got.Retry != answer.Recover {
					t.Fatalf("legacy exit weakened recovery: %+v", got)
				}
			})
		}
	}
}

func TestEveryLegacyExitHasADocumentedGridRow(t *testing.T) {
	expired, cancel := context.WithTimeout(context.Background(), -time.Second)
	defer cancel()
	expected := []struct {
		contract answer.Contract
		err      error
		phase    answer.Phase
		exit     int
	}{
		{answer.Failover, answer.Record(answer.Unsent, refusedDial(t)), answer.Unsent, 3},
		{answer.Failover, answer.RecordContext(expired, answer.Unsent, expired.Err()), answer.Unsent, 3},
		{answer.ChunkVerify, resetConnection(t), answer.PossiblyAdmitted, 1},
		{answer.VolumeCreate, status.Error(codes.InvalidArgument, "server refused"), answer.PossiblyAdmitted, 78},
		{answer.VolumeResolve, status.Error(codes.InvalidArgument, "server refused"), answer.PossiblyAdmitted, 78},
		{answer.VolumeCreate, resetConnection(t), answer.PossiblyAdmitted, 75},
		{answer.VolumeCreate, status.Error(codes.AlreadyExists, "same target"), answer.PossiblyAdmitted, 78},
		{answer.VolumeCreate, status.Error(codes.FailedPrecondition, "format"), answer.PossiblyAdmitted, 78},
		{answer.VolumeCreate, status.Error(codes.PermissionDenied, "role"), answer.PossiblyAdmitted, 78},
		{answer.VolumeResolve, resetConnection(t), answer.PossiblyAdmitted, 75},
		{answer.VolumeResolve, status.Error(codes.NotFound, "missing volume"), answer.PossiblyAdmitted, 78},
		{answer.VolumeResolve, status.Error(codes.FailedPrecondition, "identity"), answer.PossiblyAdmitted, 78},
		{answer.VolumeResolve, status.Error(codes.PermissionDenied, "role"), answer.PossiblyAdmitted, 78},
		{answer.Cluster, status.Error(codes.FailedPrecondition, "HOST_HOLDS_WORK"), answer.PossiblyAdmitted, 2},
	}
	legacy := answer.LegacyExits()
	if len(legacy) != len(expected)+1 {
		t.Fatalf("new legacy row needs an independent control: %d != %d", len(legacy), len(expected)+1)
	}
	// cut_busy is pinned separately below through its typed domain registry row.
	legacy = legacy[1:]
	for i, row := range legacy {
		want := expected[i]
		if row.Command != want.contract || row.Reason == "" || row.RemovedIn != "v1.2" {
			t.Fatalf("row%d lacks compatibility contract: %+v", i, row)
		}
		if _, err := os.Stat(filepath.Join("..", "..", "..", filepath.FromSlash(row.Source))); err != nil {
			t.Fatalf("legacy source: %v", err)
		}
		got, check := answer.PolicyOf(answer.Record(want.phase, want.err), want.contract)
		if check != nil || got.Exit != want.exit || got.Exit != row.Exit {
			t.Fatalf("row%d %+v check=%v", i, got, check)
		}
	}
	if _, err := answer.PolicyOf(answer.Record(answer.Unsent, errors.New("unlisted")), answer.Ops); err == nil {
		t.Fatal("projection invented an unlisted policy")
	}
}

func TestTypedRemoteUnavailableRespectsRetryable(t *testing.T) {
	for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
		for _, retryable := range []bool{false, true} {
			p, err := answer.Lookup(phase, answer.ForContract(answer.Chunk, answer.Domain("remote_unavailable", retryable, "definite server answer")))
			want := 1
			if retryable {
				want = 75
			}
			if err != nil || p.Exit != want || p.Retryable != retryable {
				t.Fatalf("phase=%s retryable=%t policy=%+v error=%v", phase, retryable, p, err)
			}
		}
	}
}

func TestNonRetryableServerAnswerNeverInvitesTemporaryRetry(t *testing.T) {
	for _, contract := range []answer.Contract{answer.Chunk, answer.ChunkVerify, answer.Workspace, answer.VolumeCreate, answer.VolumeResolve, answer.Cluster, answer.Restore, answer.Failover, answer.VolumeJob, answer.VolumeStop, answer.VolumePlacement, answer.Shell, answer.Ops} {
		for _, code := range []string{"remote_unavailable", "outcome_unknown", "not_admitted"} {
			p, err := answer.Lookup(answer.PossiblyAdmitted, answer.ForContract(contract, answer.Domain(code, false, "server refuses retry")))
			if err != nil || p.Retryable || p.Exit == 75 {
				t.Errorf("contract=%s code=%s policy=%+v error=%v", contract, code, p, err)
			}
		}
	}
}

func TestCutBusyHasItsOwnLegacyExitClass(t *testing.T) {
	found := false
	for _, row := range answer.LegacyExits() {
		if row.Command == answer.Chunk && row.Class == "cut_busy" && row.Exit == 4 {
			found = true
			if row.Reason == "" || row.RemovedIn != "v1.2" {
				t.Fatalf("cut_busy lacks compatibility metadata: %+v", row)
			}
			if _, err := os.Stat(filepath.Join("..", "..", "..", filepath.FromSlash(row.Source))); err != nil {
				t.Fatalf("cut_busy source: %v", err)
			}
		}
	}
	if !found {
		t.Fatal("documented cut_busy=4 needs a distinct compatibility row")
	}
	for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
		p, err := answer.Lookup(phase, answer.ForContract(answer.Chunk, answer.Domain("cut_busy", true, "another cut owns the slot")))
		if err != nil || p.Code != "cut_busy" || p.Exit != 4 || !p.Retryable || p.Retry != answer.Resend {
			t.Fatalf("phase=%s policy=%+v err=%v", phase, p, err)
		}
	}
}

func TestUnreadableChunkConflictIsDefiniteRetryableRefusal(t *testing.T) {
	for _, phase := range []answer.Phase{answer.Unsent, answer.PossiblyAdmitted} {
		p, err := answer.Lookup(phase, answer.ForContract(answer.Chunk, answer.ChunkConflictRefusal))
		if err != nil || p.Code != "not_admitted" || !p.Retryable || p.Retry != answer.Resend || p.Exit != 75 {
			t.Fatalf("phase=%s policy=%+v err=%v", phase, p, err)
		}
		if _, err := answer.Lookup(phase, answer.ForContract(answer.Workspace, answer.ChunkConflictRefusal)); err == nil {
			t.Fatal("chunk-route refusal proof leaked to another contract")
		}
	}
}
