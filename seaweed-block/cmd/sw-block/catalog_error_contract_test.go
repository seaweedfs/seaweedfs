package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type unavailableCatalogRead struct{ *memChunkStore }

func (s unavailableCatalogRead) LookupEntry(context.Context, string, string) (*filerpb.Entry, error) {
	return nil, fmt.Errorf("chunkstore: lookup HEAD: %w", answer.Record(answer.Unsent, status.Error(codes.Unavailable, "connection refused")))
}

func TestOpsChunkCatalogUnavailableIsTyped(t *testing.T) {
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "unreachable", "daily")
	dialChunkFiler = func(string, link.TLSFiles) (chunkstore.Filer, func() error, error) {
		return unavailableCatalogRead{mem}, func() error { return nil }, nil
	}
	for _, command := range []string{"snapshots", "show"} {
		code, out, _ := runChunk(cliArgs(command, volArgs("volume", v))...)
		e := chunkErrorOut(t, out)
		if code != 75 || e.Code != chunkstore.CodeRemoteUnavailable || !e.Retryable {
			t.Fatalf("%s: exit=%d answer=%+v", command, code, e)
		}
	}
}

func TestSnapshotDeleteAbsentCLIUsesContractCodeAndKeepsReceipt(t *testing.T) {
	ctx := context.Background()
	mem := newMemChunkStore()
	useMemChunkStore(t, mem)
	v := cliVolume(t, mem, "absent-contract", "daily")
	cat, _ := chunkstore.NewBCatalog(mem, mem, defaultChunkPathCLI)
	st, _ := cat.Store(v)
	h, _, err := st.ReadHead(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap := h.Snapshots["daily"]
	snap.Gen = h.Gen + 1
	h.Version = layout.HeadVersion1
	h.Snapshots["daily"] = snap
	if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	args := cliArgs("snapshot-delete", volArgs("volume", v), []string{"--name", "missing", "--request-id", "absence"})
	for i := 0; i < 2; i++ {
		code, out, _ := runChunk(args...)
		e := chunkErrorOut(t, out)
		if code != chunkExitFailed || e.Code != chunkstore.CodeSnapshotNotFound || e.Retryable {
			t.Errorf("attempt %d: exit=%d answer=%+v", i, code, e)
		}
		op, found, err := st.ReadSnapshotOperation(ctx, "absence", "delete")
		if err != nil || !found || op.ErrorCode != "not_found" || op.State != "refused" || op.TargetGeneration == nil || *op.TargetGeneration != 0 {
			t.Fatalf("changed durable absence fact: %+v found=%v err=%v", op, found, err)
		}

		if i == 0 {
			// A later incarnation must not turn replay of the absence into a
			// successful deletion or change its captured zero generation.
			h, _, err = st.ReadHead(ctx)
			if err != nil {
				t.Fatal(err)
			}
			replacement := h.Snapshots["daily"]
			replacement.Gen = h.Gen + 1
			h.Snapshots["missing"] = replacement
			if err := st.UpdateHead(ctx, h.Gen, h, layout.CauseCommit); err != nil {
				t.Fatal(err)
			}
		} else {
			h, _, err = st.ReadHead(ctx)
			if err != nil || h.Snapshots["missing"].Gen == 0 {
				t.Fatalf("replay removed replacement: %+v %v", h, err)
			}
		}
	}
}

func TestCatalogTransportClassificationKeepsDefiniteAnswers(t *testing.T) {
	unavailable := status.Error(codes.Unavailable, "disconnected")
	for _, tc := range []struct {
		name  string
		err   error
		code  string
		retry bool
	}{
		{"wrapped", fmt.Errorf("lookup: %w", unavailable), "outcome_unknown", true},
		{"deadline", errors.Join(context.DeadlineExceeded, unavailable), "outcome_unknown", true},
		{"caller cancellation", errors.Join(context.Canceled, unavailable), "outcome_unknown", true},
		{"identity", errors.Join(layout.ErrIdentity, unavailable), "identity_mismatch", false},
		{"catalog", &chunkstore.CatalogError{Code: "outcome_unknown", Retryable: true, Err: unavailable}, "outcome_unknown", true},
		{"permission", status.Error(codes.PermissionDenied, "refused"), "not_authorized", false},
		{"unknown", errors.New("unexpected implementation error"), "internal", false},
		{"address syntax", &net.AddrError{Err: "missing port", Addr: "filer"}, "bad_request", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var out, diag bytes.Buffer
			exit := chunkResult("snapshots", nil, tc.err, &out, &diag)
			e := chunkErrorOut(t, out.String())
			wantExit := chunkExitFailed
			if tc.code == codeUnavailableCLI {
				wantExit = 75
			}
			if tc.code == "outcome_unknown" {
				wantExit = 3
			}
			if tc.code == "bad_request" {
				wantExit = 78
			}
			if tc.code == "not_authorized" {
				wantExit = 5
			}
			if exit != wantExit || e.Code != tc.code || e.Retryable != tc.retry {
				t.Fatalf("exit=%d answer=%+v", exit, e)
			}
		})
	}
}
