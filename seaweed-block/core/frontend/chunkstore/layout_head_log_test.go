package chunkstore

import (
	"bytes"
	"context"
	"errors"
	"log"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

type lostHeadReplyFiler struct {
	Filer
	applied bool
	fault   error
}

func (f lostHeadReplyFiler) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, exclusive bool) error {
	if f.applied {
		if err := f.Filer.CreateEntry(ctx, dir, e, exclusive); err != nil {
			return err
		}
	}
	return f.fault
}

func (f lostHeadReplyFiler) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	if f.applied {
		if err := f.Filer.UpdateEntry(ctx, dir, e, expected); err != nil {
			return err
		}
	}
	return f.fault
}

func TestHeadWriteLostAnswerWarnsWithoutClaimingSuccess(t *testing.T) {
	for _, create := range []bool{true, false} {
		for _, applied := range []bool{true, false} {
			out := captureHeadWrites(t)
			s, _ := causeStore(t)
			ctx := context.Background()
			h := layout.Unclaimed(s.id, nil)
			if !create {
				if err := s.CreateHead(ctx, h, layout.CauseCreate); err != nil {
					t.Fatal(err)
				}
			}
			out.Reset()
			fault := errors.New("HEAD answer lost")
			s.f = lostHeadReplyFiler{Filer: s.f, applied: applied, fault: fault}
			var err error
			if create {
				err = s.CreateHead(ctx, h, layout.CauseCreate)
			} else {
				err = s.UpdateHead(ctx, 1, h, layout.CauseCommit)
			}
			if !errors.Is(err, fault) {
				t.Fatalf("error changed: %v", err)
			}
			line := out.String()
			if strings.Count(line, "outcome=unknown") != 1 || !strings.Contains(line, "level=WARN") || !strings.Contains(line, "expected_gen=") || !strings.Contains(line, "head_write=") || !strings.Contains(line, fault.Error()) || strings.Contains(line, "level=INFO") {
				t.Fatalf("create=%t applied=%t: %q", create, applied, line)
			}
			got, found, err := s.ReadHead(ctx)
			if err != nil || (create && found != applied) || (!create && got.Gen != 1+boolUint(applied)) {
				t.Fatalf("stored outcome: found=%t gen=%d err=%v", found, got.Gen, err)
			}
		}
	}
}

func boolUint(v bool) uint64 {
	if v {
		return 1
	}
	return 0
}

func captureHeadWrites(t *testing.T) *bytes.Buffer {
	t.Helper()
	var out bytes.Buffer
	old, flags := log.Writer(), log.Flags()
	log.SetOutput(&out)
	log.SetFlags(0)
	t.Cleanup(func() { log.SetOutput(old); log.SetFlags(flags) })
	return &out
}

func TestEverySuccessfulStoreHeadWriteLogsItsCensusCause(t *testing.T) {
	out := captureHeadWrites(t)
	ctx := context.Background()
	for _, cause := range layout.HeadWriteCauses {
		s, _ := causeStore(t)
		h := layout.Unclaimed(s.id, nil)
		var err error
		switch cause {
		case layout.CauseCreate:
			err = s.CreateHead(ctx, h, cause)
		case layout.CauseTombstone:
			h.State = layout.StateDeleted
			err = s.CreateDeletedHead(ctx, h, cause)
		default:
			if err := s.CreateHead(ctx, h, layout.CauseCreate); err != nil {
				t.Fatal(err)
			}
			out.Reset()
			err = s.UpdateHead(ctx, 1, h, cause)
		}
		if err != nil {
			t.Fatalf("%s: %v", cause, err)
		}
		line := out.String()
		if strings.Count(line, "HEAD write") != 1 || !strings.Contains(line, "level=INFO") || !strings.Contains(line, "head_write="+string(cause)) || !strings.Contains(line, "took_ms=") {
			t.Fatalf("%s: expected one INFO census line, got %q", cause, line)
		}
		out.Reset()
	}
}

func TestHeadWriteLogDoesNotClaimARefusedWrite(t *testing.T) {
	out := captureHeadWrites(t)
	s, _ := causeStore(t)
	ctx := context.Background()
	h := layout.Unclaimed(s.id, nil)
	if err := s.CreateHead(ctx, h, layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if err := s.CreateHead(ctx, h, layout.CauseCreate); !errors.Is(err, layout.ErrExists) {
		t.Fatalf("create conflict: %v", err)
	}
	if err := s.UpdateHead(ctx, 99, h, layout.CauseCommit); err == nil {
		t.Fatal("stale update accepted")
	}
	if out.Len() != 0 {
		t.Fatalf("refused writes claimed success: %s", out.String())
	}
}

func TestHeadSessionBeginAndCommitLogsKeepTheSameSession(t *testing.T) {
	out := captureHeadWrites(t)
	s, _, _ := layoutStoreFixture(t)
	ctx := context.Background()
	if err := s.CreateHead(ctx, layout.Unclaimed(s.id, nil), layout.CauseCreate); err != nil {
		t.Fatal(err)
	}
	me := layout.HolderID{Epoch: 1, Holder: "host/replica", ClaimID: "claim-a"}
	if _, err := layout.RunClaim(ctx, s, okClaimLease{}, me); err != nil {
		t.Fatal(err)
	}
	out.Reset()
	if _, err := layout.RunBegin(ctx, s, me, "session-a"); err != nil {
		t.Fatal(err)
	}
	root, _, err := layout.Build(map[uint64]layout.Ref{})
	if err != nil {
		t.Fatal(err)
	}
	name, raw, err := layout.NameRoot(root)
	if err != nil {
		t.Fatal(err)
	}
	if err := layout.EnsureObject(ctx, s, name.Path(), raw, "session-a"); err != nil {
		t.Fatal(err)
	}
	if _, err := layout.RunCommit(ctx, s, s, s.root, me, layout.CommitRequest{Session: "session-a", Next: map[uint64]layout.Ref{}, State: layout.StateLive}, layout.CauseCommit); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("want begin and commit lines: %q", out.String())
	}
	for i, cause := range []string{"session-begin", "commit"} {
		if !strings.Contains(lines[i], "head_write="+cause) || !strings.Contains(lines[i], `session="session-a"`) {
			t.Fatalf("lost session correlation: %q", lines[i])
		}
	}
}
