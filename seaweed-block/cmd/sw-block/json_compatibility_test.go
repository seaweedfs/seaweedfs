package main

import (
	"context"
	"encoding/json"
	"net/http"
	"path"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestJSONForceMoveRequestIDIsNotAnOutputSelector(t *testing.T) {
	for _, row := range []struct {
		id   string
		json bool
	}{{"--json", false}, {"--json=false", true}} {
		t.Run(row.id, func(t *testing.T) {
			received := make(chan string, 1)
			f := &fakeWorkspace{status: wsHolder(), move: func(q *control.WorkspaceMove) (*control.WorkspaceGrant, error) {
				received <- q.GetRequestId()
				return wsGrant(q), nil
			}}
			addr, _ := startFakeWorkspace(t, f)
			extra := []string{"--confirm-forced", "vol@3"}
			if row.json {
				extra = append(extra, "--json")
			}
			extra = append(extra, "--request-id", row.id)
			code, out, diag := runCLI(forceMoveArgs(addr, extra...))
			if code != 0 {
				t.Fatalf("exit=%d %s %s", code, out, diag)
			}
			select {
			case id := <-received:
				if id != row.id {
					t.Fatalf("wire ID=%q want=%q", id, row.id)
				}
			default:
				t.Fatal("no received move")
			}
			var body map[string]json.RawMessage
			isJSON := json.Unmarshal([]byte(out), &body) == nil
			if isJSON != row.json {
				t.Fatalf("request value changed selected output: json=%v out=%s", row.json, out)
			}
			if row.json && string(body["move_id"]) != `"--json=false"` {
				t.Fatalf("returned identity changed: %s", out)
			}
		})
	}
}

func TestJSONChunkInputIgnoresLegacyErrorExtension(t *testing.T) {
	reply := `{"code":"bad_request","message":"typed refusal","retryable":false,"requestID":"original-id","error":"legacy detail","future":9007199254740993}`
	server, requests := chunkServer(t, http.StatusServiceUnavailable, reply)
	code, out, diag := runChunk("snapshot", "--volume", "v1", "--status-addr", server.URL, "--name", "s1", "--request-id", "original-id")
	assertJSONEntryFailure(t, code, out, diag, 2, "bad_request")
	var body map[string]json.RawMessage
	if err := json.Unmarshal([]byte(out), &body); err != nil {
		t.Fatal(err)
	}
	if len(*requests) != 1 || string(body["requestID"]) != `"original-id"` || string(body["code"]) != `"bad_request"` || string(body["future"]) != "9007199254740993" {
		t.Fatalf("typed body/identity changed: calls=%d %s", len(*requests), out)
	}
}

type finalConfirmationFailure struct {
	*manifestFixtureFiler
	heads   int
	failure error
}

func (f *finalConfirmationFailure) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	if name == layout.HeadName {
		f.heads++
		if f.heads == 2 {
			return nil, f.failure
		}
	}
	return f.manifestFixtureFiler.LookupEntry(ctx, dir, name)
}

func TestJSONVerifyFinalConfirmationFailureKeepsPartialFields(t *testing.T) {
	for _, kind := range []codes.Code{codes.Unavailable, codes.DeadlineExceeded} {
		t.Run(kind.String(), func(t *testing.T) {
			mem, _ := verifyCLIFixture(t)
			f := &finalConfirmationFailure{manifestFixtureFiler: mem, failure: status.Error(kind, "final confirmation failed")}
			dialChunkFiler = func(string) (chunkstore.Filer, func() error, error) { return f, func() error { return nil }, nil }
			code, out, diag := runVerifyBounded(t, 3*time.Second, "--volume", "v1", "--master", "m:1", "--chunk-filer", "f:1", "--timeout", "2s")
			assertJSONEntryFailure(t, code, out, diag, 1, "outcome_unknown")
			res := decodeVerify(t, out)
			if f.heads != 2 || res.Complete || res.Roots != 1 || res.Chunks != 2 || !strings.Contains(res.Incomplete, "final confirmation failed") {
				t.Fatalf("failed confirmation lost partial result: heads=%d result=%+v %s", f.heads, res, out)
			}
		})
	}
	t.Run("completed findings", func(t *testing.T) {
		mem, p := verifyCLIFixture(t)
		if err := mem.DeleteEntry(context.Background(), path.Dir(p), path.Base(p), nil); err != nil {
			t.Fatal(err)
		}
		code, out, diag := runVerifyBounded(t, 3*time.Second, "--volume", "v1", "--master", "m:1", "--chunk-filer", "f:1", "--timeout", "2s")
		res := decodeVerify(t, out)
		var body map[string]json.RawMessage
		if err := json.Unmarshal([]byte(out), &body); err != nil {
			t.Fatal(err)
		}
		if code != 3 || !res.Complete || len(res.Findings) != 1 || body["error"] != nil {
			t.Fatalf("completed finding changed: exit=%d %s %s", code, out, diag)
		}
	})
}

func TestJSONForceMoveTimeoutValueIsNotAnOutputSelector(t *testing.T) {
	for _, row := range []struct {
		name string
		args []string
		json bool
	}{
		{"text", []string{"--timeout", "--json"}, false},
		{"json", []string{"--json", "--timeout", "--json=false"}, true},
	} {
		t.Run(row.name, func(t *testing.T) {
			f := &fakeWorkspace{status: wsHolder()}
			addr, dials := startFakeWorkspace(t, f)
			code, out, diag := runCLI(forceMoveArgs(addr, row.args...))
			if code != 2 || *dials != 0 || f.total() != 0 || !strings.Contains(diag, "invalid value") {
				t.Fatalf("exit=%d dials=%d RPCs=%d stdout=%q stderr=%q", code, *dials, f.total(), out, diag)
			}
			if row.json {
				assertJSONEntryFailure(t, code, out, diag, 2, "bad_request")
			} else if out != "" {
				t.Fatalf("timeout value selected JSON: %q", out)
			}
		})
	}
}
