package main

import (
	"bytes"
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func reservedRefusal() error {
	return lifecycleclient.WithReason(status.New(codes.FailedPrecondition, "injected"), lifecycleclient.ReasonVolumeIDReserved).Err()
}

// ops volume create has no JSON answer: the master's typed reason is one
// stable token on its stderr line (reason=<code>), the message and the exit
// kept; a refusal without a reason prints no token.
func TestOpsVolumeCreateCarriesTheMastersReasonAsOneToken(t *testing.T) {
	for _, c := range []struct {
		name  string
		err   error
		token string
	}{
		{"with a reason", reservedRefusal(), " reason=" + lifecycleclient.ReasonVolumeIDReserved + ":"},
		{"without a reason", status.Error(codes.FailedPrecondition, "injected"), ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			s := &createAndPlaceReceiver{failStep: "create", failErr: c.err}
			addr := serveCreateAndPlace(t, s)
			var out, errout bytes.Buffer
			code := run(createAndPlaceArgs(addr), &out, &errout)
			if code != 78 || !strings.Contains(errout.String(), "injected") {
				t.Fatalf("code=%d err=%q; want 78 with the message kept", code, &errout)
			}
			got := strings.Count(errout.String(), " reason=")
			switch {
			case c.token == "" && got != 0:
				t.Fatalf("a refusal without a reason printed a token: %q", &errout)
			case c.token != "" && (got != 1 || !strings.Contains(errout.String(), c.token)):
				t.Fatalf("stderr %q; want the one token %q", &errout, c.token)
			}
		})
	}
}

// ops chunk restore's JSON error answer carries the master's typed reason
// from the restore's create; the exit is the same as without one, and a
// refusal without a reason leaves the field out.
func TestOpsChunkRestoreJSONCarriesTheMastersReason(t *testing.T) {
	prev := restoreCreateRPC
	t.Cleanup(func() { restoreCreateRPC = prev })
	answer := func(err error) (int, chunkErrBody) {
		t.Helper()
		restoreCreateRPC = func(context.Context, string, *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
			return nil, err
		}
		var out, errout bytes.Buffer
		code := run([]string{"ops", "chunk", "restore", "--master", "127.0.0.1:1", "--source", "src", "--target", "gone", "--snapshot", "s1"}, &out, &errout)
		var body chunkErrBody
		if jerr := json.Unmarshal(bytes.TrimSpace(out.Bytes()), &body); jerr != nil {
			t.Fatalf("stdout %q is not the JSON error answer: %v", &out, jerr)
		}
		return code, body
	}
	plainExit, plain := answer(status.Error(codes.FailedPrecondition, "injected"))
	if plain.Reason != "" || strings.Contains(mustJSON(t, plain), `"reason"`) {
		t.Fatalf("a refusal without a reason: %+v; want no reason field", plain)
	}
	exit, body := answer(reservedRefusal())
	if body.Reason != lifecycleclient.ReasonVolumeIDReserved || exit != plainExit || body.Code != plain.Code {
		t.Fatalf("exit %d body %+v; want reason %s, exit %d and code %q as without a reason", exit, body, lifecycleclient.ReasonVolumeIDReserved, plainExit, plain.Code)
	}
}

func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
