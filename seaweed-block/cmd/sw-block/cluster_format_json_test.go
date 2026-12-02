package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"reflect"
	"sort"
	"testing"

	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// finalize-format's answer is typed: exit 0 for finalized or already, 2 for
// a refusal, 75 for a transient failure (the master unreachable), 1 for any
// other failure (a failed durable write included); --json prints the same
// keys for every outcome, and a refusal lists each refused host from the
// master's typed metadata, never from its message text.
func TestClusterFinalizeFormatTypedAnswer(t *testing.T) {
	refused := lifecycleclient.WithReasonMetadata(status.New(codes.FailedPrecondition, "message text a script must not parse"),
		lifecycleclient.ReasonFormatHostsTooOld, map[string]string{
			lifecycleclient.HostMetadataPrefix + "node-c": "no report",
			lifecycleclient.HostMetadataPrefix + "node-b": "process 10.0.0.2:1 of v1 (reads level 0)",
		}).Err()
	for _, tc := range []struct {
		name     string
		resp     *control.FinalizeFormatResponse
		err      error
		dialErr  error
		exit     int
		result   string
		reason   string
		hosts    []finalizeHost
		levelOut uint32
	}{
		{name: "finalized", resp: &control.FinalizeFormatResponse{FormatLevel: 1}, exit: 0, result: "finalized", levelOut: 1},
		{name: "already", resp: &control.FinalizeFormatResponse{FormatLevel: 1, Already: true}, exit: 0, result: "already", levelOut: 1},
		{name: "refused", err: refused, exit: 2, result: "refused", reason: lifecycleclient.ReasonFormatHostsTooOld,
			hosts: []finalizeHost{{"node-b", "process 10.0.0.2:1 of v1 (reads level 0)"}, {"node-c", "no report"}}},
		{name: "unreachable", err: status.Error(codes.Unavailable, "connection refused"), exit: 75, result: "unavailable", reason: "Unavailable"},
		{name: "deadline", err: status.Error(codes.DeadlineExceeded, "context deadline exceeded"), exit: 75, result: "unavailable", reason: "DeadlineExceeded"},
		{name: "dial", dialErr: errors.New("bad address"), exit: 75, result: "unavailable", reason: "Unavailable"},
		{name: "write-failed", err: status.Error(codes.Internal, "format finalize: attestation write failed"), exit: 1, result: "failed", reason: "Internal"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := &fakeClusterMaster{finalize: func(*control.FinalizeFormatRequest) (*control.FinalizeFormatResponse, error) {
				return tc.resp, tc.err
			}}
			withClusterMaster(t, f)
			if tc.dialErr != nil {
				clusterLifecycleDial = func(string) (control.LifecycleServiceClient, func() error, error) { return nil, nil, tc.dialErr }
			}
			var out, errOut bytes.Buffer
			code := run([]string{"cluster", "finalize-format", "--master", "m:1", "--json"}, &out, &errOut)
			if code != tc.exit {
				t.Fatalf("exit %d, want %d (stderr %q)", code, tc.exit, errOut.String())
			}
			var keys map[string]json.RawMessage
			if err := json.Unmarshal(out.Bytes(), &keys); err != nil {
				t.Fatalf("--json output %q: %v", out.String(), err)
			}
			var names []string
			for k := range keys {
				names = append(names, k)
			}
			sort.Strings(names)
			if want := []string{"format_level", "hosts", "message", "reason", "result"}; !reflect.DeepEqual(names, want) {
				t.Fatalf("--json keys %v, want %v for every outcome", names, want)
			}
			var a finalizeAnswer
			if err := json.Unmarshal(out.Bytes(), &a); err != nil {
				t.Fatal(err)
			}
			if a.Result != tc.result || a.Reason != tc.reason || a.FormatLevel != tc.levelOut {
				t.Fatalf("answer %+v, want result %q reason %q level %d", a, tc.result, tc.reason, tc.levelOut)
			}
			if want := tc.hosts; want == nil && len(a.Hosts) != 0 || want != nil && !reflect.DeepEqual(a.Hosts, want) {
				t.Fatalf("hosts %+v, want %+v", a.Hosts, want)
			}
		})
	}
}

// A usage error is "any other failure": exit 1, with the same --json shape.
func TestClusterFinalizeFormatUsageIsAFailure(t *testing.T) {
	var out, errOut bytes.Buffer
	if code := run([]string{"cluster", "finalize-format", "--json"}, &out, &errOut); code != 1 {
		t.Fatalf("finalize without --master: exit %d, want 1", code)
	}
	var a finalizeAnswer
	if err := json.Unmarshal(out.Bytes(), &a); err != nil || a.Result != "failed" || a.Reason != "usage" || a.Hosts == nil {
		t.Fatalf("usage answer %q: %+v %v", out.String(), a, err)
	}
}

// A malformed or unknown option answers in JSON whichever side of --json it
// is on, and sends nothing to the master.
func TestClusterFinalizeFormatBadOptionAnswersJSONWithoutAnRPC(t *testing.T) {
	calls := 0
	f := &fakeClusterMaster{finalize: func(*control.FinalizeFormatRequest) (*control.FinalizeFormatResponse, error) {
		calls++
		return &control.FinalizeFormatResponse{FormatLevel: 1}, nil
	}}
	withClusterMaster(t, f)
	for _, args := range [][]string{
		{"cluster", "finalize-format", "--bogus", "--json", "--master", "m:1"},
		{"cluster", "finalize-format", "--json", "--master", "m:1", "--bogus"},
		{"cluster", "finalize-format", "--timeout", "soon", "-json=true", "--master", "m:1"},
	} {
		var out, errOut bytes.Buffer
		code := run(args, &out, &errOut)
		var a finalizeAnswer
		if code != 1 || json.Unmarshal(out.Bytes(), &a) != nil || a.Result != "failed" || a.Reason != "usage" || a.Hosts == nil {
			t.Fatalf("%v: exit %d, stdout %q: %+v", args, code, out.String(), a)
		}
	}
	if calls != 0 {
		t.Fatalf("a malformed command sent %d finalize RPCs", calls)
	}
	// The mode is the arguments' last --json, whatever a partial parse saw.
	for _, tc := range []struct {
		args []string
		json bool
	}{
		{[]string{"cluster", "finalize-format", "--bogus", "--json", "--json=false"}, false},
		{[]string{"cluster", "finalize-format", "--json", "--bogus", "--json=false"}, false},
		{[]string{"cluster", "finalize-format", "--json=false", "--bogus", "--json"}, true},
		{[]string{"cluster", "finalize-format", "--json=false", "--json", "--bogus"}, true},
	} {
		var out, errOut bytes.Buffer
		code := run(tc.args, &out, &errOut)
		var a finalizeAnswer
		gotJSON := json.Unmarshal(out.Bytes(), &a) == nil && a.Result == "failed"
		if code != 1 || gotJSON != tc.json || (!tc.json && out.Len() != 0) {
			t.Fatalf("%v: exit %d, stdout %q; want JSON %v", tc.args, code, out.String(), tc.json)
		}
	}
	if calls != 0 {
		t.Fatalf("a malformed command sent %d finalize RPCs", calls)
	}
}
