package main

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	"github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func jsonCode(t *testing.T, out []byte) string {
	t.Helper()
	var b struct{ Code string }
	if err := json.Unmarshal(bytes.TrimSpace(out), &b); err != nil {
		t.Fatalf("output %q is not one JSON object: %v", out, err)
	}
	return b.Code
}

// The JSON codes a runner decides by, never the message text: a restore the
// master refused for a foreign source is restore_source_not_own (from its
// typed reason; an untyped FailedPrecondition stays not_admitted), and a
// volume the master does not know is volume_not_found. A resolve failure
// without admission evidence requires recovery of the same operation.
func TestOpsChunkTypedRefusalCodes(t *testing.T) {
	prevRestore, prevResolve := restoreCreateRPC, resolveVolumeID
	t.Cleanup(func() { restoreCreateRPC, resolveVolumeID = prevRestore, prevResolve })
	restore := []string{"ops", "chunk", "restore", "--master", "m:1", "--source", "t", "--target", "t2", "--snapshot", "copy"}
	for _, c := range []struct {
		name string
		err  error
		code string
	}{
		{"typed foreign source", lifecycleclient.WithReason(status.New(codes.FailedPrecondition, "restore target: the snapshot names another volume's chunks"), lifecycleclient.ReasonRestoreSourceNotOwn).Err(), "restore_source_not_own"},
		{"untyped refusal", status.Error(codes.FailedPrecondition, "restore target: the snapshot names another volume's chunks"), "not_admitted"},
	} {
		restoreCreateRPC = func(context.Context, string, *control.CreateVolumeRequest) (*control.CreateVolumeResponse, error) {
			return nil, c.err
		}
		var out, errs bytes.Buffer
		if exit := run(restore, &out, &errs); exit != chunkExitFailed || jsonCode(t, out.Bytes()) != c.code {
			t.Fatalf("%s: exit %d code %q; want %d %q (%s)", c.name, exit, jsonCode(t, out.Bytes()), chunkExitFailed, c.code, errs.String())
		}
	}
	snapshots := []string{"ops", "chunk", "snapshots", "--master", "m:1", "--volume", "ghost", "--chunk-filer", "filer:18888"}
	for _, c := range []struct {
		name string
		err  error
		exit int
		code string
	}{
		{"unknown volume", status.Error(codes.NotFound, "volume not found"), chunkExitFailed, "volume_not_found"},
		{"master unreachable", status.Error(codes.Unavailable, "connection refused"), 3, "outcome_unknown"},
	} {
		resolveVolumeID = func(context.Context, string, string) (layout.VolumeID, error) { return layout.VolumeID{}, c.err }
		var out, errs bytes.Buffer
		if exit := run(snapshots, &out, &errs); exit != c.exit || jsonCode(t, out.Bytes()) != c.code {
			t.Fatalf("%s: exit %d code %q; want %d %q (%s)", c.name, exit, jsonCode(t, out.Bytes()), c.exit, c.code, errs.String())
		}
	}
}
