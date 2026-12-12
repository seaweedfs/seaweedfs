package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"time"

	policy "github.com/seaweedfs/seaweed-block/core/rpc/answer"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/wsclient"
)

// M2 Acked -> Moved (clean), INV-WS-CLEAN-MOVE-001: encode only; do not
// synthesize a seal/ACK, release a lease or start the target here.
func runWorkspaceCleanMove(args []string, stdout, stderr io.Writer) (exitCode int) {
	fs := flag.NewFlagSet("sw-block ops workspace move", flag.ContinueOnError)
	fs.SetOutput(stderr)
	var q control.WorkspaceMove
	var master string
	var clean, jsonOutput bool
	var timeout time.Duration
	answer := workspaceCleanMoveAnswer{Code: "InvalidArgument"}
	defer func() {
		if jsonOutput {
			if exitCode != 0 && answer.Error == nil {
				answer.Error = cliJSONGuard("bad_request", "invalid workspace move request or confirmation", policy.Workspace, exitCode)
			}
			if err := json.NewEncoder(stdout).Encode(answer); err != nil {
				fmt.Fprintf(stderr, "workspace move: JSON output: %v\n", err)
			}
		}
	}()
	fs.StringVar(&master, "master", "", "blockmaster gRPC address host:port")
	fs.StringVar(&q.VolumeId, "volume", "", "volume id")
	fs.StringVar(&q.ExpectedReplicaId, "replica", "", "current logical replica id")
	fs.Uint64Var(&q.ExpectedEpoch, "epoch", 0, "current holder epoch")
	fs.StringVar(&q.RequestId, "request-id", "", "operator-supplied move id; reuse on unknown outcome")
	fs.StringVar(&q.TargetServerId, "target-host", "", "target node; may be the source host once sealed (requires server support)")
	fs.StringVar(&q.TargetDataAddr, "target-data", "", "target data address host:port")
	fs.StringVar(&q.TargetCtrlAddr, "target-ctrl", "", "target control address host:port")
	fs.BoolVar(&clean, "clean", false, "required: move using the detached HEAD and matching recorded host ACK")
	fs.DurationVar(&timeout, "timeout", wsDefaultTimeout, "bound for the RPC")
	// Declared for parsing and help only; the mode is read from the arguments
	// as a whole, so a bad option in any position cannot half-parse it.
	fs.Bool("json", false, "print the typed answer: issued, refusal code and reason, issued move")
	jsonOutput = jsonRequestedFor(fs, args)
	if err := fs.Parse(args); err != nil {
		return wsExitRefusedLocally
	}
	if fs.NArg() != 0 || !clean || master == "" || q.VolumeId == "" || q.ExpectedReplicaId == "" || q.ExpectedEpoch == 0 || q.RequestId == "" || q.TargetServerId == "" || q.TargetDataAddr == "" || q.TargetCtrlAddr == "" || timeout <= 0 {
		fmt.Fprintln(stderr, "workspace move: refused locally; --clean, --master, --volume, --replica, positive --epoch/--timeout, --request-id and target host/data/ctrl are required")
		return wsExitRefusedLocally
	}
	q.Kind, q.TargetReplicaId = "clean", q.ExpectedReplicaId
	c, err := workspaceDial(master)
	if err != nil {
		fmt.Fprintf(stderr, "workspace move: refused locally, nothing sent: %v\n", err)
		answer.Error = cliJSONFailure(err, policy.Workspace, workspaceErrorExit(err))
		return workspaceErrorExit(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), timeout)
	defer cancel()
	g, err := c.CleanMove(ctx, &q)
	answer.Code, answer.Reason = wsclient.CodeOf(err), wsclient.ReasonOf(err)
	if err != nil {
		fmt.Fprintf(stderr, "workspace move: %v\n", err)
		if wsclient.OutcomeOf(err) == wsclient.OutcomeUnknown {
			fmt.Fprintf(stderr, "workspace move: outcome unknown; rerun with the SAME --request-id %s\n", q.RequestId)
		}
		answer.Error = cliJSONFailure(err, policy.Workspace, workspaceErrorExit(err))
		if wsclient.OutcomeOf(err) == wsclient.OutcomeUnknown {
			answer.Error.Message += fmt.Sprintf("; rerun with the SAME --request-id %s", q.RequestId)
		}
		return workspaceErrorExit(err)
	}
	answer.Issued, answer.MoveID, answer.NewHost, answer.NewReplica = true, g.GetRequestId(), g.GetNewHost(), g.GetNewReplicaId()
	epoch := g.GetNewEpoch()
	answer.NewEpoch = &epoch
	if jsonOutput {
		return wsExitOK
	}
	fmt.Fprintf(stdout, "clean move issued: volume %s request %s: %s@%d -> %s@%d on %s (sealed HEAD gen %d, remote LSN %d)\n", g.GetVolumeId(), g.GetRequestId(), g.GetOldReplicaId(), g.GetOldEpoch(), g.GetNewReplicaId(), g.GetNewEpoch(), g.GetNewHost(), g.GetHeadGen(), g.GetRemoteLsn())
	fmt.Fprintf(stdout, "next: start volume %s on %s (this command moved authority only)\n", g.GetVolumeId(), g.GetNewHost())
	return wsExitOK
}

// workspaceCleanMoveAnswer is the move's --json answer, output only: Code is
// the RPC's code ("" when issued), Reason the master's typed refusal reason
// (for example BINARY_TOO_OLD when the target's binary does not read the
// cluster's format level).
type workspaceCleanMoveAnswer struct {
	Error      *cliJSONError `json:"error,omitempty"`
	Issued     bool          `json:"issued"`
	Code       string        `json:"code"`
	Reason     string        `json:"reason,omitempty"`
	MoveID     string        `json:"move_id,omitempty"`
	NewEpoch   *uint64       `json:"new_epoch,omitempty"`
	NewHost    string        `json:"new_host,omitempty"`
	NewReplica string        `json:"new_replica,omitempty"`
}
