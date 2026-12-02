package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"time"

	"github.com/seaweedfs/seaweed-block/core/ops"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// clusterLifecycleDial opens the master's lifecycle service; a test
// replaces it.
var clusterLifecycleDial = func(addr string) (control.LifecycleServiceClient, func() error, error) {
	conn, err := link.DialMasterFromEnv(addr)
	if err != nil {
		return nil, nil, err
	}
	return control.NewLifecycleServiceClient(conn), conn.Close, nil
}

// runCluster is "sw-block cluster finalize-format|format-level|retire-host".
func runCluster(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		fmt.Fprintln(stderr, "sw-block: expected subcommand cluster finalize-format|format-level|retire-host")
		return ops.VolumeStatusExitInvalid
	}
	switch args[0] {
	case "finalize-format":
		return runClusterFinalizeFormat(args[1:], stdout, stderr)
	case "format-level":
		return runClusterFormatLevel(args[1:], stdout, stderr)
	case "retire-host":
		return runClusterRetireHost(args[1:], stdout, stderr)
	}
	fmt.Fprintf(stderr, "sw-block: unknown subcommand cluster %q\n", args[0])
	return ops.VolumeStatusExitInvalid
}

// clusterFormatLevel reads the cluster's format level from the master.
func clusterFormatLevel(ctx context.Context, master string) (uint32, error) {
	c, closeFn, err := clusterLifecycleDial(master)
	if err != nil {
		return 0, err
	}
	defer closeFn()
	resp, err := c.FormatLevel(ctx, &control.FormatLevelRequest{})
	if err != nil {
		return 0, err
	}
	return resp.GetFormatLevel(), nil
}

// runClusterFormatLevel prints the cluster's format level: 0 (v1.0
// semantics; an upgraded cluster before its finalize) or 1.
func runClusterFormatLevel(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block cluster format-level", flag.ContinueOnError)
	fs.SetOutput(stderr)
	master := fs.String("master", "", "blockmaster gRPC address (required)")
	timeout := fs.Duration("timeout", 30*time.Second, "how long to wait for the master's answer")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *master == "" {
		fmt.Fprintln(stderr, "usage: sw-block cluster format-level --master host:port [--timeout 30s]")
		return ops.VolumeStatusExitInvalid
	}
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	level, err := clusterFormatLevel(ctx, *master)
	if err != nil {
		fmt.Fprintln(stderr, "sw-block: cluster format-level:", err)
		return ops.VolumeStatusExitUnhealthy
	}
	fmt.Fprintf(stdout, "format level %d\n", level)
	return 0
}

// runClusterFinalizeFormat raises the cluster's format level to 1. Going
// back to v1.0.x works only before it: afterwards a v1.0.x master or holder
// refuses the store (an expected refusal, not damage). The master refuses
// it while any registered host does not read level 1, naming each one.
func runClusterFinalizeFormat(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block cluster finalize-format", flag.ContinueOnError)
	fs.SetOutput(stderr)
	master := fs.String("master", "", "blockmaster gRPC address (required)")
	timeout := fs.Duration("timeout", 30*time.Second, "how long to wait for the master's answer")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *master == "" {
		fmt.Fprintln(stderr, "usage: sw-block cluster finalize-format --master host:port [--timeout 30s]")
		return ops.VolumeStatusExitInvalid
	}
	c, closeFn, err := clusterLifecycleDial(*master)
	if err != nil {
		fmt.Fprintln(stderr, "sw-block: cluster finalize-format:", err)
		return ops.VolumeStatusExitUnhealthy
	}
	defer closeFn()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	resp, err := c.FinalizeFormat(ctx, &control.FinalizeFormatRequest{Level: 1}, grpc.WaitForReady(false))
	if err != nil {
		fmt.Fprintln(stderr, "sw-block: cluster finalize-format:", status.Convert(err).Message())
		return clusterExit(err)
	}
	if resp.GetAlready() {
		fmt.Fprintf(stdout, "format level %d (already finalized; nothing written)\n", resp.GetFormatLevel())
		return ops.VolumeStatusExitOK
	}
	fmt.Fprintf(stdout, "format level %d finalized: v1.0.x binaries now refuse this cluster's stores\n", resp.GetFormatLevel())
	return ops.VolumeStatusExitOK
}

// runClusterRetireHost removes a registered host from the node inventory.
// The master refuses it while the host holds a lease or an assignment.
func runClusterRetireHost(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("sw-block cluster retire-host", flag.ContinueOnError)
	fs.SetOutput(stderr)
	master := fs.String("master", "", "blockmaster gRPC address (required)")
	server := fs.String("server", "", "the server id to retire (required)")
	confirm := fs.String("confirm", "", "the same server id again (required)")
	timeout := fs.Duration("timeout", 30*time.Second, "how long to wait for the master's answer")
	if err := fs.Parse(args); err != nil || fs.NArg() != 0 || *master == "" || *server == "" || *confirm == "" {
		fmt.Fprintln(stderr, "usage: sw-block cluster retire-host --master host:port --server ID --confirm ID [--timeout 30s]")
		return ops.VolumeStatusExitInvalid
	}
	c, closeFn, err := clusterLifecycleDial(*master)
	if err != nil {
		fmt.Fprintln(stderr, "sw-block: cluster retire-host:", err)
		return ops.VolumeStatusExitUnhealthy
	}
	defer closeFn()
	ctx, cancel := context.WithTimeout(context.Background(), *timeout)
	defer cancel()
	if _, err := c.RetireHost(ctx, &control.RetireHostRequest{ServerId: *server, Confirm: *confirm}); err != nil {
		fmt.Fprintln(stderr, "sw-block: cluster retire-host:", status.Convert(err).Message())
		return clusterExit(err)
	}
	fmt.Fprintf(stdout, "host %s retired\n", *server)
	return ops.VolumeStatusExitOK
}

// clusterExit maps a master error to the CLI's exit codes: a malformed
// request is 2 (as a usage error); a refusal or an unreachable master is 1.
func clusterExit(err error) int {
	if status.Code(err) == codes.InvalidArgument {
		return ops.VolumeStatusExitInvalid
	}
	return ops.VolumeStatusExitUnhealthy
}
