package shell

import (
	"context"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"github.com/seaweedfs/seaweedfs/weed/wdclient/exclusive_locks"
)

type ShellOptions struct {
	Masters        *string
	GrpcDialOption grpc.DialOption
	// shell transient context
	FilerHost        string
	FilerPort        int64
	FilerGroup       *string
	FilerAddress     pb.ServerAddress
	Directory        string
	Debug            bool
	ConnectTimeout   time.Duration
	FilerTokenSource security.FilerTokenSource
}

type CommandEnv struct {
	env          map[string]string
	MasterClient *wdclient.MasterClient
	option       *ShellOptions
	locker       *exclusive_locks.ExclusiveLocker
	noLock       bool
	forceNoLock  bool
	perGroup     bool // made by ForFilerGroup
	verbose      bool
	filerMu      sync.Mutex
}

func NewCommandEnv(options *ShellOptions) *CommandEnv {
	ce := &CommandEnv{
		env:          make(map[string]string),
		MasterClient: wdclient.NewMasterClient(options.GrpcDialOption, *options.FilerGroup, pb.AdminShellClient, "", "", "", *pb.ServerAddresses(*options.Masters).ToServiceDiscovery()),
		option:       options,
		noLock:       false,
	}
	ce.locker = exclusive_locks.NewExclusiveLocker(ce.MasterClient, cluster.AdminShellLockName)
	return ce
}

func (ce *CommandEnv) parseUrl(input string) (path string, err error) {
	if strings.HasPrefix(input, "http") {
		err = fmt.Errorf("http://<filer>:<port> prefix is not supported any more")
		return
	}
	if input == "" { // an empty argument in quotes, not the current directory
		err = fmt.Errorf("the path is empty")
		return
	}
	if !strings.HasPrefix(input, "/") {
		input = util.Join(ce.option.Directory, input)
	}
	return input, err
}

func (ce *CommandEnv) isDirectory(path string) bool {

	return ce.checkDirectory(path) == nil

}

func (ce *CommandEnv) confirmIsLocked(args []string) error {

	if ce.noLock || ce.forceNoLock {
		return nil
	}
	if ce.locker.IsLocked() {
		return nil
	}
	ce.locker.SetMessage(fmt.Sprintf("%v", args))

	return fmt.Errorf("need to run \"lock\" first to continue")

}

func (ce *CommandEnv) SetNoLock(noLock bool) {
	if ce == nil {
		return
	}
	ce.noLock = noLock
}

func (ce *CommandEnv) ForceNoLock() {
	if ce == nil {
		return
	}
	ce.forceNoLock = true
}

func (ce *CommandEnv) isLocked() bool {
	if ce == nil {
		return true
	}
	if ce.noLock || ce.forceNoLock {
		return true
	}
	return ce.locker.IsLocked()
}

// shellLockHolder asks the master who currently holds the cluster-wide shell
// lock. Best effort: masters without GetAdminLockStatus report no holder, and
// the lookup is bounded so an unresponsive master cannot hang the shell.
func (ce *CommandEnv) shellLockHolder() (clientName string, message string, held bool) {
	attemptCtx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	ce.MasterClient.WithClient(attemptCtx, false, func(client master_pb.SeaweedClient) error {
		resp, err := client.GetAdminLockStatus(attemptCtx, &master_pb.GetAdminLockStatusRequest{
			LockName: cluster.AdminShellLockName,
		})
		if err == nil && resp.IsLocked {
			clientName, message, held = resp.ClientName, resp.Message, true
		}
		return err
	})
	return
}

func (ce *CommandEnv) checkDirectory(path string) error {

	dir, name := util.FullPath(path).DirAndName()

	exists, err := filer_pb.Exists(context.Background(), ce, dir, name, true)

	if !exists {
		return fmt.Errorf("%s is not a directory", path)
	}

	return err

}

var _ = filer_pb.FilerClient(&CommandEnv{})

func (ce *CommandEnv) GrpcDialOption() grpc.DialOption {
	return ce.option.GrpcDialOption
}

func (ce *CommandEnv) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return ce.WithFilerClientAt(ce.FilerAddress(), streamingMode, fn)
}

// WithFilerClientAt invokes a filer RPC against a specific discovered address.
// The token source is attached to the logical client, so pooled connections
// remain shared while each RPC resolves current credentials independently.
func (ce *CommandEnv) WithFilerClientAt(address pb.ServerAddress, streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcFilerClient(streamingMode, 0, address, ce.option.GrpcDialOption, ce.option.FilerTokenSource, fn)
}

// FilerAddress returns the discovered or configured filer, running discovery
// on first use so commands that never need a filer skip the wait entirely.
// A failed or empty discovery is not cached: each later call retries until a
// filer registers, so a long-lived shell can still find one.
func (ce *CommandEnv) FilerAddress() pb.ServerAddress {
	ce.filerMu.Lock()
	defer ce.filerMu.Unlock()
	ce.discoverFiler()
	return ce.option.FilerAddress
}

// otherFilerGroupsWait is how long the wait for a filer goes on before the shell
// names the other filer groups that have one: the group may be the wrong one.
var otherFilerGroupsWait = 3 * time.Second

func (ce *CommandEnv) discoverFiler() {
	if ce.option.FilerAddress != "" || ce.MasterClient == nil || ce.option.FilerGroup == nil {
		return
	}
	connectTimeout := ce.option.ConnectTimeout
	if connectTimeout <= 0 {
		connectTimeout = 30 * time.Second
	}
	start := time.Now()
	ctx, cancel := context.WithTimeout(context.Background(), connectTimeout)
	defer cancel()
	var filers []pb.ServerAddress
	var hint string
	hinted := false
	var listErr error
	for len(filers) == 0 && ctx.Err() == nil {
		filers = filers[:0]
		listErr = ce.MasterClient.WithClient(ctx, false, func(client master_pb.SeaweedClient) error {
			resp, err := client.ListClusterNodes(ctx, &master_pb.ListClusterNodesRequest{
				ClientType: cluster.FilerType,
				FilerGroup: *ce.option.FilerGroup,
			})
			if err != nil {
				return err
			}

			for _, clusterNode := range resp.ClusterNodes {
				filers = append(filers, pb.ServerAddress(clusterNode.Address))
			}
			return nil
		})
		if len(filers) == 0 {
			if listErr != nil && !util.IsTransientError(listErr) {
				break
			}
			if listErr == nil {
				hintCtx, cancelHint := context.WithTimeout(ctx, time.Second)
				others, err := ce.listClusterNodesOf(hintCtx, cluster.FilerType, true)
				cancelHint()
				if err == nil {
					others = slices.DeleteFunc(others, func(node *master_pb.ListClusterNodesResponse_ClusterNode) bool {
						return node.FilerGroup == *ce.option.FilerGroup
					})
					if hint = filerGroupsHint(others); hint != "" && !hinted && time.Since(start) > otherFilerGroupsWait {
						hinted = true
						fmt.Fprintf(os.Stderr, "waiting for a filer of filer group %q%s\n", *ce.option.FilerGroup, hint)
					}
				}
			}
			select {
			case <-ctx.Done():
			case <-time.After(time.Second):
			}
		}
	}
	if len(filers) > 0 {
		ce.option.FilerAddress = filers[rand.IntN(len(filers))]
	} else if listErr != nil {
		fmt.Fprintf(os.Stderr, "cannot list filers from master %s: %v\n", *ce.option.Masters, listErr)
	} else {
		fmt.Fprintf(os.Stderr, "no filer of filer group %q registered with master %s within %s%s\n", *ce.option.FilerGroup, *ce.option.Masters, time.Since(start).Round(time.Second), hint)
	}
	if ce.option.Debug {
		if len(filers) > 0 {
			fmt.Fprintf(os.Stderr, "master: %s filers: %v\n", *ce.option.Masters, filers)
		} else {
			fmt.Fprintf(os.Stderr, "master: %s\n", *ce.option.Masters)
		}
	}
}

func (ce *CommandEnv) AdjustedUrl(location *filer_pb.Location) string {
	return location.Url
}

func (ce *CommandEnv) GetDataCenter() string {
	return ce.MasterClient.GetDataCenter()
}

func findInputDirectory(args []string) (input string) {
	input = "."
	if len(args) > 0 {
		input = args[len(args)-1]
		if strings.HasPrefix(input, "-") {
			input = "."
		}
	}
	return input
}

// isHelpRequest checks if the args contain a help flag (-h, --help, or -help)
// It also handles combined short flags like -lh or -hl
func isHelpRequest(args []string) bool {
	for _, arg := range args {
		// Check for exact matches
		if arg == "-h" || arg == "--help" || arg == "-help" {
			return true
		}
		// Check for combined short flags (e.g., -lh, -hl, -rfh)
		// Limit to reasonable length (2-4 chars total) to avoid matching long options like -verbose
		if strings.HasPrefix(arg, "-") && !strings.HasPrefix(arg, "--") && len(arg) > 1 && len(arg) <= 4 {
			for _, char := range arg[1:] {
				if char == 'h' {
					return true
				}
			}
		}
	}
	return false
}

// handleHelpRequest checks for help flags and prints the help message if requested.
// It returns true if the help message was printed, indicating the command should exit.
func handleHelpRequest(c command, args []string, writer io.Writer) bool {
	if isHelpRequest(args) {
		fmt.Fprintln(writer, c.Help())
		return true
	}
	return false
}

func readNeedleStatus(grpcDialOption grpc.DialOption, sourceVolumeServer pb.ServerAddress, volumeId uint32, needleValue needle_map.NeedleValue) (resp *volume_server_pb.VolumeNeedleStatusResponse, err error) {
	err = operation.WithVolumeServerClient(false, sourceVolumeServer, grpcDialOption,
		func(client volume_server_pb.VolumeServerClient) error {
			if resp, err = client.VolumeNeedleStatus(context.Background(), &volume_server_pb.VolumeNeedleStatusRequest{
				VolumeId: volumeId,
				NeedleId: uint64(needleValue.Key),
			}); err != nil {
				return err
			}
			return nil
		},
	)
	return
}

func getCollectionName(commandEnv *CommandEnv, bucket string) string {
	if *commandEnv.option.FilerGroup != "" {
		return fmt.Sprintf("%s_%s", *commandEnv.option.FilerGroup, bucket)
	}
	return bucket
}
