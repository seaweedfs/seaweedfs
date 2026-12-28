package shell

import (
	"cmp"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"slices"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology/balancer"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"

	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"google.golang.org/protobuf/proto"
)

const thresholdVolumeSize = 1.01

func init() {
	Commands = append(Commands, &commandVolumeBalance{})
}

type commandVolumeBalance struct {
	volumeSizeLimitMb  uint64
	commandEnv         *CommandEnv
	volumeByActive     *bool
	applyBalancing     bool
	volumesPerExec     int
	ioBytePerSecond    int64
	maxParallelization int
	movedCount         int
	byDiskUsage        bool
	balanceMu          sync.Mutex
	// volumesGone is set once a move found its volume deleted, until the ideal
	// ratio is taken again without it.
	volumesGone bool

	// diskUsageHighWaterPercent skips a move target whose physical disk used%
	// is at or above this mark. 0 or >=100 disables the gate.
	diskUsageHighWaterPercent int
}

func (c *commandVolumeBalance) Name() string {
	return "volume.balance"
}

func (c *commandVolumeBalance) Help() string {
	return `balance all volumes among volume servers

	volume.balance [-collection ALL_COLLECTIONS|EACH_COLLECTION|<collection_name>] [-apply] [-dataCenter=<data_center_name>] [-racks=rack_name_one,rack_name_two] [-nodes=192.168.0.1:8080,192.168.0.2:8080] [-volumesPerExec=5] [-maxParallelization=1] [-ioBytePerSecond=<bytes>] [-byDiskUsage] [-maxDiskUsagePercent=90]

	The -collection parameter supports:
	  - ALL_COLLECTIONS: balance across all collections
	  - EACH_COLLECTION: balance each collection separately
	  - Regular expressions for pattern matching:
	    * Use exact match: volume.balance -collection="^mybucket$"
	    * Match multiple buckets: volume.balance -collection="bucket.*"
	    * Match all user collections: volume.balance -collection="user-.*"

	The -volumesPerExec parameter limits the maximum number of volume moves in one command execution.
	If unset - the command will try to balance all volumes at once.
	It might be beneficial to set, if your cluster has lots of volumes growing and topology changes faster than balancing can occur.
	The -maxParallelization parameter limits the number of volume moves running at the same time.
	The default value of 1 keeps the original sequential behavior.
	The -ioBytePerSecond parameter limits copy throughput for each volume move. The default value of 0 is unlimited.

	The -maxDiskUsagePercent flag (default 90) skips any move target whose physical disk is already used at
	or above that percentage, using the real filesystem capacity each volume server reports. This is the
	default guard against an over-configured maxVolumeCount making a physically full disk look empty: such
	a server is never chosen as a move target, judged per server against its own disk so heterogeneous disk
	sizes are handled correctly. Set it to 0 (or >=100) to disable. Servers running an older build that does
	not report disk bytes are not gated, and balancing falls back to slot-only behavior for them.

	The -byDiskUsage flag ranks servers by their reported physical disk used percentage instead of the
	default slot-density metric. If any server does not report physical disk bytes (older build), ranking
	falls back to the sum of volume sizes for all servers, since the two scales are not comparable. The
	default metric normalizes by maxVolumeCount, so a server whose maxVolumeCount is configured too high
	for its disk looks nearly empty even when its disk is physically full, and balancing can drain
	less-full servers onto it. Use -byDiskUsage to balance actual disk usage instead.

	Algorithm:

	For each type of volume server (different max volume count limit){
		for each collection {
			balanceWritableVolumes()
			balanceReadOnlyVolumes()
		}
	}

	func balanceWritableVolumes(){
		idealWritableVolumeRatio = totalWritableVolumes / totalNumberOfMaxVolumes
		for hasMovedOneVolume {
			sort all volume servers ordered by the localWritableVolumeRatio = localWritableVolumes to localVolumeMax
			pick the volume server B with the highest localWritableVolumeRatio y
			for any the volume server A with the number of writable volumes x + 1 <= idealWritableVolumeRatio * localVolumeMax {
				if y > localWritableVolumeRatio {
					if B has a writable volume id v that A does not have, and satisfy v replication requirements {
						move writable volume v from A to B
					}
				}
			}
		}
	}
	func balanceReadOnlyVolumes(){
		//similar to balanceWritableVolumes
	}

`
}

func (c *commandVolumeBalance) HasTag(CommandTag) bool {
	return false
}

func (c *commandVolumeBalance) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	balanceCommand, f := newVolumeBalanceFlagSet(c.Name())
	if err = balanceCommand.Parse(args); err != nil {
		return err
	}
	handleDeprecatedForceFlag(writer, balanceCommand, f.force, f.apply)
	if err = f.validate(); err != nil {
		return err
	}
	if f.volumeBySet {
		c.volumeByActive = f.volumeByActive
	}
	c.applyBalancing = *f.apply
	c.ioBytePerSecond = *f.ioBytePerSecond
	c.volumesPerExec = *f.volumesPerExec
	c.maxParallelization = *f.maxParallelization
	c.movedCount = 0
	c.byDiskUsage = *f.byDiskUsage
	c.diskUsageHighWaterPercent = *f.maxDiskUsagePercent

	infoAboutSimulationMode(writer, c.applyBalancing, "-apply")

	if *f.noLock {
		commandEnv.noLock = true
	} else {
		if err = commandEnv.confirmIsLocked(args); err != nil {
			return
		}
	}
	commandEnv.verbose = *f.verbose
	c.commandEnv = commandEnv

	if err = printCollectionsWithoutVolumes(commandEnv, writer, *f.collection); err != nil {
		return err
	}

	// collect topology information
	var topologyInfo *master_pb.TopologyInfo
	topologyInfo, c.volumeSizeLimitMb, err = collectTopologyInfo(commandEnv, 5*time.Second)
	if err != nil {
		return err
	}

	reportMaintenanceServers(writer, topologyInfo)
	volumeServers := collectVolumeServersByDcRackNode(topologyInfo, *f.dc, *f.racks, *f.nodes)
	volumeReplicas, _ := collectVolumeReplicaLocations(topologyInfo)
	diskTypes := collectVolumeDiskTypes(topologyInfo)

	if err = checkLocationNames(topologyInfo, *f.dc, *f.racks, *f.nodes); err != nil {
		return err
	}

	if *f.collection == string(wildcard.CollectionFilterEach) {
		collections, err := ListCollectionNames(commandEnv, true, false)
		if err != nil {
			return err
		}
		for _, col := range collections {
			if c.volumesPerExec > 0 && c.movedCount >= c.volumesPerExec {
				break
			}
			// Use direct string comparison for exact match (more efficient than regex)
			if err = c.balanceVolumeServers(diskTypes, volumeReplicas, volumeServers, nil, col); err != nil {
				return err
			}
		}
	} else if *f.collection == string(wildcard.CollectionFilterAll) || *f.collection == "*" {
		// Pass nil matcher for all collections
		if err = c.balanceVolumeServers(diskTypes, volumeReplicas, volumeServers, nil, string(wildcard.CollectionFilterAll)); err != nil {
			return err
		}
	} else {
		// Compile user-provided pattern
		collectionMatcher, err := compileCollectionPattern(*f.collection)
		if err != nil {
			return fmt.Errorf("invalid collection pattern '%s': %v", *f.collection, err)
		}
		if err = c.balanceVolumeServers(diskTypes, volumeReplicas, volumeServers, collectionMatcher, *f.collection); err != nil {
			return err
		}
	}

	return nil
}

type volumeBalanceFlags struct {
	verbose, noLock, apply, force, byDiskUsage              *bool
	collection, dc, racks, nodes                            *string
	ioBytePerSecond                                         *int64
	volumesPerExec, maxParallelization, maxDiskUsagePercent *int
	volumeBySet                                             bool
	volumeByActive                                          *bool
}

func newVolumeBalanceFlagSet(name string) (*flag.FlagSet, *volumeBalanceFlags) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	f := &volumeBalanceFlags{
		verbose:             fs.Bool("v", false, "verbose mode"),
		collection:          fs.String("collection", "ALL_COLLECTIONS", "comma-separated collection names, wildcards, or regex patterns, or \"ALL_COLLECTIONS\" across collections, \"EACH_COLLECTION\" for each collection"),
		dc:                  fs.String("dataCenter", "", "only apply the balancing for this dataCenter"),
		racks:               fs.String("racks", "", "only apply the balancing for this racks"),
		nodes:               fs.String("nodes", "", "only apply the balancing for this nodes"),
		ioBytePerSecond:     fs.Int64("ioBytePerSecond", 0, "limit volume-move copy speed in bytes per second (default 0 is unlimited)"),
		noLock:              fs.Bool("noLock", false, "do not lock the admin shell at one's own risk"),
		apply:               fs.Bool("apply", false, "apply the balancing plan."),
		force:               fs.Bool("force", false, "apply the balancing plan (alias for -apply)"),
		volumesPerExec:      fs.Int("volumesPerExec", 0, "how many volumes to move in one run (default is 0 for unlimited)"),
		maxParallelization:  fs.Int("maxParallelization", 1, "run up to X volume moves in parallel, whenever possible"),
		byDiskUsage:         fs.Bool("byDiskUsage", false, "rank servers by reported physical disk used percent instead of slot density; falls back to sum of volume sizes for all servers when any server does not report disk bytes. Use when maxVolumeCount is set too high for the disk."),
		maxDiskUsagePercent: fs.Int("maxDiskUsagePercent", balancer.DefaultMaxDiskUsagePercent, "skip a move target whose physical disk used%% is at/above this; judged per server against its own disk, so heterogeneous disk sizes are fine. 0 or >=100 disables. Auto-skipped for servers that do not report disk bytes."),
	}
	fs.Func("volumeBy", "only apply the balancing for ALL volumes and ACTIVE or FULL", func(flagValue string) error {
		switch flagValue {
		case "":
			return nil
		case "ALL":
			f.volumeByActive = nil
		case "ACTIVE":
			f.volumeByActive = new(bool)
			*f.volumeByActive = true
		case "FULL":
			f.volumeByActive = new(bool)
		default:
			return fmt.Errorf("use \"ALL\", \"ACTIVE\" or \"FULL\"")
		}
		f.volumeBySet = true
		return nil
	})
	return fs, f
}

func (f *volumeBalanceFlags) validate() error {
	if *f.volumesPerExec < 0 {
		return fmt.Errorf("volumesPerExec must be >= 0")
	}
	if *f.maxParallelization < 1 {
		return fmt.Errorf("maxParallelization must be >= 1")
	}
	return nil
}

func (c *commandVolumeBalance) argsApply(args []string) bool {
	fs, f := newVolumeBalanceFlagSet(c.Name())
	fs.SetOutput(io.Discard)
	if fs.Parse(args) != nil {
		return false
	}
	handleDeprecatedForceFlag(io.Discard, fs, f.force, f.apply)
	return f.validate() == nil && *f.apply
}

func (c *commandVolumeBalance) balanceVolumeServers(diskTypes []types.DiskType, volumeReplicas map[uint32][]*VolumeReplica, nodes []*Node, collectionMatcher *wildcard.CollectionMatcher, collectionName string) error {
	for _, diskType := range diskTypes {
		if c.volumesPerExec > 0 && c.movedCount >= c.volumesPerExec {
			break
		}
		if err := c.balanceVolumeServersByDiskType(diskType, volumeReplicas, nodes, collectionMatcher, collectionName); err != nil {
			return err
		}
	}
	return nil
}

func (c *commandVolumeBalance) balanceVolumeServersByDiskType(diskType types.DiskType, volumeReplicas map[uint32][]*VolumeReplica, nodes []*Node, collectionMatcher *wildcard.CollectionMatcher, collectionName string) error {
	for _, n := range nodes {
		n.selectVolumes(func(v *master_pb.VolumeInformationMessage) bool {
			if collectionName != string(wildcard.CollectionFilterAll) {
				if collectionMatcher != nil {
					if !collectionMatcher.Matches(v.Collection) {
						return false
					}
				} else {
					// Use exact string matching (for EACH_COLLECTION)
					if v.Collection != collectionName {
						return false
					}
				}
			}
			if v.DiskType != string(diskType) {
				return false
			}
			return selectVolumesByActive(v.Size, c.volumeByActive, c.volumeSizeLimitMb)
		})
	}
	if err := c.balanceSelectedVolume(diskType, volumeReplicas, nodes, sortWritableVolumes); err != nil {
		return err
	}

	return nil
}

// reportMaintenanceServers names the volume servers no volume is moved or
// copied to.
func reportMaintenanceServers(writer io.Writer, topologyInfo *master_pb.TopologyInfo) {
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, dn *master_pb.DataNodeInfo) {
		if dn.Maintenance {
			fmt.Fprintf(writer, "volume server %s is in maintenance mode, no volume goes to it\n", dn.Id)
		}
	})
}

// splitCSVSet parses a comma-separated list into a set for exact-match filtering.
// Whitespace around items is trimmed and empty items are skipped, so callers
// can use len(set) > 0 to test whether any filter was specified.
func splitCSVSet(csv string) map[string]bool {
	set := make(map[string]bool)
	for _, item := range strings.Split(csv, ",") {
		if item = strings.TrimSpace(item); item != "" {
			set[item] = true
		}
	}
	return set
}

func collectVolumeServersByDcRackNode(t *master_pb.TopologyInfo, selectedDataCenter string, selectedRacks string, selectedNodes string) (nodes []*Node) {
	rackSet := splitCSVSet(selectedRacks)
	nodeSet := splitCSVSet(selectedNodes)
	for _, dc := range t.DataCenterInfos {
		if selectedDataCenter != "" && dc.Id != selectedDataCenter {
			continue
		}
		for _, r := range dc.RackInfos {
			if len(rackSet) > 0 && !rackSet[r.Id] {
				continue
			}
			for _, dn := range r.DataNodeInfos {
				if len(nodeSet) > 0 && !nodeSet[dn.Id] {
					continue
				}
				nodes = append(nodes, &Node{
					info: dn,
					dc:   dc.Id,
					rack: r.Id,
				})
			}
		}
	}
	return
}

// checkLocationNames fails for a -dataCenter, -racks or -nodes name that is not in
// the topology within the filters before it. A rack or data center stays there
// while all of its servers are down.
func checkLocationNames(t *master_pb.TopologyInfo, dataCenter, racks, nodes string) error {
	dataCenterFound, rackFound := dataCenter == "", make(map[string]bool)
	for _, dc := range t.DataCenterInfos {
		if dataCenter != "" && dc.Id != dataCenter {
			continue
		}
		dataCenterFound = true
		for _, rack := range dc.RackInfos {
			rackFound[rack.Id] = true
		}
	}
	if !dataCenterFound {
		return fmt.Errorf("data center %q not found", dataCenter)
	}
	for rack := range splitCSVSet(racks) {
		if !rackFound[rack] {
			return fmt.Errorf("rack %q not found", rack)
		}
	}
	for node := range splitCSVSet(nodes) {
		if len(collectVolumeServersByDcRackNode(t, dataCenter, racks, node)) == 0 {
			return fmt.Errorf("node %q not found", node)
		}
	}
	return nil
}

func collectVolumeDiskTypes(t *master_pb.TopologyInfo) (diskTypes []types.DiskType) {
	knownTypes := make(map[string]bool)
	for _, dc := range t.DataCenterInfos {
		for _, r := range dc.RackInfos {
			for _, dn := range r.DataNodeInfos {
				for diskType := range dn.DiskInfos {
					if _, found := knownTypes[diskType]; !found {
						knownTypes[diskType] = true
					}
				}
			}
		}
	}
	for diskType := range knownTypes {
		diskTypes = append(diskTypes, types.ToDiskType(diskType))
	}
	return
}

type Node struct {
	info            *master_pb.DataNodeInfo
	selectedVolumes map[uint32]*master_pb.VolumeInformationMessage
	dc              string
	rack            string
	// refused counts the volumes an evacuation could not move here for lack of space
	refused int
}

type volumeBalanceMove struct {
	volume *master_pb.VolumeInformationMessage
	source *Node
	target *Node
}

type CapacityFunc func(*master_pb.DataNodeInfo) float64
type DensityFunc func(*master_pb.DataNodeInfo) (float64, uint64)

// LoadFunc is what a server holds and its size, by the measure its DensityFunc
// ranks with but not rounded down to whole volumes.
type LoadFunc func(*master_pb.DataNodeInfo) (used, size float64)

func capacityByMinVolumeDensity(diskType types.DiskType, volumeSizeLimitMb uint64) (DensityFunc, LoadFunc) {
	density := func(info *master_pb.DataNodeInfo) (float64, uint64) {
		diskInfo, found := info.DiskInfos[string(diskType)]
		if !found {
			return 0, 0
		}
		if volumeSizeLimitMb == 0 {
			volumeSizeLimitMb = util.VolumeSizeLimitGB * util.KiByte
		}
		return balancer.VolumeDensity(diskInfo.MaxVolumeCount, totalVolumeSize(diskInfo), volumeSizeLimitMb*util.MiByte)
	}
	load := func(info *master_pb.DataNodeInfo) (float64, float64) {
		diskInfo := info.DiskInfos[string(diskType)]
		return float64(totalVolumeSize(diskInfo)), float64(diskInfo.GetMaxVolumeCount())
	}
	return density, load
}

func totalVolumeSize(diskInfo *master_pb.DiskInfo) (size uint64) {
	for _, volumeInfo := range diskInfo.GetVolumeInfos() {
		size += volumeInfo.Size
	}
	return
}

// capacityByDiskUsage ranks servers by reported physical disk used percentage.
// This makes a physically full disk rank as a move source, even if the regular
// SeaweedFS volumes in topology do not make it look like the largest data holder.
// The percent scale is only comparable when every server reports disk bytes, so
// if any node lacks DiskTotalBytes (older build), all nodes fall back to the
// previous ranking by summed volume sizes with a uniform capacity: mixing the two
// scales would rank non-reporting servers as orders of magnitude fuller, and
// normalizing the fallback by MaxVolumeCount instead would reintroduce the
// over-configured-maxVolumeCount distortion this flag exists to avoid.
func capacityByDiskUsage(diskType types.DiskType, volumeSizeLimitMb uint64, nodes []*Node) (DensityFunc, LoadFunc) {
	if volumeSizeLimitMb == 0 {
		volumeSizeLimitMb = util.VolumeSizeLimitGB * util.KiByte
	}
	volumeSizeLimitBytes := volumeSizeLimitMb * util.MiByte
	// a server whose disks fail reports no bytes, but no slots and volumes either
	takesNoPart := func(diskInfo *master_pb.DiskInfo) bool {
		return diskInfo == nil || diskInfo.MaxVolumeCount == 0 && diskInfo.VolumeCount == 0
	}
	allReportDiskBytes := true
	for _, n := range nodes {
		if diskInfo := n.info.DiskInfos[string(diskType)]; !takesNoPart(diskInfo) && diskInfo.DiskTotalBytes == 0 {
			allReportDiskBytes = false
			break
		}
	}
	// used and total bytes of a server's disk, or the sum of its volume sizes
	// against a total of one when disk bytes are not all reported
	load := func(info *master_pb.DataNodeInfo) (float64, float64) {
		diskInfo := info.DiskInfos[string(diskType)]
		if allReportDiskBytes && diskInfo.GetDiskTotalBytes() > 0 {
			usedBytes := uint64(0)
			if diskInfo.DiskFreeBytes < diskInfo.DiskTotalBytes {
				usedBytes = diskInfo.DiskTotalBytes - diskInfo.DiskFreeBytes
			}
			return float64(usedBytes), float64(diskInfo.DiskTotalBytes)
		}
		return float64(totalVolumeSize(diskInfo)), 1
	}
	density := func(info *master_pb.DataNodeInfo) (float64, uint64) {
		diskInfo := info.DiskInfos[string(diskType)]
		if takesNoPart(diskInfo) {
			return 0, 0
		}
		used, total := load(info)
		if allReportDiskBytes && diskInfo.DiskTotalBytes > 0 {
			return total / float64(volumeSizeLimitBytes),
				balancer.UsedVolumeEquivalents(uint64(used), volumeSizeLimitBytes)
		}
		return 1, balancer.UsedVolumeEquivalents(uint64(used), volumeSizeLimitBytes)
	}
	return density, load
}

func capacityByMaxVolumeCount(diskType types.DiskType) CapacityFunc {
	return func(info *master_pb.DataNodeInfo) float64 {
		diskInfo, found := info.DiskInfos[string(diskType)]
		if !found {
			return 0
		}
		var ecShardCount int
		for _, ecShardInfo := range diskInfo.EcShardInfos {
			ecShardCount += erasure_coding.GetShardCount(ecShardInfo)
		}
		return float64(diskInfo.MaxVolumeCount) - float64(ecShardCount)/erasure_coding.DataShardsCount
	}
}

// capacityByFreeVolumeCount is how many volumes a server can take: none while
// it is in maintenance mode.
func capacityByFreeVolumeCount(diskType types.DiskType) CapacityFunc {
	return func(info *master_pb.DataNodeInfo) float64 {
		diskInfo, found := info.DiskInfos[string(diskType)]
		if !found || info.Maintenance {
			return 0
		}
		var ecShardCount int
		for _, ecShardInfo := range diskInfo.EcShardInfos {
			ecShardCount += erasure_coding.GetShardCount(ecShardInfo)
		}
		return float64(diskInfo.MaxVolumeCount-diskInfo.VolumeCount) - float64(ecShardCount)/erasure_coding.DataShardsCount
	}
}

func (n *Node) localVolumeDensityRatio(capacityFunc DensityFunc) float64 {
	return balancer.DensityRatio(capacityFunc(n.info))
}

func (n *Node) localVolumeDensityNextRatio(capacityFunc DensityFunc) float64 {
	return balancer.DensityNextRatio(capacityFunc(n.info))
}

func (n *Node) localVolumeRatio(capacityFunc CapacityFunc) float64 {
	return float64(len(n.selectedVolumes)) / capacityFunc(n.info)
}

func (n *Node) hasFreeVolumeSlot(diskType types.DiskType) bool {
	diskInfo, found := n.info.DiskInfos[string(diskType)]
	if !found || diskInfo == nil {
		return false
	}
	return diskInfo.VolumeCount < diskInfo.MaxVolumeCount
}

// diskBytes returns the node's physical disk capacity and free bytes for a disk
// type. ok is false when the volume server did not report it (DiskTotalBytes==0),
// which makes callers fall back to slot-only behavior.
func (n *Node) diskBytes(diskType types.DiskType) (total, free uint64, ok bool) {
	diskInfo, found := n.info.DiskInfos[string(diskType)]
	if !found || diskInfo == nil || diskInfo.DiskTotalBytes == 0 {
		return 0, 0, false
	}
	return diskInfo.DiskTotalBytes, diskInfo.DiskFreeBytes, true
}

// targetDiskTooFull reports whether moving one more volume onto node would push
// its physical disk used% at/above the high-water mark. It judges each server
// against its own disk, so a larger disk holding more bytes is not unfairly
// excluded. Returns false (no opinion) when the gate is disabled or the server
// does not report disk bytes.
func (c *commandVolumeBalance) targetDiskTooFull(node *Node, diskType types.DiskType, volumeSizeLimitMb uint64) bool {
	total, free, ok := node.diskBytes(diskType)
	if !ok {
		return false
	}
	return balancer.DiskTooFullAfter(total, free, volumeSizeLimitMb*util.MiByte, c.diskUsageHighWaterPercent)
}

func (n *Node) isOneVolumeOnly() bool {
	if len(n.selectedVolumes) != 1 {
		return false
	}
	for _, disk := range n.info.DiskInfos {
		if disk.VolumeCount == 1 && disk.MaxVolumeCount == 1 {
			return true
		}
	}
	return false
}

func (n *Node) selectVolumes(fn func(v *master_pb.VolumeInformationMessage) bool) {
	n.selectedVolumes = make(map[uint32]*master_pb.VolumeInformationMessage)
	for _, diskInfo := range n.info.DiskInfos {
		for _, v := range diskInfo.VolumeInfos {
			if fn(v) {
				n.selectedVolumes[v.Id] = v
			}
		}
	}
}

func sortWritableVolumes(volumes []*master_pb.VolumeInformationMessage) {
	slices.SortFunc(volumes, func(a, b *master_pb.VolumeInformationMessage) int {
		return cmp.Compare(a.Size, b.Size)
	})
}

func selectVolumesByActive(volumeSize uint64, volumeByActive *bool, volumeSizeLimitMb uint64) bool {
	if volumeByActive == nil {
		return true
	}
	if uint64(float64(volumeSize)*thresholdVolumeSize) < volumeSizeLimitMb*util.MiByte {
		return *volumeByActive
	} else {
		return !(*volumeByActive)
	}
}

// planBalance computes the state shared by sequential and parallel execution:
// eligible nodes, the density function used to rank them, and the ideal ratio.
func (c *commandVolumeBalance) planBalance(diskType types.DiskType, nodes []*Node) (nodesWithCapacity []*Node, capacityFunc DensityFunc, loadFunc LoadFunc, idealVolumeRatio float64, volumeSizeLimitMb uint64, ok bool) {
	selectedVolumeCount, volumeCapacities := uint64(0), float64(0)
	volumeSizeLimitMb = c.volumeSizeLimitMb
	if volumeSizeLimitMb == 0 {
		volumeSizeLimitMb = util.VolumeSizeLimitGB * util.KiByte
	}
	capacityFunc, loadFunc = capacityByMinVolumeDensity(diskType, volumeSizeLimitMb)
	if c.byDiskUsage {
		capacityFunc, loadFunc = capacityByDiskUsage(diskType, volumeSizeLimitMb, nodes)
	}
	for _, dn := range nodes {
		capacity, volumeCount := capacityFunc(dn.info)
		if capacity > 0 {
			nodesWithCapacity = append(nodesWithCapacity, dn)
		}
		volumeCapacities += capacity
		selectedVolumeCount += volumeCount
	}
	if volumeCapacities == 0 {
		return nil, nil, nil, 0, volumeSizeLimitMb, false
	}
	idealVolumeRatio = c.idealRatioOfReceivingServers(diskType, nodesWithCapacity, capacityFunc, selectedVolumeCount, volumeCapacities)

	if c.commandEnv != nil && c.commandEnv.verbose {
		fmt.Fprintf(os.Stdout, "selected nodes %d, volumes:%d, cap:%d, idealVolumeRatio %f\n", len(nodesWithCapacity), selectedVolumeCount, int64(volumeCapacities), idealVolumeRatio*100)
	}
	return nodesWithCapacity, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, true
}

// canReceive reports whether a volume may be moved onto n.
func (c *commandVolumeBalance) canReceive(n *Node, diskType types.DiskType) bool {
	return !n.info.Maintenance && (!c.byDiskUsage || n.hasFreeVolumeSlot(diskType))
}

// idealRatioOfReceivingServers is the ideal ratio of a run. planBalanceMove
// never picks a server that cannot receive as a target, so such a server below
// the ideal stays there, and counting its share of the capacity holds the ideal
// under the level the other servers can reach: the targets' next ratio then
// exceeds it and no move is planned. These servers are left out until none is
// below the ideal of the rest; one above it still counts, as a source.
func (c *commandVolumeBalance) idealRatioOfReceivingServers(diskType types.DiskType, nodes []*Node, capacityFunc DensityFunc, usedVolumes uint64, capacity float64) float64 {
	ideal := float64(usedVolumes) / capacity
	leftOut := make(map[*Node]bool)
	for {
		changed := false
		for _, n := range nodes {
			if leftOut[n] || c.canReceive(n, diskType) {
				continue
			}
			// the ratio the ideal is made of: DensityRatio puts a floor under a
			// server with no whole volume used, which could keep it in
			nodeCapacity, nodeUsed := capacityFunc(n.info)
			if nodeCapacity <= 0 || float64(nodeUsed)/nodeCapacity >= ideal {
				continue
			}
			leftOut[n] = true
			usedVolumes -= nodeUsed
			capacity -= nodeCapacity
			changed = true
		}
		if !changed || capacity <= 0 {
			return ideal
		}
		ideal = float64(usedVolumes) / capacity
	}
}

// planBalanceMove selects one volume move without mutating the topology. The
// caller reserves the returned move before handing it to the shared executor.
func (c *commandVolumeBalance) planBalanceMove(diskType types.DiskType, volumeReplicas map[uint32][]*VolumeReplica, nodesWithCapacity []*Node, sortCandidatesFn func(volumes []*master_pb.VolumeInformationMessage), capacityFunc DensityFunc, loadFunc LoadFunc, idealVolumeRatio float64, volumeSizeLimitMb uint64, failedTargets map[string]struct{}) *volumeBalanceMove {
	slices.SortFunc(nodesWithCapacity, func(a, b *Node) int {
		return cmp.Compare(a.localVolumeDensityRatio(capacityFunc), b.localVolumeDensityRatio(capacityFunc))
	})
	if len(nodesWithCapacity) == 0 {
		return nil
	}

	// Fullest first. When a source only has moves that don't even out, the next
	// one is tried.
	for i := len(nodesWithCapacity) - 1; i >= 0; i-- {
		if node := nodesWithCapacity[i]; len(node.selectedVolumes) == 0 || node.isOneVolumeOnly() {
			continue
		}
		move, uneven := c.planBalanceMoveFrom(i, diskType, volumeReplicas, nodesWithCapacity, sortCandidatesFn, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, failedTargets)
		if move != nil || !uneven {
			return move
		}
	}
	return nil
}

// planBalanceMoveFrom selects a move from one source, and reports whether it
// refused one because it would not even things out.
func (c *commandVolumeBalance) planBalanceMoveFrom(fullNodeIndex int, diskType types.DiskType, volumeReplicas map[uint32][]*VolumeReplica, nodesWithCapacity []*Node, sortCandidatesFn func(volumes []*master_pb.VolumeInformationMessage), capacityFunc DensityFunc, loadFunc LoadFunc, idealVolumeRatio float64, volumeSizeLimitMb uint64, failedTargets map[string]struct{}) (move *volumeBalanceMove, uneven bool) {
	fullNode := nodesWithCapacity[fullNodeIndex]

	var candidateVolumes []*master_pb.VolumeInformationMessage
	for _, v := range fullNode.selectedVolumes {
		if v.RemoteStorageName != "" {
			continue
		}
		candidateVolumes = append(candidateVolumes, v)
	}
	sortCandidatesFn(candidateVolumes)
	sourceUsed, sourceSize := loadFunc(fullNode.info)

	for _, emptyNode := range nodesWithCapacity[:fullNodeIndex] {
		if _, failed := failedTargets[emptyNode.info.Id]; failed {
			continue
		}
		if !c.canReceive(emptyNode, diskType) {
			continue
		}
		if c.targetDiskTooFull(emptyNode, diskType, volumeSizeLimitMb) {
			if c.commandEnv != nil && c.commandEnv.verbose {
				fmt.Fprintf(os.Stdout, "skip target %s: disk used%% >= %d%%\n", emptyNode.info.Id, c.diskUsageHighWaterPercent)
			}
			continue
		}
		if !(fullNode.localVolumeDensityNextRatio(capacityFunc) > idealVolumeRatio && emptyNode.localVolumeDensityNextRatio(capacityFunc) <= idealVolumeRatio) {
			if c.commandEnv != nil && c.commandEnv.verbose {
				fmt.Printf("no more volume servers with empty slots %s, idealVolumeRatio %f\n", emptyNode.info.Id, idealVolumeRatio)
			}
			break
		}
		targetUsed, targetSize := loadFunc(emptyNode.info)

		for _, v := range candidateVolumes {
			if _, found := emptyNode.selectedVolumes[v.Id]; found {
				continue
			}
			if !evensOut(sourceUsed, sourceSize, targetUsed, targetSize, v.Size) {
				uneven = true
				continue
			}
			if v.ReplicaPlacement > 0 {
				replicaPlacement, _ := super_block.NewReplicaPlacementFromByte(byte(v.ReplicaPlacement))
				if !isGoodMove(replicaPlacement, volumeReplicas[v.Id], fullNode, emptyNode) {
					continue
				}
			}
			return &volumeBalanceMove{volume: v, source: fullNode, target: emptyNode}, uneven
		}
	}
	return nil, uneven
}

// evensOut reports whether moving size bytes from source to target leaves the
// cluster more even: with half of them the target still has to be less full than
// the source without that half. The ratios of planBalanceMove count whole
// volumes and can ask for a move that only swaps the two servers, which the
// next one takes back. Each move that evens out lowers the sum of used²/size
// over the servers, so no layout comes back.
func evensOut(sourceUsed, sourceSize, targetUsed, targetSize float64, size uint64) bool {
	half := float64(size) / 2
	return (targetUsed+half)/targetSize < (sourceUsed-half)/sourceSize
}

func (c *commandVolumeBalance) printBalanceMove(diskType types.DiskType, move volumeBalanceMove, capacityFunc DensityFunc, idealVolumeRatio float64) {
	fullRatio := move.source.localVolumeDensityRatio(capacityFunc)
	emptyNextRatio := move.target.localVolumeDensityNextRatio(capacityFunc)
	fmt.Fprintf(os.Stdout, "%s %.2f %.2f:%.2f\t", diskType.ReadableString(), idealVolumeRatio, fullRatio, emptyNextRatio)
	if c.commandEnv != nil && c.commandEnv.verbose {
		fmt.Fprintf(os.Stdout, "%s %.1f %.1f:%.1f\t", diskType.ReadableString(), idealVolumeRatio*100,
			fullRatio*100, emptyNextRatio*100)
	}
}

func (c *commandVolumeBalance) balanceSelectedVolume(diskType types.DiskType, volumeReplicas map[uint32][]*VolumeReplica, nodes []*Node, sortCandidatesFn func(volumes []*master_pb.VolumeInformationMessage)) error {
	nodesWithCapacity, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, ok := c.planBalance(diskType, nodes)
	if !ok {
		return nil
	}
	maxParallelization := c.maxParallelization
	if maxParallelization < 1 {
		maxParallelization = 1
	}
	failedTargets := make(map[string]struct{})

	for {
		moves := c.reserveBalanceMoves(maxParallelization, diskType, volumeReplicas, nodesWithCapacity,
			sortCandidatesFn, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, failedTargets)
		if len(moves) == 0 {
			return nil
		}
		if err := c.executeBalanceMoves(maxParallelization, moves, volumeReplicas, failedTargets); err != nil {
			return err
		}
		if c.volumesGone {
			// The ideal counted them, and is too high for the rest.
			c.volumesGone = false
			nodesWithCapacity, capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, ok = c.planBalance(diskType, nodes)
			if !ok {
				return nil
			}
		}
	}
}

func (c *commandVolumeBalance) reserveBalanceMoves(maxMoves int, diskType types.DiskType, volumeReplicas map[uint32][]*VolumeReplica, nodesWithCapacity []*Node, sortCandidatesFn func(volumes []*master_pb.VolumeInformationMessage), capacityFunc DensityFunc, loadFunc LoadFunc, idealVolumeRatio float64, volumeSizeLimitMb uint64, failedTargets map[string]struct{}) []volumeBalanceMove {
	c.balanceMu.Lock()
	defer c.balanceMu.Unlock()

	moves := make([]volumeBalanceMove, 0, maxMoves)
	for len(moves) < maxMoves && (c.volumesPerExec == 0 || c.movedCount < c.volumesPerExec) {
		move := c.planBalanceMove(diskType, volumeReplicas, nodesWithCapacity, sortCandidatesFn,
			capacityFunc, loadFunc, idealVolumeRatio, volumeSizeLimitMb, failedTargets)
		if move == nil {
			break
		}
		c.printBalanceMove(diskType, *move, capacityFunc, idealVolumeRatio)
		// Reserve before releasing balanceMu so the next planner iteration observes
		// the updated source, target, replica, and disk accounting.
		adjustAfterMove(move.volume, volumeReplicas, move.source, move.target)
		c.movedCount++
		moves = append(moves, *move)
	}
	return moves
}

func (c *commandVolumeBalance) executeBalanceMoves(maxParallelization int, moves []volumeBalanceMove, volumeReplicas map[uint32][]*VolumeReplica, failedTargets map[string]struct{}) error {
	taskGroups := make([][]ErrorWaitGroupTask, 0, len(moves))
	for _, move := range moves {
		move := move
		taskGroups = append(taskGroups, []ErrorWaitGroupTask{func() error {
			return c.executeBalanceMove(move, volumeReplicas, failedTargets)
		}})
	}
	return executeParallelTaskGroups(maxParallelization, taskGroups)
}

func (c *commandVolumeBalance) executeBalanceMove(move volumeBalanceMove, volumeReplicas map[uint32][]*VolumeReplica, failedTargets map[string]struct{}) error {
	if err := validateVolumeMove(c.commandEnv, move.volume); err != nil {
		return c.failBalanceMove(move, volumeReplicas, failedTargets, err)
	}

	if err := moveVolume(c.commandEnv, move.volume, move.source, move.target, c.ioBytePerSecond, c.applyBalancing); err != nil {
		return c.failBalanceMove(move, volumeReplicas, failedTargets, err)
	}
	return nil
}

func (c *commandVolumeBalance) failBalanceMove(move volumeBalanceMove, volumeReplicas map[uint32][]*VolumeReplica, failedTargets map[string]struct{}, err error) error {
	if c.commandEnv != nil && c.commandEnv.verbose {
		// Keep the error visible before a no-space failure blacklists its target.
		fmt.Fprintf(os.Stdout, "attempt to move one volume error %+v\n", err)
	}
	c.balanceMu.Lock()
	defer c.balanceMu.Unlock()

	rollbackBalanceMove(move, volumeReplicas)
	c.movedCount--
	if errors.Is(err, volume_move.ErrSourceGone) {
		// Deleted since the topology was read, such as with its collection:
		// there is nothing left to move, and the other volumes still are.
		fmt.Fprintf(os.Stdout, "  skipping volume %d: it is no longer on %s\n", move.volume.Id, move.source.info.Id)
		forgetVolume(move.source, move.volume)
		c.volumesGone = true
		return nil
	}
	if strings.Contains(err.Error(), util.ErrVolumeNoSpaceLeft) {
		failedTargets[move.target.info.Id] = struct{}{}
		return nil
	}
	return err
}

func rollbackBalanceMove(move volumeBalanceMove, volumeReplicas map[uint32][]*VolumeReplica) {
	delete(move.target.selectedVolumes, move.volume.Id)
	if move.source.selectedVolumes == nil {
		move.source.selectedVolumes = make(map[uint32]*master_pb.VolumeInformationMessage)
	}
	move.source.selectedVolumes[move.volume.Id] = move.volume

	for _, replica := range volumeReplicas[move.volume.Id] {
		if replica.location.dataNode.Id != move.target.info.Id || replica.location.rack != move.target.rack || replica.location.dc != move.target.dc {
			continue
		}
		loc := newLocation(move.source.dc, move.source.rack, move.source.info)
		replica.location = &loc
		if targetDisk, found := move.target.info.DiskInfos[move.volume.DiskType]; found {
			removeVolumeInfo(targetDisk, move.volume.Id)
			addVolumeCount(targetDisk, -1)
			addDiskFreeBytes(targetDisk, int64(move.volume.Size))
		}
		if sourceDisk, found := move.source.info.DiskInfos[move.volume.DiskType]; found {
			sourceDisk.VolumeInfos = append(sourceDisk.VolumeInfos, move.volume)
			addVolumeCount(sourceDisk, 1)
			addDiskFreeBytes(sourceDisk, -int64(move.volume.Size))
		}
		return
	}
}

// forgetVolume takes a volume that node no longer has out of the plan, so that
// it is not picked again and does not count as data of the node.
func forgetVolume(node *Node, v *master_pb.VolumeInformationMessage) {
	delete(node.selectedVolumes, v.Id)
	if diskInfo, found := node.info.DiskInfos[v.DiskType]; found {
		removeVolumeInfo(diskInfo, v.Id)
		addVolumeCount(diskInfo, -1)
		addDiskFreeBytes(diskInfo, int64(v.Size))
	}
}

func validateVolumeMove(commandEnv *CommandEnv, volume *master_pb.VolumeInformationMessage) error {
	if !commandEnv.isLocked() {
		return fmt.Errorf("lock is lost")
	}
	if volume.RemoteStorageName != "" {
		return fmt.Errorf("does not move volume in remote storage")
	}
	return nil
}

func maybeMoveOneVolume(commandEnv *CommandEnv, volumeReplicas map[uint32][]*VolumeReplica, fullNode *Node, candidateVolume *master_pb.VolumeInformationMessage, emptyNode *Node, applyChange bool) (hasMoved bool, err error) {
	if err = validateVolumeMove(commandEnv, candidateVolume); err != nil {
		return false, err
	}

	if candidateVolume.ReplicaPlacement > 0 {
		replicaPlacement, _ := super_block.NewReplicaPlacementFromByte(byte(candidateVolume.ReplicaPlacement))
		if !isGoodMove(replicaPlacement, volumeReplicas[candidateVolume.Id], fullNode, emptyNode) {
			return false, nil
		}
	}
	if _, found := emptyNode.selectedVolumes[candidateVolume.Id]; !found {
		if err = moveVolume(commandEnv, candidateVolume, fullNode, emptyNode, 0, applyChange); err == nil {
			adjustAfterMove(candidateVolume, volumeReplicas, fullNode, emptyNode)
			return true, nil
		} else {
			return
		}
	}
	return
}

// isRefusedForSpace reports a move that left the volume on the source as it was,
// since the target had no space for it.
func isRefusedForSpace(err error) bool {
	return volume_move.IsNoSpaceLeftError(err) && !errors.Is(err, volume_move.ErrSourceKeptReadonly)
}

func moveVolume(commandEnv *CommandEnv, v *master_pb.VolumeInformationMessage, fullNode *Node, emptyNode *Node, ioBytePerSecond int64, applyChange bool) error {
	collectionPrefix := v.Collection + "_"
	if v.Collection == "" {
		collectionPrefix = ""
	}
	fmt.Fprintf(os.Stdout, "  moving %s volume %s%d %s => %s\n", v.DiskType, collectionPrefix, v.Id, fullNode.info.Id, emptyNode.info.Id)
	if applyChange {
		return volume_move.NewMover(commandEnv.option.GrpcDialOption).LiveMoveVolume(context.Background(), needle.VolumeId(v.Id),
			pb.NewServerAddressFromDataNode(fullNode.info), pb.NewServerAddressFromDataNode(emptyNode.info), volumeBalanceMoveOptions(v, ioBytePerSecond))
	}
	return nil
}

func volumeBalanceMoveOptions(v *master_pb.VolumeInformationMessage, ioBytePerSecond int64) volume_move.VolumeMoveOptions {
	return volume_move.VolumeMoveOptions{
		DiskType:        v.DiskType,
		IoBytePerSecond: ioBytePerSecond,
		IdleTimeout:     5 * time.Second,
		Writer:          os.Stderr,
	}
}

// toBalancerLocation converts a shell replica location to the shared placement
// abstraction, resolving the physical host for machine anti-affinity.
func toBalancerLocation(loc *location) balancer.Location {
	return balancer.Location{
		DataCenter: loc.dc,
		Rack:       loc.rack,
		NodeID:     loc.dataNode.Id,
		Host:       pb.NewServerAddressFromDataNode(loc.dataNode).ToHost(),
	}
}

func isGoodMove(placement *super_block.ReplicaPlacement, existingReplicas []*VolumeReplica, sourceNode, targetNode *Node) bool {
	locs := make([]balancer.Location, len(existingReplicas))
	for i, replica := range existingReplicas {
		locs[i] = toBalancerLocation(replica.location)
	}
	target := balancer.Location{
		DataCenter: targetNode.dc,
		Rack:       targetNode.rack,
		NodeID:     targetNode.info.Id,
		Host:       pb.NewServerAddressFromDataNode(targetNode.info).ToHost(),
	}
	return balancer.IsGoodMove(placement, locs, sourceNode.info.Id, target)
}

// addDiskFreeBytes adjusts a disk's reported free bytes by delta (negative when a
// volume lands on it), so the physical-fullness gate stays consistent as volumes
// move within a single balance run. No-op when the disk reports no physical
// capacity (DiskTotalBytes==0); clamps to [0, DiskTotalBytes].
func addDiskFreeBytes(diskInfo *master_pb.DiskInfo, delta int64) {
	if diskInfo.DiskTotalBytes == 0 {
		return
	}
	free := int64(diskInfo.DiskFreeBytes) + delta
	if free < 0 {
		free = 0
	}
	if uint64(free) > diskInfo.DiskTotalBytes {
		free = int64(diskInfo.DiskTotalBytes)
	}
	diskInfo.DiskFreeBytes = uint64(free)
}

func removeVolumeInfo(diskInfo *master_pb.DiskInfo, volumeId uint32) {
	for i, volumeInfo := range diskInfo.VolumeInfos {
		if volumeInfo.Id == volumeId {
			// order does not matter here, so swap with the last and truncate
			last := len(diskInfo.VolumeInfos) - 1
			diskInfo.VolumeInfos[i] = diskInfo.VolumeInfos[last]
			diskInfo.VolumeInfos[last] = nil
			diskInfo.VolumeInfos = diskInfo.VolumeInfos[:last]
			return
		}
	}
}

func adjustAfterMove(v *master_pb.VolumeInformationMessage, volumeReplicas map[uint32][]*VolumeReplica, fullNode *Node, emptyNode *Node) {
	delete(fullNode.selectedVolumes, v.Id)
	if emptyNode.selectedVolumes != nil {
		emptyNode.selectedVolumes[v.Id] = v
	}
	existingReplicas := volumeReplicas[v.Id]
	for _, replica := range existingReplicas {
		if replica.location.dataNode.Id == fullNode.info.Id &&
			replica.location.rack == fullNode.rack &&
			replica.location.dc == fullNode.dc {
			loc := newLocation(emptyNode.dc, emptyNode.rack, emptyNode.info)
			replica.location = &loc
			// Move the volume's size accounting between disks so that
			// capacityByMinVolumeDensity recomputes ratios correctly on the next
			// iteration. Without this the density view stays stale and the planner
			// keeps draining the same node, moving every volume onto one server.
			if fullDisk, found := fullNode.info.DiskInfos[v.DiskType]; found {
				removeVolumeInfo(fullDisk, v.Id)
				addVolumeCount(fullDisk, -1)
				addDiskFreeBytes(fullDisk, int64(v.Size))
			}
			if emptyDisk, found := emptyNode.info.DiskInfos[v.DiskType]; found {
				// the target server picks its own disk
				moved := proto.Clone(v).(*master_pb.VolumeInformationMessage)
				moved.DiskId = 0
				emptyDisk.VolumeInfos = append(emptyDisk.VolumeInfos, moved)
				addVolumeCount(emptyDisk, 1)
				addDiskFreeBytes(emptyDisk, -int64(v.Size))
			}
			return
		}
	}
}
