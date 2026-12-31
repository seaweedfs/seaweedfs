package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"slices"
	"strconv"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func init() {
	Commands = append(Commands, &commandVolumeScrub{})
}

type commandVolumeScrub struct {
	env               *CommandEnv
	volumeServerAddrs []pb.ServerAddress
	volumeIDs         map[pb.ServerAddress][]uint32
	mode              volume_server_pb.VolumeScrubMode
	grpcDialOption    grpc.DialOption
	broken            map[pb.ServerAddress]*volume_server_pb.ScrubVolumeResponse
}

func (c *commandVolumeScrub) Name() string {
	return "volume.scrub"
}

func (c *commandVolumeScrub) Help() string {
	return `scrubs volume contents on volume servers.

	Supports either scrubbing only needle data, or deep scrubbing file contents as well.

	Scrubbing can be limited to specific volume IDs for specific volume servers.
	By default, all volume IDs across all servers are processed.

	With -repair, a needle that is damaged on one server is written there again from
	another replica of the volume, if that has it intact. The volume has to be writable.
	The old record stays in the volume, and a scrub reports it, until the volume is
	vacuumed. Repair a volume before that: a vacuum drops the needles that are damaged.

`
}

func (c *commandVolumeScrub) HasTag(CommandTag) bool {
	return false
}

func (c *commandVolumeScrub) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	volScrubCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	nodesStr := volScrubCommand.String("node", "", "comma-separated list of volume server <host>:<port> (optional)")
	volumeIDsStr := volScrubCommand.String("volumeId", "", "comma-separated volume IDs to process (optional)")
	mode := volScrubCommand.String("mode", "full", "scrubbing mode (index/local/full/reads)")
	markBrokenReadonly := volScrubCommand.Bool("markBrokenReadonly", false, "whether to flag volumes with scrub failures as read-only")
	repair := volScrubCommand.Bool("repair", false, "write damaged needles again from another replica that has them intact")
	maxParallelization := volScrubCommand.Int("maxParallelization", DefaultMaxParallelization, "run up to X tasks in parallel, whenever possible")
	showDetails := volScrubCommand.Bool("details", false, "display scrub result details, if available")

	if err = volScrubCommand.Parse(args); err != nil {
		return err
	}
	if *repair && *markBrokenReadonly {
		return fmt.Errorf("-repair writes to the broken volumes, so it does not go with -markBrokenReadonly")
	}
	if *repair && strings.EqualFold(*mode, "index") {
		return fmt.Errorf("-mode index reads no needles, so it finds none for -repair")
	}
	if err = commandEnv.confirmIsLocked(args); err != nil {
		return
	}

	volumeIDs := []uint32{}
	if *volumeIDsStr != "" {
		for _, vids := range strings.Split(*volumeIDsStr, ",") {
			vids = strings.TrimSpace(vids)
			if vids == "" {
				continue
			}
			if vid, err := strconv.ParseUint(vids, 10, 32); err == nil {
				volumeIDs = append(volumeIDs, uint32(vid))
			} else {
				return fmt.Errorf("invalid volume ID %q", vids)
			}
		}
		// no ids at all would scrub every volume
		if len(volumeIDs) == 0 {
			return fmt.Errorf("no volume ID in -volumeId %q", *volumeIDsStr)
		}
	}

	switch strings.ToUpper(*mode) {
	case "INDEX":
		c.mode = volume_server_pb.VolumeScrubMode_INDEX
	case "LOCAL":
		c.mode = volume_server_pb.VolumeScrubMode_LOCAL
	case "FULL":
		c.mode = volume_server_pb.VolumeScrubMode_FULL
	case "READS":
		// only meaningful for EC volumes; accepted here so one mode name works on both commands
		c.mode = volume_server_pb.VolumeScrubMode_READS
	default:
		return fmt.Errorf("unsupported scrubbing mode %q", *mode)
	}
	c.env = commandEnv
	if c.volumeServerAddrs, c.volumeIDs, err = collectScrubTargets(commandEnv, *nodesStr, volumeIDs, func(disk *master_pb.DiskInfo) (vids []uint32) {
		for _, v := range disk.VolumeInfos {
			vids = append(vids, v.Id)
		}
		return
	}); err != nil {
		return err
	}
	fmt.Fprintf(writer, "using %s mode\n", c.mode.String())

	c.broken = make(map[pb.ServerAddress]*volume_server_pb.ScrubVolumeResponse)
	err = c.scrubVolumes(writer, *maxParallelization, *markBrokenReadonly, *showDetails)
	if *repair {
		// also if some of the servers did not answer
		err = errors.Join(err, c.repairNeedles(writer, *maxParallelization))
	}
	return err
}

func (c *commandVolumeScrub) scrubVolumes(writer io.Writer, maxParallelization int, markBrokenReadonly bool, showDetails bool) error {
	var brokenVolumesStr []string
	var details []string
	var totalVolumes, brokenVolumes, totalFiles uint64
	var mu sync.Mutex

	ewg := NewErrorWaitGroup(maxParallelization)
	count, answered := 0, 0
	for _, addr := range c.volumeServerAddrs {
		ewg.Add(func() error {
			mu.Lock()
			count++
			fmt.Fprintf(writer, "Scrubbing %s (%d/%d)...\n", addr.String(), count, len(c.volumeServerAddrs))
			mu.Unlock()

			err := operation.WithVolumeServerClient(false, addr, c.env.option.GrpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
				res, err := volumeServerClient.ScrubVolume(context.Background(), &volume_server_pb.ScrubVolumeRequest{
					Mode:                      c.mode,
					VolumeIds:                 c.volumeIDs[addr],
					MarkBrokenVolumesReadonly: markBrokenReadonly,
				})
				if err != nil {
					return err
				}

				mu.Lock()
				defer mu.Unlock()

				answered++
				totalVolumes += res.GetTotalVolumes()
				totalFiles += res.GetTotalFiles()
				brokenVolumes += uint64(len(res.GetBrokenVolumeIds()))
				for _, d := range res.GetDetails() {
					details = append(details, fmt.Sprintf("[%s] %s", addr, d))
				}
				for _, vid := range res.GetBrokenVolumeIds() {
					brokenVolumesStr = append(brokenVolumesStr, fmt.Sprintf("%s:%v", addr, vid))
				}
				if len(res.GetBrokenVolumeIds()) != 0 {
					c.broken[addr] = res
				}

				return nil
			})
			return err
		})
	}
	err := ewg.Wait()
	if answered == 0 {
		return err
	}

	fmt.Fprintf(writer, "Scrubbed %d files and %d volumes on %d nodes\n", totalFiles, totalVolumes, answered)
	if brokenVolumes != 0 {
		fmt.Fprintf(writer, "\nGot scrub failures on %d volumes :(\n", brokenVolumes)
		fmt.Fprintf(writer, "Affected volumes: %s\n", strings.Join(brokenVolumesStr, ", "))
		if showDetails && len(details) != 0 {
			fmt.Fprintf(writer, "Details:\n\t%s\n", strings.Join(details, "\n\t"))
		}
	}
	return err
}

// repairNeedles writes the needles that are damaged on a server again, from another
// replica of their volume.
func (c *commandVolumeScrub) repairNeedles(writer io.Writer, maxParallelization int) error {
	if len(c.broken) == 0 {
		return nil
	}
	topologyInfo, _, err := collectTopologyInfo(c.env, 0)
	if err != nil {
		return err
	}
	volumeReplicas, _ := collectVolumeReplicaLocations(topologyInfo)

	var mu sync.Mutex
	var repaired, total int
	fmt.Fprintf(writer, "\nRepairing damaged needles from other replicas...\n")
	ewg := NewErrorWaitGroup(maxParallelization)
	for addr, res := range c.broken {
		byVolume := make(map[uint32][]*volume_server_pb.BrokenNeedle)
		for _, n := range res.BrokenNeedles {
			byVolume[n.VolumeId] = append(byVolume[n.VolumeId], n)
		}
		// An earlier version of the server names no needles. And what is damaged can be
		// the index, or a record that is not read anymore.
		if unnamed := slices.DeleteFunc(slices.Clone(res.BrokenVolumeIds), func(vid uint32) bool { return byVolume[vid] != nil }); len(unnamed) != 0 {
			mu.Lock()
			fmt.Fprintf(writer, "volumes %v on %s: nothing repaired, the server names no damaged needles there\n", unnamed, addr)
			mu.Unlock()
		}
		for vid, needles := range byVolume {
			ewg.Add(func() error {
				left, err := c.repairVolume(addr, needles, volumeReplicas[vid])
				mu.Lock()
				defer mu.Unlock()
				total += len(needles)
				repaired += len(needles) - len(left)
				fmt.Fprintf(writer, "volume %d on %s: repaired %d of %d damaged needles\n", vid, addr, len(needles)-len(left), len(needles))
				if err != nil {
					fmt.Fprintf(writer, "\t%v\n", err)
				}
				for _, n := range left {
					if len(n.reasons) != 0 {
						fmt.Fprintf(writer, "\tneedle %s: %s\n", types.NeedleId(n.NeedleId).FileId(vid), strings.Join(n.reasons, ", "))
					}
				}
				return nil
			})
		}
	}
	if err := ewg.Wait(); err != nil {
		return err
	}
	if total != 0 {
		fmt.Fprintf(writer, "Repaired %d of %d damaged needles\n", repaired, total)
	}
	if repaired != 0 {
		fmt.Fprintf(writer, "The old records of these are reported until their volumes are vacuumed.\n")
	}
	if repaired != total {
		fmt.Fprintf(writer, "A vacuum drops the needles that are still damaged.\n")
	}
	return nil
}

// unrepairedNeedle is a damaged needle, with why each replica that was asked cannot help.
type unrepairedNeedle struct {
	*volume_server_pb.BrokenNeedle
	reasons []string
}

// repairVolume writes damaged needles of one volume to the server at addr again, and
// returns those that no other replica has intact.
func (c *commandVolumeScrub) repairVolume(addr pb.ServerAddress, damaged []*volume_server_pb.BrokenNeedle, replicas []*VolumeReplica) (left []unrepairedNeedle, err error) {
	for _, n := range damaged {
		left = append(left, unrepairedNeedle{BrokenNeedle: n})
	}
	for _, replica := range replicas {
		source := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		if source == addr {
			continue
		}
		if len(left) == 0 {
			break
		}
		if left, err = c.repairFrom(source, replica.info, addr, left); err != nil {
			return left, err
		}
	}
	for i := range left {
		if left[i].reasons == nil {
			left[i].reasons = []string{"there is no other replica"}
		}
	}
	return left, nil
}

// repairFrom is repairVolume with one replica to take the needles from.
func (c *commandVolumeScrub) repairFrom(source pb.ServerAddress, volume *master_pb.VolumeInformationMessage, addr pb.ServerAddress, damaged []unrepairedNeedle) (left []unrepairedNeedle, err error) {
	vcd := &volumeCheckDisk{commandEnv: c.env, writer: io.Discard}
	index := needle_map.NewMemDb()
	defer index.Close()
	indexErr := vcd.readIndexDatabase(index, volume.Collection, volume.Id, source)
	for i, n := range damaged {
		needleErr := indexErr
		var record []byte
		if needleErr == nil {
			record, needleErr = c.intactRecord(vcd, source, volume, index, n.BrokenNeedle)
		}
		if needleErr == nil {
			err := operation.WithVolumeServerClient(false, addr, c.env.option.GrpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
				_, err := client.WriteNeedleBlob(context.Background(), &volume_server_pb.WriteNeedleBlobRequest{
					VolumeId: n.VolumeId, NeedleId: n.NeedleId, Size: n.Size, NeedleBlob: record, Repair: true,
				})
				return err
			})
			if err == nil {
				continue
			}
			// The volume server decides whether the needle is still the damaged one, and
			// whether this is the same needle: writes and deletes go on meanwhile.
			if status.Code(err) != codes.FailedPrecondition {
				// a volume that does not take one needle does not take the others either
				return append(left, damaged[i:]...), fmt.Errorf("the volume takes no needle: %w", err)
			}
			needleErr = errors.New(status.Convert(err).Message())
		}
		n.reasons = append(n.reasons, fmt.Sprintf("%s: %v", source, needleErr))
		left = append(left, n)
	}
	return left, nil
}

// intactRecord reads the record of a needle from a replica, and checks it: the replica
// may have it damaged, too.
func (c *commandVolumeScrub) intactRecord(vcd *volumeCheckDisk, source pb.ServerAddress, volume *master_pb.VolumeInformationMessage, index *needle_map.MemDb, d *volume_server_pb.BrokenNeedle) ([]byte, error) {
	value, found := index.Get(types.NeedleId(d.NeedleId))
	if !found || value.Size.IsDeleted() {
		return nil, errors.New("does not have it")
	}
	if int32(value.Size) != d.Size {
		return nil, fmt.Errorf("has another version of it, of size %d and not %d", value.Size, d.Size)
	}
	record, err := vcd.readSourceNeedleBlob(source, d.VolumeId, *value)
	if err != nil {
		return nil, err
	}
	n := new(needle.Needle)
	if err := n.ReadBytes(record, value.Offset.ToActualOffset(), value.Size, needle.Version(volume.Version)); err != nil {
		return nil, err
	}
	if n.Id != types.NeedleId(d.NeedleId) {
		return nil, fmt.Errorf("has the record of needle %d in its place", n.Id)
	}
	return record, nil
}
