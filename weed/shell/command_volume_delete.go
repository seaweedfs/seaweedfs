package shell

import (
	"context"
	"flag"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
)

func init() {
	Commands = append(Commands, &commandVolumeDelete{})
}

type commandVolumeDelete struct {
}

func (c *commandVolumeDelete) Name() string {
	return "volume.delete"
}

func (c *commandVolumeDelete) Help() string {
	return `delete a live volume from one volume server

	volume.delete -node <volume server host:port> -volumeId <volume id>
	volume.delete -node <volume server host:port> -volumeId <volume id> -timeout 30s

	This command deletes a volume from one volume server.
	The remote object of a tiered volume is deleted with it only when no other
	volume server lists a copy on the same remote backend.
	The option "-timeout" fails the command if the volume server does not respond in time.

`
}

func (c *commandVolumeDelete) HasTag(CommandTag) bool {
	return false
}

func (c *commandVolumeDelete) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	volDeleteCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	volumeIdInt := volDeleteCommand.Int("volumeId", 0, "the volume id")
	nodeStr := volDeleteCommand.String("node", "", "the volume server <host>:<port>")
	timeout := volDeleteCommand.Duration("timeout", 0, "wall-clock cap on the deletion; 0 = no timeout")
	if err = volDeleteCommand.Parse(args); err != nil {
		return err
	}

	if err = commandEnv.confirmIsLocked(args); err != nil {
		return
	}

	sourceVolumeServer := pb.ServerAddress(*nodeStr)

	volumeId := needle.VolumeId(*volumeIdInt)

	ctx := context.Background()
	if *timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, *timeout)
		defer cancel()
	}

	topologyInfo, _, err := fetchTopologyInfo(ctx, commandEnv, &master_pb.VolumeListRequest{VolumeIds: []uint32{uint32(volumeId)}})
	if err != nil {
		return err
	}
	holder := otherHolderOfRemoteObject(topologyInfo, uint32(volumeId), sourceVolumeServer)
	if holder != "" {
		fmt.Fprintf(writer, "keeping the remote object of volume %d, which %s also uses\n", volumeId, holder)
	}

	return deleteVolume(ctx, commandEnv.option.GrpcDialOption, volumeId, sourceVolumeServer, false, false, holder != "")

}

// otherHolderOfRemoteObject names a volume server other than server whose copy
// of the volume is on the same remote backend, or on any backend when server is
// not listed with a remote copy. The master does not keep remote keys, so two
// objects of one backend cannot be told apart and the object is kept.
func otherHolderOfRemoteObject(topologyInfo *master_pb.TopologyInfo, volumeId uint32, server pb.ServerAddress) (holder string) {
	ownBackends := make(map[string]bool)
	otherBackends := make(map[string]string)
	eachDataNode(topologyInfo, func(_ DataCenterId, _ RackId, dn *master_pb.DataNodeInfo) {
		for _, disk := range dn.DiskInfos {
			for _, v := range disk.VolumeInfos {
				if v.Id != volumeId || v.RemoteStorageName == "" {
					continue
				}
				if volume_move.SameServer(pb.NewServerAddressFromDataNode(dn), server) {
					ownBackends[v.RemoteStorageName] = true
				} else {
					otherBackends[v.RemoteStorageName] = dn.Id
				}
			}
		}
	})
	for backend, id := range otherBackends {
		if len(ownBackends) == 0 || ownBackends[backend] {
			return id
		}
	}
	return ""
}
