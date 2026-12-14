package shell

import (
	"errors"
	"fmt"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// shadowedVolume is a volume id the cluster holds both as EC shards and as
// regular copies. Reads go to the regular copies, so a needle written to them
// after the encode reads fine but is lost with them.
type shadowedVolume struct {
	collection string
	regular    []pb.ServerAddress
	ecHolders  []pb.ServerAddress
}

func findShadowedVolumes(topologyInfo *master_pb.TopologyInfo) map[uint32]*shadowedVolume {
	volumes := make(map[uint32]*shadowedVolume)
	volume := func(vid uint32) *shadowedVolume {
		v, found := volumes[vid]
		if !found {
			v = &shadowedVolume{}
			volumes[vid] = v
		}
		return v
	}
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, nodeInfo *master_pb.DataNodeInfo) {
		server := pb.NewServerAddressFromDataNode(nodeInfo)
		for _, diskInfo := range nodeInfo.DiskInfos {
			for _, vi := range diskInfo.VolumeInfos {
				v := volume(vi.Id)
				if len(v.regular) == 0 {
					v.collection = vi.Collection
				}
				if !slices.Contains(v.regular, server) {
					v.regular = append(v.regular, server)
				}
			}
			for _, si := range diskInfo.EcShardInfos {
				v := volume(si.Id)
				if !slices.Contains(v.ecHolders, server) {
					v.ecHolders = append(v.ecHolders, server)
				}
			}
		}
	})
	for vid, v := range volumes {
		if len(v.regular) == 0 || len(v.ecHolders) == 0 {
			delete(volumes, vid)
		}
	}
	return volumes
}

// rehomeEntry moves the entry's needles that only a shadowed volume's regular
// copies hold to file ids on volumes that are not shadowed, through the same
// path a restore takes.
func (c *commandFsVerify) rehomeEntry(path util.FullPath, attr *filer_pb.FuseAttributes, rawChunks, chunks []*filer_pb.FileChunk, counts *fsVerifyCounts) {
	var atRisk []*filer_pb.FileChunk
	seen := make(map[string]bool)
	for _, chunk := range chunks {
		v, found := c.shadowed[chunk.Fid.GetVolumeId()]
		fileId := chunk.GetFileIdString()
		if !found || seen[fileId] {
			continue
		}
		seen[fileId] = true
		risk, err := c.shadowedChunkAtRisk(v, chunk.Fid)
		if err != nil {
			fmt.Fprintf(c.writer, "not rehomed %s chunk %s: %v\n", path, fileId, err)
			continue
		}
		if risk {
			atRisk = append(atRisk, chunk)
		}
	}
	if len(atRisk) == 0 {
		return
	}
	if rehomed, _ := c.restoreEntry(path, attr, rawChunks, atRisk); rehomed {
		counts.rehomed++
	}
}

// shadowedChunkAtRisk reports whether the EC volume lacks the chunk's needle
// while a regular copy holds it.
func (c *commandFsVerify) shadowedChunkAtRisk(v *shadowedVolume, fileId *filer_pb.FileId) (bool, error) {
	ecHolds, err := c.ecVolumeHolds(v, fileId)
	if err != nil || ecHolds {
		return false, err
	}
	for _, server := range v.regular {
		if c.needleStatus(server, fileId) == nil {
			return true, nil
		}
	}
	return false, errors.New("neither the EC volume nor a regular copy holds it")
}

// ecVolumeHolds asks EC shard holders for the needle. A holder that also
// holds a regular copy answers from that copy, so it is not asked. A needle
// missing from the .ecx or deleted there is not held.
func (c *commandFsVerify) ecVolumeHolds(v *shadowedVolume, fileId *filer_pb.FileId) (bool, error) {
	var lastErr error
	for _, server := range v.ecHolders {
		if slices.Contains(v.regular, server) {
			continue
		}
		err := c.needleStatus(server, fileId)
		if err == nil {
			return true, nil
		}
		if isNeedleMissingError(err) || isNeedleDeletedError(err) {
			return false, nil
		}
		lastErr = err
	}
	if lastErr == nil {
		return false, errors.New("every EC shard holder also holds a regular copy, so none can tell whether the EC volume holds it")
	}
	return false, fmt.Errorf("cannot tell whether the EC volume holds it: %w", lastErr)
}
