package storage

import (
	"errors"
	"fmt"
	"os"
	"slices"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// RestoreDecodedNeedles reads every live needle of a .dat that was written from the data
// shards of ecVolume. One that is damaged there is read from the EC volume, where the
// other shards make up for it, and written again. The caller deletes the shards next, so
// this fails when a needle cannot be restored while a shard that may do it is missing.
// With every shard read, the needle was damaged before it was encoded, and is left.
func (s *Store) RestoreDecodedNeedles(ecVolume *erasure_coding.EcVolume, indexBaseFileName, datFileName string) error {
	datFile, err := os.OpenFile(datFileName, os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	dat := backend.NewDiskFile(datFile)
	defer dat.Close()

	restored, lost := 0, 0
	err = erasure_coding.WalkLiveNeedles(indexBaseFileName, func(id types.NeedleId, needleOffset types.Offset, size types.Size) error {
		offset := needleOffset.ToActualOffset()
		readErr := (&needle.Needle{Id: id}).ReadData(dat, offset, size, ecVolume.Version)
		if readErr == nil {
			return nil
		}
		if !isSkippableNeedleReadError(readErr) {
			return fmt.Errorf("read needle %s: %w", id, readErr)
		}
		intervals := ecVolume.LocateEcShardNeedleInterval(ecVolume.Version, offset, size)
		record, err := s.readEcNeedleRecord(&needle.Needle{Id: id}, ecVolume, offset, size, intervals)
		if errors.Is(err, ErrorDeleted) {
			return nil
		}
		if err != nil {
			if missing := s.missingEcShards(id, ecVolume, intervals); len(missing) > 0 {
				return fmt.Errorf("needle %s is damaged, and shards %v cannot be read, which may restore it: run ec.rebuild first, or wait for their servers: %w", id, missing, err)
			}
			glog.Errorf("ec volume %d: needle %s was damaged before it was encoded: %v", ecVolume.VolumeId, id, readErr)
			lost++
			return nil
		}
		if _, err := dat.WriteAt(record, offset); err != nil {
			return fmt.Errorf("restore needle %s: %w", id, err)
		}
		glog.Warningf("ec volume %d: needle %s is damaged in a data shard, restored from the other shards: %v", ecVolume.VolumeId, id, readErr)
		restored++
		return nil
	})
	if err != nil || restored == 0 {
		return err
	}
	glog.V(0).Infof("ec volume %d: restored %d needles, %d were damaged before", ecVolume.VolumeId, restored, lost)
	return dat.Sync()
}

// missingEcShards returns the shards of which the bytes of a needle cannot be read, here
// or on another server.
func (s *Store) missingEcShards(id types.NeedleId, ecVolume *erasure_coding.EcVolume, intervals []erasure_coding.Interval) (missing []erasure_coding.ShardId) {
	total := ecVolume.ECContext.Total()
	for _, interval := range intervals {
		_, offset := ecVolume.IntervalToShardIdAndOffset(interval)
		read, _, _ := s.gatherEcShardIntervals(id, ecVolume, ecVolume.ECContext, nil, int(interval.Size), offset, total)
		for shardId, data := range read {
			if data == nil && !slices.Contains(missing, erasure_coding.ShardId(shardId)) {
				missing = append(missing, erasure_coding.ShardId(shardId))
			}
		}
	}
	slices.Sort(missing)
	return missing
}
