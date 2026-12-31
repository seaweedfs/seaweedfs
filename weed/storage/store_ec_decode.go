package storage

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/klauspost/reedsolomon"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
)

// RestoreDecodedNeedles reads every live needle of a .dat that was written from the data
// shards of ecVolume. One that is damaged there is read from the EC volume, where the
// other shards make up for it, and written again. The caller deletes the shards next, so
// this fails when a needle cannot be restored, unless all of its shards match each other:
// then it was damaged before it was encoded, and is left. isDeleted reports deletes that
// are not in the index yet.
func (s *Store) RestoreDecodedNeedles(ecVolume *erasure_coding.EcVolume, isDeleted func(types.NeedleId) bool, indexBaseFileName, datFileName string) error {
	datFile, err := os.OpenFile(datFileName, os.O_RDWR, 0644)
	if err != nil {
		return err
	}
	dat := backend.NewDiskFile(datFile)
	defer dat.Close()

	restored, lost := 0, 0
	err = erasure_coding.WalkLiveNeedles(indexBaseFileName, func(id types.NeedleId, needleOffset types.Offset, size types.Size) error {
		offset := needleOffset.ToActualOffset()
		n := &needle.Needle{Id: id}
		damage := n.ReadData(dat, offset, size, ecVolume.Version)
		if damage != nil && !isSkippableNeedleReadError(damage) {
			return fmt.Errorf("read needle %s: %w", id, damage)
		}
		if damage == nil && n.Id != id { // the checksum does not cover the header
			damage = fmt.Errorf("its record has the id %s", n.Id)
		}
		if damage == nil || isDeleted(id) {
			return nil
		}
		intervals := ecVolume.LocateEcShardNeedleInterval(ecVolume.Version, offset, size)
		n = &needle.Needle{Id: id}
		record, err := s.readEcNeedleRecord(n, ecVolume, offset, size, intervals)
		if errors.Is(err, ErrorDeleted) {
			return nil
		}
		if err == nil && n.Id != id { // and the cookie beside it may be wrong as well
			err = damage
		}
		if err != nil {
			if checkErr := s.checkEcNeedleAsEncoded(id, ecVolume, intervals); checkErr != nil {
				return fmt.Errorf("needle %s is damaged, and %w: %w", id, checkErr, err)
			}
			glog.Errorf("ec volume %d: needle %s was damaged before it was encoded: %v", ecVolume.VolumeId, id, damage)
			lost++
			if record == nil {
				return nil
			}
		}
		types.NeedleIdToBytes(record[types.CookieSize:types.CookieSize+types.NeedleIdSize], id)
		if _, err := dat.WriteAt(record, offset); err != nil {
			return fmt.Errorf("restore needle %s: %w", id, err)
		}
		glog.Warningf("ec volume %d: needle %s is damaged in a data shard, and restored: %v", ecVolume.VolumeId, id, damage)
		restored++
		return nil
	})
	if err != nil || restored == 0 {
		return err
	}
	glog.V(0).Infof("ec volume %d: restored %d needles, %d were damaged before", ecVolume.VolumeId, restored, lost)
	return dat.Sync()
}

// checkEcNeedleAsEncoded returns nil if the bytes that all shards have of a needle match
// each other, as they did when it was encoded.
func (s *Store) checkEcNeedleAsEncoded(id types.NeedleId, ecVolume *erasure_coding.EcVolume, intervals []erasure_coding.Interval) error {
	ecCtx := ecVolume.ECContext
	enc, err := reedsolomon.New(ecCtx.DataShards, ecCtx.ParityShards)
	if err != nil {
		return err
	}
	check := func(interval erasure_coding.Interval) error {
		size := int(interval.Size)
		weight := int64(size) * int64(ecCtx.Total())
		if weight > ecRecoverBudget {
			weight = ecRecoverBudget
		}
		if err := ecRecoverSem.Acquire(context.Background(), weight); err != nil {
			return err
		}
		defer ecRecoverSem.Release(weight)

		_, offset := ecVolume.IntervalToShardIdAndOffset(interval)
		read, _, _ := s.gatherEcShardIntervals(id, ecVolume, ecCtx, nil, size, offset, ecCtx.Total())
		var missing []int
		for shardId, data := range read {
			if data == nil {
				missing = append(missing, shardId)
			}
		}
		if len(missing) > 0 {
			return fmt.Errorf("shards %v cannot be read, which may restore it: run ec.rebuild first, or wait for their servers", missing)
		}
		if ok, err := enc.Verify(read); err != nil {
			return err
		} else if !ok {
			return errors.New("its shards do not match each other, but could not restore it: delete the file first if it is to be given up")
		}
		return nil
	}
	for _, interval := range intervals {
		if err := check(interval); err != nil {
			return err
		}
	}
	return nil
}
