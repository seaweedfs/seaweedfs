// Package volume_replica reconciles regular (non-EC) volume replicas: it reads
// per-replica status, builds the union of all live entries onto the most-complete
// replica, and returns that replica. It is shared by the shell (volume.tier.move,
// ec.encode, replica check) and the EC encode worker so a stale replica is never
// used as the basis of an operation.
package volume_replica

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"math"
	"sync"
	"time"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

// ReplicaStatus is the observed state of one volume replica.
type ReplicaStatus struct {
	Location         wdclient.Location
	FileCount        uint64
	FileDeletedCount uint64
	VolumeSize       uint64
	IsReadOnly       bool
	Error            error
}

// GetReplicaStatus retrieves the current status of a single volume replica.
func GetReplicaStatus(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, location wdclient.Location) ReplicaStatus {
	status := ReplicaStatus{Location: location}
	err := operation.WithVolumeServerClient(false, location.ServerAddress(), grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		resp, reqErr := volumeServerClient.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{
			VolumeId: uint32(vid),
		})
		if reqErr != nil {
			return reqErr
		}
		if resp != nil {
			status.FileCount = resp.FileCount
			status.FileDeletedCount = resp.FileDeletedCount
			status.VolumeSize = resp.VolumeSize
			status.IsReadOnly = resp.IsReadOnly
		}
		return nil
	})
	status.Error = err
	return status
}

// GetReplicaStatuses retrieves status for all replicas of a volume in parallel.
func GetReplicaStatuses(grpcDialOption grpc.DialOption, vid needle.VolumeId, locations []wdclient.Location) []ReplicaStatus {
	statuses := make([]ReplicaStatus, len(locations))
	var wg sync.WaitGroup
	for i, location := range locations {
		wg.Add(1)
		go func(i int, location wdclient.Location) {
			defer wg.Done()
			statuses[i] = GetReplicaStatus(context.Background(), grpcDialOption, vid, location)
		}(i, location)
	}
	wg.Wait()
	return statuses
}

// ReadNeedleMeta reads a needle's metadata (e.g. AppendAtNs) from a volume server.
func ReadNeedleMeta(ctx context.Context, grpcDialOption grpc.DialOption, volumeServer pb.ServerAddress, volumeId uint32, needleValue needle_map.NeedleValue) (resp *volume_server_pb.ReadNeedleMetaResponse, err error) {
	err = operation.WithVolumeServerClient(false, volumeServer, grpcDialOption,
		func(client volume_server_pb.VolumeServerClient) error {
			if resp, err = client.ReadNeedleMeta(ctx, &volume_server_pb.ReadNeedleMetaRequest{
				VolumeId: volumeId,
				NeedleId: uint64(needleValue.Key),
				Offset:   needleValue.Offset.ToActualOffset(),
				Size:     int32(needleValue.Size),
			}); err != nil {
				return err
			}
			return nil
		},
	)
	return
}

// unionBuilder builds a union replica by copying missing entries from other replicas.
type unionBuilder struct {
	grpcDialOption grpc.DialOption
	writer         io.Writer
	vid            needle.VolumeId
	collection     string
	apply          bool // false: compare and report only, copy nothing
}

// buildUnionReplica finds the largest replica and copies missing entries from other
// replicas into it. If excludeFromSelection is non-empty, that server won't be
// selected as the target but will still be used as a source for missing entries.
// If unionInto is non-empty, the replica on that server is the target whatever
// its file count.
// Returns the location of the union replica (the one that now has all entries).
// The caller may delete the other replicas once it has used the union replica, so
// a replica that cannot be compared, or a needle that cannot be copied, fails the
// build instead of being skipped.
func (rub *unionBuilder) buildUnionReplica(locations []wdclient.Location, statuses []ReplicaStatus, excludeFromSelection, unionInto string) (wdclient.Location, int, error) {
	if len(locations) == 0 {
		return wdclient.Location{}, 0, fmt.Errorf("no replicas available")
	}
	if len(locations) == 1 {
		if locations[0].Url == excludeFromSelection {
			return wdclient.Location{}, 0, fmt.Errorf("only replica is excluded")
		}
		return locations[0], 0, nil
	}

	// Step 1: Find the largest replica (highest file count) that's not excluded.
	// statuses are supplied by the caller to avoid a redundant status RPC sweep.
	bestIdx := -1
	var bestFileCount uint64
	for i, s := range statuses {
		if unionInto != "" {
			if locations[i].Url == unionInto {
				if s.Error != nil {
					return wdclient.Location{}, 0, fmt.Errorf("status of replica %s: %w", unionInto, s.Error)
				}
				bestIdx, bestFileCount = i, s.FileCount
			}
			continue
		}
		if s.Error == nil && locations[i].Url != excludeFromSelection {
			if bestIdx == -1 || s.FileCount > bestFileCount {
				bestIdx = i
				bestFileCount = s.FileCount
			}
		}
	}

	if bestIdx == -1 {
		return wdclient.Location{}, 0, fmt.Errorf("could not find valid replica (all excluded or errored)")
	}

	bestLocation := locations[bestIdx]
	fmt.Fprintf(rub.writer, "volume %d: selected %s as best replica (file count: %d)\n",
		rub.vid, bestLocation.Url, bestFileCount)

	// Step 2: Read index database from the best replica
	bestDB := needle_map.NewMemDb()
	if bestDB == nil {
		return wdclient.Location{}, 0, fmt.Errorf("failed to allocate in-memory needle DB")
	}
	defer bestDB.Close()

	// Taken before the best replica's index, so a needle another replica took
	// while that index was read counts as written during the sync.
	cutoffFromAtNs := uint64(time.Now().UnixNano())

	// Every row counts as the best replica having the needle, a zero-offset
	// tombstone (an EC decode writes those) included.
	bestIndex, err := copyReplicaIndex(context.Background(), rub.grpcDialOption, rub.vid, rub.collection, bestLocation.ServerAddress())
	if err == nil {
		err = bestDB.LoadFilterFromReaderAt(bytes.NewReader(bestIndex), false, false)
	}
	if err != nil {
		return wdclient.Location{}, 0, fmt.Errorf("read index from best replica %s: %w", bestLocation.Url, err)
	}

	// Read after the index, so a vacuum that ran since then shows. A needle the
	// best replica has no row for is provably a write it missed only where no
	// vacuum could have erased the row of its delete: the best replica was never
	// vacuumed, or the needle is newer than the largest id its vacuums recorded.
	// volume.check.disk -resurrectMissingNeedles follows the same rule.
	bestRevision, bestVacuumedMaxKey, err := VacuumRecord(rub.grpcDialOption, rub.vid, bestLocation.ServerAddress())
	if err != nil {
		return wdclient.Location{}, 0, fmt.Errorf("read vacuum record of best replica %s: %w", bestLocation.Url, err)
	}
	missedWrite := func(key types.NeedleId) bool {
		return bestRevision == 0 || (bestVacuumedMaxKey > 0 && uint64(key) > bestVacuumedMaxKey)
	}

	// Step 3: For each other replica (including excluded), find entries missing from best and copy them
	totalSynced := 0

	for i, loc := range locations {
		if i == bestIdx {
			continue
		}
		if statuses[i].Error != nil {
			return wdclient.Location{}, totalSynced, fmt.Errorf("status of replica %s: %w", loc.Url, statuses[i].Error)
		}

		otherDB := needle_map.NewMemDb()
		if otherDB == nil {
			return wdclient.Location{}, totalSynced, fmt.Errorf("failed to allocate in-memory needle DB for replica %s", loc.Url)
		}

		if err := rub.readIndexDatabase(otherDB, loc.ServerAddress()); err != nil {
			otherDB.Close()
			return wdclient.Location{}, totalSynced, fmt.Errorf("read index from replica %s: %w", loc.Url, err)
		}

		var missingNeedles []needle_map.NeedleValue
		writtenDuringSync, maybeVacuumedDeletes := 0, 0
		visitErr := otherDB.AscendingVisit(func(nv needle_map.NeedleValue) error {
			if nv.Size.IsDeleted() {
				return nil
			}
			if _, found := bestDB.Get(nv.Key); !found {
				// An entry written after the sync started may be a write still in
				// flight. A read-only replica accepts no new writes, so the per-needle
				// metadata RPC is unnecessary then.
				if !statuses[i].IsReadOnly {
					needleMeta, err := ReadNeedleMeta(context.Background(), rub.grpcDialOption, loc.ServerAddress(), uint32(rub.vid), nv)
					if err != nil {
						return fmt.Errorf("read meta of needle %d from %s: %w", nv.Key, loc.Url, err)
					}
					if needleMeta.AppendAtNs > cutoffFromAtNs {
						writtenDuringSync++
						return nil
					}
				}
				if !missedWrite(nv.Key) {
					maybeVacuumedDeletes++
					return nil
				}
				missingNeedles = append(missingNeedles, nv)
			}
			return nil
		})
		otherDB.Close()
		if visitErr != nil {
			return wdclient.Location{}, totalSynced, visitErr
		}

		// Leaving either kind out would drop it with the replica. The stamps come
		// from the volume server's clock, not ours, and copying a needle the best
		// replica deleted before a vacuum would bring the deleted data back.
		if writtenDuringSync > 0 {
			return wdclient.Location{}, totalSynced, fmt.Errorf("replica %s holds %d needles missing from %s that were written after the sync started; retry once the volume is quiet",
				loc.Url, writtenDuringSync, bestLocation.Url)
		}
		if maybeVacuumedDeletes > 0 {
			return wdclient.Location{}, totalSynced, fmt.Errorf("replica %s holds %d needles missing from %s that %s may have deleted before a vacuum, so they are neither copied nor dropped",
				loc.Url, maybeVacuumedDeletes, bestLocation.Url, bestLocation.Url)
		}

		if len(missingNeedles) == 0 {
			continue
		}

		if !rub.apply {
			if statuses[bestIdx].IsReadOnly {
				return wdclient.Location{}, totalSynced, fmt.Errorf("replica %s holds %d needles missing from %s, which is read-only and would refuse them",
					loc.Url, len(missingNeedles), bestLocation.Url)
			}
			fmt.Fprintf(rub.writer, "  would copy %d entries from %s to %s\n", len(missingNeedles), loc.Url, bestLocation.Url)
			for _, nv := range missingNeedles {
				bestDB.Set(nv.Key, nv.Offset, nv.Size)
			}
			totalSynced += len(missingNeedles)
			continue
		}

		syncedFromThis := 0
		for _, nv := range missingNeedles {
			needleBlob, err := rub.readNeedleBlob(loc.ServerAddress(), nv)
			if err != nil {
				return wdclient.Location{}, totalSynced + syncedFromThis, fmt.Errorf("read needle %d from %s (%d of %d missing needles copied): %w",
					nv.Key, loc.Url, syncedFromThis, len(missingNeedles), err)
			}

			if err := rub.writeNeedleBlob(bestLocation.ServerAddress(), nv, needleBlob); err != nil {
				return wdclient.Location{}, totalSynced + syncedFromThis, fmt.Errorf("copy needle %d from %s to %s (%d of %d missing needles copied): %w",
					nv.Key, loc.Url, bestLocation.Url, syncedFromThis, len(missingNeedles), err)
			}

			bestDB.Set(nv.Key, nv.Offset, nv.Size)
			syncedFromThis++
		}

		if syncedFromThis > 0 {
			fmt.Fprintf(rub.writer, "  copied %d entries from %s to %s\n",
				syncedFromThis, loc.Url, bestLocation.Url)
			totalSynced += syncedFromThis
		}
	}

	return bestLocation, totalSynced, nil
}

func (rub *unionBuilder) readIndexDatabase(db *needle_map.MemDb, server pb.ServerAddress) error {
	return loadReplicaIndex(context.Background(), db, rub.grpcDialOption, rub.vid, rub.collection, server)
}

// VacuumRecord reads what a volume replica's vacuums could have erased: its
// compaction revision, zero when it was never vacuumed, and the largest needle
// id it held at its last vacuum, zero unless that was recorded through every
// vacuum up to the live revision.
func VacuumRecord(grpcDialOption grpc.DialOption, vid needle.VolumeId, server pb.ServerAddress) (revision uint32, vacuumedMaxKey uint64, err error) {
	err = operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		resp, reqErr := client.ReadVolumeFileStatus(context.Background(), &volume_server_pb.ReadVolumeFileStatusRequest{
			VolumeId: uint32(vid),
		})
		if resp != nil {
			revision = resp.CompactionRevision
			if vi := resp.GetVolumeInfo(); revision > 0 && vi.GetVacuumedCompactionRevision() == revision {
				vacuumedMaxKey = vi.GetVacuumedMaxFileKey()
			}
		}
		return reqErr
	})
	return
}

func loadReplicaIndex(ctx context.Context, db *needle_map.MemDb, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, server pb.ServerAddress) error {
	data, err := copyReplicaIndex(ctx, grpcDialOption, vid, collection, server)
	if err != nil {
		return err
	}
	return db.LoadFilterFromReaderAt(bytes.NewReader(data), true, false)
}

func copyReplicaIndex(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, server pb.ServerAddress) ([]byte, error) {
	var buf bytes.Buffer

	err := operation.WithVolumeServerClient(true, server, grpcDialOption, func(volumeServerClient volume_server_pb.VolumeServerClient) error {
		copyFileClient, err := volumeServerClient.CopyFile(ctx, &volume_server_pb.CopyFileRequest{
			VolumeId:                 uint32(vid),
			Ext:                      ".idx",
			CompactionRevision:       math.MaxUint32,
			StopOffset:               math.MaxInt64,
			Collection:               collection,
			IsEcVolume:               false,
			IgnoreSourceFileNotFound: false,
		})
		if err != nil {
			return fmt.Errorf("start copy: %w", err)
		}

		for {
			resp, recvErr := copyFileClient.Recv()
			if recvErr == io.EOF {
				break
			}
			if recvErr != nil {
				return fmt.Errorf("receive: %w", recvErr)
			}
			buf.Write(resp.FileContent)
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func (rub *unionBuilder) readNeedleBlob(server pb.ServerAddress, nv needle_map.NeedleValue) ([]byte, error) {
	var needleBlob []byte
	err := operation.WithVolumeServerClient(false, server, rub.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		resp, err := client.ReadNeedleBlob(context.Background(), &volume_server_pb.ReadNeedleBlobRequest{
			VolumeId: uint32(rub.vid),
			Offset:   nv.Offset.ToActualOffset(),
			Size:     int32(nv.Size),
		})
		if err != nil {
			return err
		}
		needleBlob = resp.NeedleBlob
		return nil
	})
	return needleBlob, err
}

func (rub *unionBuilder) writeNeedleBlob(server pb.ServerAddress, nv needle_map.NeedleValue, needleBlob []byte) error {
	return operation.WithVolumeServerClient(false, server, rub.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		_, err := client.WriteNeedleBlob(context.Background(), &volume_server_pb.WriteNeedleBlobRequest{
			VolumeId:   uint32(rub.vid),
			NeedleId:   uint64(nv.Key),
			Size:       int32(nv.Size),
			NeedleBlob: needleBlob,
		})
		return err
	})
}

// SyncAndSelectBestReplica finds the largest replica, copies missing entries from
// other replicas into it to create a union, then returns this union replica for the
// operation. If excludeFromSelection is non-empty, that server won't be selected
// but will still contribute entries. If unionInto is non-empty, the replica on
// that server receives the union instead of the largest one, e.g. a copy a move
// already placed and keeps. The caller may delete the other replicas
// afterwards, so it fails when a replica cannot be compared or a needle cannot be
// copied, and it compares the indexes even when the file counts match: two
// replicas can each lack a needle the other holds. With apply false it copies
// nothing: it reports what it would copy, and fails where the indexes and
// statuses already show that copying would; it reads no needle data. Like
// volume.check.disk, it does not freeze the replicas, so a needle the chosen
// replica writes, deletes and vacuums away while the sync runs can come back.
func SyncAndSelectBestReplica(grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, locations []wdclient.Location, excludeFromSelection, unionInto string, apply bool, writer io.Writer) (wdclient.Location, error) {
	if len(locations) == 0 {
		return wdclient.Location{}, fmt.Errorf("no replicas available for volume %d", vid)
	}
	if unionInto != "" {
		found := false
		for _, loc := range locations {
			found = found || loc.Url == unionInto
		}
		if !found {
			return wdclient.Location{}, fmt.Errorf("volume %d has no replica on %s to reconcile into", vid, unionInto)
		}
	}

	var checkLocations []wdclient.Location
	for _, loc := range locations {
		if loc.Url != excludeFromSelection {
			checkLocations = append(checkLocations, loc)
		}
	}

	if len(checkLocations) == 0 {
		return wdclient.Location{}, fmt.Errorf("no replicas available for volume %d after exclusion", vid)
	}

	if len(checkLocations) == 1 && len(locations) == 1 {
		return checkLocations[0], nil
	}

	statuses := GetReplicaStatuses(grpcDialOption, vid, locations)

	builder := &unionBuilder{
		grpcDialOption: grpcDialOption,
		writer:         writer,
		vid:            vid,
		collection:     collection,
		apply:          apply,
	}

	unionLocation, totalSynced, err := builder.buildUnionReplica(locations, statuses, excludeFromSelection, unionInto)
	if err != nil {
		return wdclient.Location{}, fmt.Errorf("failed to build union replica: %w", err)
	}

	if totalSynced > 0 && !apply {
		fmt.Fprintf(writer, "volume %d: would add %d entries to union replica %s\n", vid, totalSynced, unionLocation.Url)
	} else if totalSynced > 0 {
		fmt.Fprintf(writer, "volume %d: added %d entries to union replica %s\n", vid, totalSynced, unionLocation.Url)
	} else {
		fmt.Fprintf(writer, "volume %d: %s already holds every needle of the other replicas\n", vid, unionLocation.Url)
	}

	return unionLocation, nil
}
