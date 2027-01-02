package volume_replica

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
)

type replicaLiveIdx struct {
	loc    wdclient.Location
	rows   int // of its .idx
	live   []types.NeedleId
	missed []types.NeedleId
	// comparedByNs is the latest append time of a record read for missed; a
	// later write to the volume is stamped after it.
	comparedByNs uint64
}

// LiveNeedlesFromIndex walks a compact needle map and returns live NeedleIds
// in key order. Deleted, invalid-size, and zero-offset rows are skipped; Size
// is not part of the comparison since replicas can differ by MIME/flags while
// holding the same ids.
func LiveNeedlesFromIndex(db *needle_map.MemDb) ([]types.NeedleId, error) {
	if db == nil {
		return nil, fmt.Errorf("nil needle index")
	}
	var live []types.NeedleId
	err := db.AscendingVisit(func(nv needle_map.NeedleValue) error {
		if nv.Offset.IsZero() || nv.Size.IsDeleted() || !nv.Size.IsValid() {
			return nil
		}
		live = append(live, nv.Key)
		return nil
	})
	return live, err
}

// EqualLiveNeedleSets reports whether two live NeedleId sets match.
func EqualLiveNeedleSets(a, b []types.NeedleId) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i] != b[i] {
			return false
		}
	}
	return true
}

// RequireCapacitySource returns loc if it is in capacityLocs (FreeVolumeCount>=2).
func RequireCapacitySource(vid needle.VolumeId, loc wdclient.Location, capacityLocs []wdclient.Location) (wdclient.Location, error) {
	if loc.Url == "" {
		return wdclient.Location{}, fmt.Errorf("volume %d: no encode source after idx compare", vid)
	}
	for _, c := range capacityLocs {
		if c.Url == loc.Url {
			return loc, nil
		}
	}
	return wdclient.Location{}, fmt.Errorf("volume %d: selected source %s is not in the FreeVolumeCount>=2 replica set; refusing encode", vid, loc.Url)
}

// SelectSourceIfIndexesMatch copies each replica's .idx and compares live
// NeedleId sets. A needle written once on one replica that another replica
// wrote identically and then tombstoned is a delete the first replica missed:
// it is left out of the comparison, and the source must hold none of them. Any other
// mismatch or a read error aborts. One replica skips the comparison. On match,
// the source is prefer when eligible, else the first eligible replica.
//
// The caller gives up the data of the other replicas for that of the source. So with
// readData the data is read as well: see intactSource.
func SelectSourceIfIndexesMatch(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, locations []wdclient.Location, prefer string, readData bool, writer io.Writer) (wdclient.Location, error) {
	if len(locations) == 0 {
		return wdclient.Location{}, fmt.Errorf("no replicas available for volume %d", vid)
	}
	if len(locations) == 1 {
		if writer != nil {
			fmt.Fprintf(writer, "volume %d: single replica %s, skipping idx set compare\n", vid, locations[0].Url)
		}
		return locations[0], nil
	}

	views, err := compareReplicaIndexes(ctx, grpcDialOption, vid, collection, locations)
	if err != nil {
		return wdclient.Location{}, err
	}
	source, err := chooseSourceFromLiveNeedles(vid, views, prefer, writer)
	if err != nil || !readData {
		return source, err
	}
	return intactSource(vid, source, views, func(view replicaLiveIdx) (map[types.NeedleId]bool, error) {
		return damagedNeedles(ctx, grpcDialOption, vid, view)
	}, writer)
}

// compareReplicaIndexes returns the live needles of each replica, and which of them are
// deletes that it missed.
func compareReplicaIndexes(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, locations []wdclient.Location) ([]replicaLiveIdx, error) {
	views := make([]replicaLiveIdx, 0, len(locations))
	var latest, replaced []*needle_map.MemDb
	defer func() {
		for _, db := range append(latest, replaced...) {
			db.Close()
		}
	}()
	for _, loc := range locations {
		status := GetReplicaStatus(ctx, grpcDialOption, vid, loc)
		if status.Error != nil {
			return nil, fmt.Errorf("volume %d: replica status %s: %w", vid, loc.Url, status.Error)
		}
		data, err := copyReplicaIndex(ctx, grpcDialOption, vid, collection, loc.ServerAddress())
		if err != nil {
			return nil, fmt.Errorf("volume %d: read .idx from %s: %w", vid, loc.Url, err)
		}
		db, earlier := needle_map.NewMemDb(), needle_map.NewMemDb()
		if db == nil || earlier == nil {
			return nil, fmt.Errorf("failed to allocate in-memory needle DB")
		}
		latest, replaced = append(latest, db), append(replaced, earlier)
		if err := loadIndexHistory(data, db, earlier); err != nil {
			return nil, fmt.Errorf("volume %d: load .idx from %s: %w", vid, loc.Url, err)
		}
		live, err := LiveNeedlesFromIndex(db)
		if err != nil {
			return nil, fmt.Errorf("volume %d: walk .idx from %s: %w", vid, loc.Url, err)
		}
		views = append(views, replicaLiveIdx{loc: loc, rows: len(data) / types.NeedleMapEntrySize, live: live})
	}

	lives := make([][]types.NeedleId, len(views))
	for i := range views {
		lives[i] = views[i].live
	}
	missed, err := MissedDeletes(lives, latest, replaced, func(i int, nv needle_map.NeedleValue) (*volume_server_pb.ReadNeedleMetaResponse, error) {
		meta, err := ReadNeedleMeta(ctx, grpcDialOption, locations[i].ServerAddress(), uint32(vid), nv)
		if err != nil {
			return nil, fmt.Errorf("volume %d: read needle %s meta from %s: %w", vid, nv.Key, locations[i].Url, err)
		}
		views[i].comparedByNs = max(views[i].comparedByNs, meta.GetAppendAtNs())
		return meta, nil
	})
	if err != nil {
		return nil, err
	}
	for i := range views {
		views[i].missed = missed[i]
	}
	return views, nil
}

// intactSource returns source if all its needles are intact. If some are damaged on its
// disk, it returns a replica of which no needle is damaged that another one has intact,
// or an error if there is none. A needle that is damaged on all of them is lost already.
func intactSource(vid needle.VolumeId, source wdclient.Location, views []replicaLiveIdx, damagedOn func(replicaLiveIdx) (map[types.NeedleId]bool, error), writer io.Writer) (wdclient.Location, error) {
	damaged := make(map[string]map[types.NeedleId]bool)
	read := func(view replicaLiveIdx) (err error) {
		if damaged[view.loc.Url], err = damagedOn(view); err != nil {
			err = fmt.Errorf("volume %d: read the needles on %s: %w", vid, view.loc.Url, err)
		}
		return err
	}
	at := slices.IndexFunc(views, func(view replicaLiveIdx) bool { return view.loc.Url == source.Url })
	if err := read(views[at]); err != nil {
		return wdclient.Location{}, err
	}
	if len(damaged[source.Url]) == 0 {
		return source, nil
	}
	candidates := []wdclient.Location{source}
	for _, view := range views {
		if view.loc.Url == source.Url {
			continue
		}
		if err := read(view); err != nil {
			return wdclient.Location{}, err
		}
		if len(view.missed) == 0 {
			candidates = append(candidates, view.loc)
		}
	}
	intactElsewhere := func(id types.NeedleId) bool {
		return slices.ContainsFunc(views, func(view replicaLiveIdx) bool { return !damaged[view.loc.Url][id] })
	}
	for _, loc := range candidates {
		lost := 0
		for id := range damaged[loc.Url] {
			if intactElsewhere(id) {
				lost++
			}
		}
		if lost > 0 {
			if writer != nil {
				fmt.Fprintf(writer, "volume %d: %d needle(s) are damaged on %s that another replica has intact; not using it\n", vid, lost, loc.Url)
			}
			continue
		}
		if writer != nil && len(damaged[loc.Url]) > 0 {
			fmt.Fprintf(writer, "volume %d: %d needle(s) are damaged on every replica\n", vid, len(damaged[loc.Url]))
		}
		return loc, nil
	}
	return wdclient.Location{}, fmt.Errorf("volume %d: every replica has needles that are damaged and that another one has intact; refusing to use one of them, run volume.scrub -volumeId %d -repair first", vid, vid)
}

// RequireIntactSource fails if a needle is damaged on source that one of the other
// replicas has intact. The caller is about to delete those, and keeps copies of source.
func RequireIntactSource(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, source wdclient.Location, others []wdclient.Location, writer io.Writer) error {
	read := func(loc wdclient.Location) (index []byte, damaged map[types.NeedleId]bool, err error) {
		if index, err = copyReplicaIndex(ctx, grpcDialOption, vid, collection, loc.ServerAddress()); err != nil {
			return nil, nil, fmt.Errorf("read .idx from %s: %w", loc.Url, err)
		}
		if damaged, err = damagedNeedles(ctx, grpcDialOption, vid, replicaLiveIdx{loc: loc, rows: len(index) / types.NeedleMapEntrySize}); err != nil {
			return nil, nil, fmt.Errorf("read the needles on %s: %w", loc.Url, err)
		}
		return index, damaged, nil
	}
	_, damaged, err := read(source)
	if err != nil || len(damaged) == 0 {
		return err
	}
	for _, loc := range others {
		index, damagedThere, err := read(loc)
		if err != nil {
			return err
		}
		db := needle_map.NewMemDb()
		if err = db.LoadFilterFromReaderAt(bytes.NewReader(index), true, false); err != nil {
			db.Close()
			return fmt.Errorf("load .idx from %s: %w", loc.Url, err)
		}
		intact := 0
		for id := range damaged {
			if nv, found := db.Get(id); found && !nv.Size.IsDeleted() && !damagedThere[id] {
				intact++
			}
		}
		db.Close()
		if intact > 0 {
			return fmt.Errorf("%d needle(s) are damaged on %s that %s has intact, run volume.scrub -volumeId %d -repair first", intact, source.Url, loc.Url, vid)
		}
	}
	if writer != nil {
		fmt.Fprintf(writer, "volume %d: %d needle(s) are damaged on every replica\n", vid, len(damaged))
	}
	return nil
}

// damagedNeedles returns the live needles of a replica whose data on the disk is damaged.
// The volume server reads the whole volume for it. One of an earlier version names none.
func damagedNeedles(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, view replicaLiveIdx) (damaged map[types.NeedleId]bool, err error) {
	err = operation.WithVolumeServerClient(false, view.loc.ServerAddress(), grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		res, err := client.ScrubVolume(ctx, &volume_server_pb.ScrubVolumeRequest{
			Mode:      volume_server_pb.VolumeScrubMode_FULL,
			VolumeIds: []uint32{uint32(vid)},
		})
		if status.Code(err) == codes.Unimplemented {
			return nil
		}
		if err != nil {
			return err
		}
		// A scrub also ends without an error if it cannot open the files, or if they
		// were replaced meanwhile. It knows nothing of the needles it has not read.
		if res.GetTotalFiles() < uint64(view.rows) {
			return fmt.Errorf("the scrub has read %d of %d: %s", res.GetTotalFiles(), view.rows, strings.Join(res.GetDetails(), "; "))
		}
		damaged = make(map[types.NeedleId]bool)
		for _, n := range res.GetBrokenNeedles() {
			damaged[types.NeedleId(n.NeedleId)] = true
		}
		return nil
	})
	return damaged, err
}

// loadIndexHistory loads .idx rows into latest as ReadReplicaIndex does, and
// records in replaced, per key, the last live row that a later row replaced.
func loadIndexHistory(data []byte, latest, replaced *needle_map.MemDb) error {
	return idx.WalkIndexFile(bytes.NewReader(data), 0, func(key types.NeedleId, offset types.Offset, size types.Size) error {
		if prev, found := latest.Get(key); found && !prev.Size.IsDeleted() && prev.Offset != offset {
			if err := replaced.Set(key, prev.Offset, prev.Size); err != nil {
				return err
			}
		}
		if offset.IsZero() {
			return latest.Delete(key)
		}
		return latest.Set(key, offset, size)
	})
}

// MissedDeletes returns, per replica, the needles live there that another
// replica holds as the same write (cookie, CRC, last-modified) followed by a
// tombstone: deletes the replica missed. live holds each replica's sorted live
// ids, latest its index with tombstone rows kept, replaced the last live row a
// later row replaced, and readMeta reads a row's record on replica i. The proof
// comes from the replicas' own indexes. A replica whose index has an earlier
// row for the needle (an overwrite or its own delete) may hold a rewrite, so it
// never counts. Compaction drops such rows, so the live write must also have
// been appended within replicatedWriteSpread of the deleted write, and before
// the tombstone.
func MissedDeletes(live [][]types.NeedleId, latest, replaced []*needle_map.MemDb, readMeta func(replica int, nv needle_map.NeedleValue) (*volume_server_pb.ReadNeedleMetaResponse, error)) ([][]types.NeedleId, error) {
	missed := make([][]types.NeedleId, len(live))
	for i := range live {
		notLiveSomewhere := make(map[types.NeedleId]bool)
		for j := range live {
			if j != i {
				for _, id := range subtractNeedleIds(live[i], live[j]) {
					notLiveSomewhere[id] = true
				}
			}
		}
		if len(notLiveSomewhere) == 0 {
			continue
		}
		for _, id := range live[i] {
			if !notLiveSomewhere[id] {
				continue
			}
			if _, rewritten := replaced[i].Get(id); rewritten {
				continue
			}
			liveRow, found := latest[i].Get(id)
			if !found {
				continue
			}
			var liveMeta *volume_server_pb.ReadNeedleMetaResponse
			for j := range live {
				if j == i {
					continue
				}
				tombstoneRow, found := latest[j].Get(id)
				if !found || !tombstoneRow.Size.IsDeleted() {
					continue
				}
				deletedWrite, found := replaced[j].Get(id)
				if !found {
					continue
				}
				if liveMeta == nil {
					meta, err := readMeta(i, *liveRow)
					if err != nil {
						return nil, err
					}
					liveMeta = meta
				}
				deletedMeta, err := readMeta(j, *deletedWrite)
				if err != nil {
					return nil, err
				}
				if liveMeta.GetCookie() != deletedMeta.GetCookie() || liveMeta.GetCrc() != deletedMeta.GetCrc() ||
					liveMeta.GetLastModified() != deletedMeta.GetLastModified() {
					continue
				}
				if !appendedTogether(liveMeta.GetAppendAtNs(), deletedMeta.GetAppendAtNs()) {
					continue
				}
				tombstoneMeta, err := readMeta(j, *tombstoneRow)
				if err != nil {
					return nil, err
				}
				if liveMeta.GetAppendAtNs() < tombstoneMeta.GetAppendAtNs() {
					missed[i] = append(missed[i], id)
					break
				}
			}
		}
	}
	return missed, nil
}

// replicatedWriteSpread bounds how far apart two replicas stamp one replicated
// write: the forwarding time plus their clock skew.
const replicatedWriteSpread = time.Minute

// appendedTogether reports whether two records were appended within
// replicatedWriteSpread of each other, as one replicated write is.
func appendedTogether(a, b uint64) bool {
	if a < b {
		a, b = b, a
	}
	return a-b <= uint64(replicatedWriteSpread)
}

// subtractNeedleIds returns the ids of sorted a that are not in sorted b.
func subtractNeedleIds(a, b []types.NeedleId) []types.NeedleId {
	if len(b) == 0 {
		return a
	}
	var out []types.NeedleId
	j := 0
	for _, id := range a {
		for j < len(b) && b[j] < id {
			j++
		}
		if j < len(b) && b[j] == id {
			continue
		}
		out = append(out, id)
	}
	return out
}

// ErrNoLiveNeedle is for replicas that agree, but have no needle left. The source
// comes with it, for a caller that can use one without needles.
var ErrNoLiveNeedle = errors.New("no data-bearing replicas")

func chooseSourceFromLiveNeedles(vid needle.VolumeId, views []replicaLiveIdx, prefer string, writer io.Writer) (wdclient.Location, error) {
	if len(views) == 0 {
		return wdclient.Location{}, fmt.Errorf("volume %d: no data-bearing replicas", vid)
	}

	reference := subtractNeedleIds(views[0].live, views[0].missed)
	referenceUrl := views[0].loc.Url
	for _, view := range views[1:] {
		agreed := subtractNeedleIds(view.live, view.missed)
		if !EqualLiveNeedleSets(reference, agreed) {
			return wdclient.Location{}, fmt.Errorf("volume %d: replica %s live NeedleId set does not match %s (%d vs %d entries); refusing to use one of them (no union), see volume.check.disk -volumeId %d -slow",
				vid, view.loc.Url, referenceUrl, len(agreed), len(reference), vid)
		}
	}

	var source *replicaLiveIdx
	missedDeletes := 0
	for i := range views {
		if len(views[i].missed) > 0 {
			missedDeletes += len(views[i].missed)
			if writer != nil {
				fmt.Fprintf(writer, "volume %d: replica %s missed %d delete(s) that another replica applied later; not using it\n",
					vid, views[i].loc.Url, len(views[i].missed))
			}
			continue
		}
		if source == nil || views[i].loc.Url == prefer {
			source = &views[i]
		}
	}
	if source == nil {
		return wdclient.Location{}, fmt.Errorf("volume %d: every replica missed a delete another replica applied; refusing to use one of them (no union), run volume.check.disk -volumeId %d -slow -syncDeleted -apply first", vid, vid)
	}
	if len(reference) == 0 {
		return source.loc, fmt.Errorf("volume %d: %w", vid, ErrNoLiveNeedle)
	}

	if writer != nil {
		if missedDeletes == 0 {
			fmt.Fprintf(writer, "volume %d: all %d data replicas are consistent (matching live idx sets, %d needles)\n",
				vid, len(views), len(reference))
		} else {
			fmt.Fprintf(writer, "volume %d: all %d data replicas are consistent apart from %d missed delete(s) (%d needles); using %s\n",
				vid, len(views), missedDeletes, len(reference), source.loc.Url)
		}
	}
	return source.loc, nil
}

// ReadReplicaIndex streams a replica's .idx into an in-memory compact map.
func ReadReplicaIndex(ctx context.Context, grpcDialOption grpc.DialOption, vid needle.VolumeId, collection string, server pb.ServerAddress) (*needle_map.MemDb, error) {
	db := needle_map.NewMemDb()
	if db == nil {
		return nil, fmt.Errorf("failed to allocate in-memory needle DB")
	}
	if err := loadReplicaIndex(ctx, db, grpcDialOption, vid, collection, server); err != nil {
		db.Close()
		return nil, err
	}
	return db, nil
}
