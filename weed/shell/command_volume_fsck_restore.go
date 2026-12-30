package shell

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc"
)

// restoreReplica is one copy of a volume, with the index its server reported.
type restoreReplica struct {
	dataNodeId string
	vinfo      VInfo
	index      *needle_map.MemDb
}

// replicaNeedles is what the restore asks of the volume servers.
type replicaNeedles interface {
	// cookie returns the cookie of a needle that the replica has now.
	cookie(rep *restoreReplica, volumeId uint32, key types.NeedleId) (types.Cookie, error)
	// read returns the needle's record as it is stored, checked against its
	// checksum.
	read(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue) ([]byte, *needle.Needle, error)
	write(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue, record []byte) error
	// remove deletes a needle on this replica only.
	remove(rep *restoreReplica, volumeId uint32, key types.NeedleId, cookie types.Cookie) error
	// makeWritable lifts the read-only mark of the replica, and returns what
	// puts the same mark back, also when it failed half-way. It returns nil for
	// a replica that has no mark.
	makeWritable(rep *restoreReplica, volumeId uint32) (putBack func() error, err error)
}

var (
	errReplicaReadOnly = errors.New("read-only, only -restoreToReadOnly copies to it")
	errDiskSpaceLow    = errors.New("its server is low on disk space")
	errUnreferenced    = errors.New("its file does not have it any more")
	// errManifestUnreadable leaves it open what else than its direct chunks a file has.
	errManifestUnreadable = errors.New("its chunk manifest cannot be read")
)

// restoreCallTime bounds each call to a server: a replica may have been made
// writable, and gets its mark back only after them.
const restoreCallTime = 2 * time.Minute

// chunkRestorer copies chunks that the filer references from a replica that has
// them to one whose index does not know them. volume.check.disk cannot tell on
// a vacuumed replica whether an absent needle was never written there or was
// deleted; that a file still references it says it was not deleted.
type chunkRestorer struct {
	writer     io.Writer
	apply      bool
	toReadOnly bool // copy to read-only replicas as well
	needles    replicaNeedles
	// inFile reports whether the file at the item's path still references it.
	inFile func(volumeId uint32, item *Item) (bool, error)

	referenced, missing, restored, failed, deleted, lost int
}

// restoreVolume checks every chunk of one volume that files reference against
// the indexes of all its replicas. eachItem goes through these references.
func (r *chunkRestorer) restoreVolume(volumeId uint32, replicas []*restoreReplica, eachItem func(fn func(item *Item)) error) (err error) {
	madeWritable := make(map[*restoreReplica]func() error)
	defer func() {
		for rep, putBack := range madeWritable {
			if markErr := putBack(); markErr != nil {
				err = errors.Join(err, fmt.Errorf("the replica on %s was made writable for the restore and is not read-only again: %w", rep.dataNodeId, markErr))
				continue
			}
			fmt.Fprintf(r.writer, "volume %d on %s is read-only again\n", volumeId, rep.dataNodeId)
		}
	}()

	type chunk struct {
		key    types.NeedleId
		cookie types.Cookie
	}
	done := make(map[chunk]bool) // false when the paths so far do not lead to it any more
	return eachItem(func(item *Item) {
		c := chunk{types.NeedleId(item.fileKey), types.Cookie(item.cookie)}
		finished, again := done[c]
		if finished {
			return
		}
		done[c] = true
		if !again {
			r.referenced++
		}

		var holders, lacking, deleted []*restoreReplica
		for _, rep := range replicas {
			nv, found := rep.index.Get(c.key)
			switch {
			case !found:
				lacking = append(lacking, rep)
			case nv.Offset.IsZero() || nv.Size.IsDeleted():
				deleted = append(deleted, rep)
			default:
				holders = append(holders, rep)
			}
		}
		if len(lacking)+len(deleted) == 0 {
			return
		}
		name := fmt.Sprintf("%d,%x%08x %s", volumeId, item.fileKey, item.cookie, item.path)
		if len(holders) == 0 {
			r.lost++
			fmt.Fprintf(r.writer, "LOST %s: on no replica, absent from %d and deleted on %d\n", name, len(lacking), len(deleted))
			return
		}
		if !again {
			r.missing += len(lacking)
			r.deleted += len(deleted)
			for _, rep := range deleted {
				fmt.Fprintf(r.writer, "DELETED %s: %s has deleted it, %s has it; left as it is\n", name, rep.dataNodeId, holders[0].dataNodeId)
			}
		}
		for _, rep := range lacking {
			err := r.restoreChunk(volumeId, item, name, holders, rep, madeWritable)
			if errors.Is(err, errUnreferenced) {
				fmt.Fprintf(r.writer, "UNREFERENCED %s: %v\n", name, err)
				done[c] = false // another path may lead to it, a hard link for one
				return
			}
			if err != nil {
				r.failed++
				fmt.Fprintf(r.writer, "FAILED %s: %s lacks it: %v\n", name, rep.dataNodeId, err)
			}
		}
	})
}

// restoreChunk copies one chunk to target from the first of holders that has it
// intact. The indexes were read before the filer was, and that may have taken
// long, so everybody is asked again: the chunk may have been deleted, or have
// reached target, since.
func (r *chunkRestorer) restoreChunk(volumeId uint32, item *Item, name string, holders []*restoreReplica, target *restoreReplica, madeWritable map[*restoreReplica]func() error) error {
	key, cookie := types.NeedleId(item.fileKey), types.Cookie(item.cookie)
	switch stored, err := r.needles.cookie(target, volumeId, key); {
	case err == nil && stored == cookie:
		fmt.Fprintf(r.writer, "PRESENT %s: %s has it by now\n", name, target.dataNodeId)
		return nil
	case err == nil:
		return fmt.Errorf("it has one of this id with cookie %08x by now", uint32(stored))
	case !isNeedleMissingError(err): // deleted since, or no answer
		return err
	}
	readOnly := target.vinfo.isReadOnly && !r.toReadOnly
	if readOnly && r.apply {
		return errReplicaReadOnly
	}
	var errs []error
	for _, source := range holders {
		stored, err := r.needles.cookie(source, volumeId, key)
		if err == nil && stored != cookie {
			err = fmt.Errorf("its cookie there is %08x", uint32(stored))
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", source.dataNodeId, err))
			continue
		}
		nv, _ := source.index.Get(key)
		if !r.apply {
			fmt.Fprintf(r.writer, "RESTORE (simulated) %s: %s lacks it, %s has it, size %d\n", name, target.dataNodeId, source.dataNodeId, nv.Size)
			if readOnly {
				fmt.Fprintf(r.writer, "  %s: %v\n", target.dataNodeId, errReplicaReadOnly)
			}
			return nil
		}
		record, n, err := r.needles.read(source, volumeId, *nv)
		if err == nil && (n.Id != key || n.Cookie != cookie) {
			// compacted since its index was read
			err = fmt.Errorf("needle %s with cookie %08x is at its place", n.Id, uint32(n.Cookie))
		}
		if err != nil {
			errs = append(errs, fmt.Errorf("%s: %w", source.dataNodeId, err))
			continue
		}
		if target.vinfo.isReadOnly && madeWritable[target] == nil {
			putBack, err := r.needles.makeWritable(target, volumeId)
			if putBack != nil {
				fmt.Fprintf(r.writer, "volume %d on %s is made writable to copy to it\n", volumeId, target.dataNodeId)
				madeWritable[target] = putBack
			}
			if err != nil {
				return fmt.Errorf("read-only, and not made writable: %w", err)
			}
		}
		if referenced, err := r.inFile(volumeId, item); err != nil {
			return fmt.Errorf("look up its file again: %w", err)
		} else if !referenced {
			return errUnreferenced
		}
		if err := r.needles.write(target, volumeId, *nv, record); err != nil {
			return err
		}
		if _, err := r.needles.cookie(target, volumeId, key); err != nil {
			return fmt.Errorf("copied, but not read there: %w", err)
		}
		kept, err := r.settleCopy(volumeId, item, name, source, target)
		if err != nil {
			return fmt.Errorf("copied, but %w", err)
		}
		if kept {
			r.restored++
			fmt.Fprintf(r.writer, "RESTORED %s: to %s from %s, size %d\n", name, target.dataNodeId, source.dataNodeId, nv.Size)
		}
		return nil
	}
	return errors.Join(errs...)
}

// settleCopy looks whether the chunk was deleted while it was copied. Its file
// gives it up first, and then the delete goes to every replica. One that got to
// target before the copy found nothing there, so it is done again. Without a
// delete the copy is kept: the file may just have another name by now.
func (r *chunkRestorer) settleCopy(volumeId uint32, item *Item, name string, source, target *restoreReplica) (kept bool, err error) {
	referenced, err := r.inFile(volumeId, item)
	if err != nil {
		return false, fmt.Errorf("its file cannot be looked up to see whether it was deleted meanwhile: %w", err)
	}
	if referenced {
		return true, nil
	}
	key, cookie := types.NeedleId(item.fileKey), types.Cookie(item.cookie)
	switch _, err := r.needles.cookie(source, volumeId, key); {
	case err == nil:
		fmt.Fprintf(r.writer, "UNREFERENCED %s: its file gave it up while it was copied, an orphan on %s if no other has it\n", name, target.dataNodeId)
		return true, nil
	case !isNeedleMissingError(err) && !strings.Contains(err.Error(), storage.ErrorDeleted.Error()):
		return false, fmt.Errorf("its file gave it up meanwhile, and %s does not tell whether it was deleted: %w", source.dataNodeId, err)
	}
	if err := r.needles.remove(target, volumeId, key, cookie); err != nil {
		return false, fmt.Errorf("it was deleted meanwhile, and %s keeps the copy: %w", target.dataNodeId, err)
	}
	fmt.Fprintf(r.writer, "UNREFERENCED %s: it was deleted while it was copied to %s, and is deleted there as well\n", name, target.dataNodeId)
	return false, nil
}

// volumeServerNeedles is replicaNeedles on real volume servers.
type volumeServerNeedles struct {
	grpcDialOption grpc.DialOption
}

func (s volumeServerNeedles) call(rep *restoreReplica, fn func(ctx context.Context, client volume_server_pb.VolumeServerClient) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), restoreCallTime)
	defer cancel()
	return operation.WithVolumeServerClient(false, rep.vinfo.server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		return fn(ctx, client)
	})
}

func (s volumeServerNeedles) cookie(rep *restoreReplica, volumeId uint32, key types.NeedleId) (cookie types.Cookie, err error) {
	err = s.call(rep, func(ctx context.Context, client volume_server_pb.VolumeServerClient) error {
		status, err := client.VolumeNeedleStatus(ctx, &volume_server_pb.VolumeNeedleStatusRequest{VolumeId: volumeId, NeedleId: uint64(key)})
		cookie = types.Cookie(status.GetCookie())
		return err
	})
	return
}

func (s volumeServerNeedles) read(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue) (record []byte, n *needle.Needle, err error) {
	err = s.call(rep, func(ctx context.Context, client volume_server_pb.VolumeServerClient) error {
		status, err := client.ReadVolumeFileStatus(ctx, &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: volumeId})
		if err != nil {
			return fmt.Errorf("read volume file status: %w", err)
		}
		record, n, err = readNeedleRecord(ctx, client, volumeId, nv.Key, nv.Offset, nv.Size, needle.Version(status.Version))
		return err
	})
	return
}

func (s volumeServerNeedles) write(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue, record []byte) error {
	return s.call(rep, func(ctx context.Context, client volume_server_pb.VolumeServerClient) error {
		_, err := client.WriteNeedleBlob(ctx, &volume_server_pb.WriteNeedleBlobRequest{
			VolumeId:   volumeId,
			NeedleId:   uint64(nv.Key),
			Size:       int32(nv.Size),
			NeedleBlob: record,
		})
		return err
	})
}

func (s volumeServerNeedles) remove(rep *restoreReplica, volumeId uint32, key types.NeedleId, cookie types.Cookie) error {
	fid := needle.FileId{VolumeId: needle.VolumeId(volumeId), Key: key, Cookie: cookie}
	return s.call(rep, func(ctx context.Context, client volume_server_pb.VolumeServerClient) error {
		resp, err := client.BatchDelete(ctx, &volume_server_pb.BatchDeleteRequest{FileIds: []string{fid.String()}, SkipReplicaCheck: true})
		for _, result := range resp.GetResults() {
			if result.Error != "" && result.Status != http.StatusNotFound {
				err = errors.New(result.Error)
			}
		}
		return err
	})
}

func (s volumeServerNeedles) makeWritable(rep *restoreReplica, volumeId uint32) (putBack func() error, err error) {
	persisted := false // in the volume's .vif, where it outlives a restart
	marked, canDelete := true, rep.vinfo.canDelete
	if err := s.call(rep, func(ctx context.Context, client volume_server_pb.VolumeServerClient) error {
		status, err := client.ReadVolumeFileStatus(ctx, &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: volumeId})
		if err != nil {
			return fmt.Errorf("read volume file status: %w", err)
		}
		persisted = status.GetVolumeInfo().GetReadOnly()
		if persisted {
			canDelete = status.VolumeInfo.ReadOnlyCanDelete
			return nil
		}
		// Low disk space makes a volume read-only without a mark: one that is
		// put on it would outlast the low space.
		check, err := client.VacuumVolumeCheck(ctx, &volume_server_pb.VacuumVolumeCheckRequest{VolumeId: volumeId})
		if err != nil {
			return fmt.Errorf("check for a read-only mark: %w", err)
		}
		if check.DiskSpaceLow {
			return errDiskSpaceLow
		}
		marked = check.CanDeleteMark
		if marked || canDelete {
			canDelete = true
			return nil
		}
		// A mark that refuses deletes may be gone since the volumes were listed.
		volumeStatus, err := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: volumeId})
		if err != nil {
			return fmt.Errorf("read volume status: %w", err)
		}
		marked = volumeStatus.IsReadOnly
		return nil
	}); err != nil || !marked {
		return nil, err
	}
	mark := func(writable bool) error {
		ctx, cancel := context.WithTimeout(context.Background(), restoreCallTime)
		defer cancel()
		return markVolumeState(ctx, s.grpcDialOption, needle.VolumeId(volumeId), rep.vinfo.server, writable, canDelete, persisted)
	}
	return func() error { return mark(false) }, mark(true)
}

// restoreMissingChunks runs once the volume indexes and the references of the
// filer are in the temp folder.
func (c *commandVolumeFsck) restoreMissingChunks(dataNodeVolumeIdToVInfo map[string]map[uint32]VInfo, apply, toReadOnly bool) error {
	replicasOf := make(map[uint32][]*restoreReplica)
	ecVolumes := make(map[uint32]struct{})
	for dataNodeId, volumeIdToVInfo := range dataNodeVolumeIdToVInfo {
		for volumeId, vinfo := range volumeIdToVInfo {
			if vinfo.isEcVolume {
				ecVolumes[volumeId] = struct{}{}
				continue
			}
			replicasOf[volumeId] = append(replicasOf[volumeId], &restoreReplica{dataNodeId: dataNodeId, vinfo: vinfo})
		}
	}
	volumeIds := make([]uint32, 0, len(replicasOf))
	for volumeId, replicas := range replicasOf {
		volumeIds = append(volumeIds, volumeId)
		sort.Slice(replicas, func(i, j int) bool { return replicas[i].dataNodeId < replicas[j].dataNodeId })
	}
	slices.Sort(volumeIds)

	r := &chunkRestorer{writer: c.writer, apply: apply, toReadOnly: toReadOnly, needles: volumeServerNeedles{c.env.option.GrpcDialOption}}
	r.inFile = func(volumeId uint32, item *Item) (bool, error) {
		fid := needle.FileId{VolumeId: needle.VolumeId(volumeId), Key: types.NeedleId(item.fileKey), Cookie: types.Cookie(item.cookie)}
		_, referenced, err := c.lookUpReference(listedChunk{fid: fid, path: item.path})
		return referenced, err
	}
	var left []error
	for i, volumeId := range volumeIds {
		if err := c.restoreOneVolume(r, volumeId, replicasOf[volumeId]); err != nil {
			left = append(left, fmt.Errorf("stopped after %d of %d volumes: volume %d: %w", i, len(volumeIds), volumeId, err))
			break
		}
	}
	fmt.Fprintf(c.writer, "\n%d referenced chunks in %d volumes: %d missing on a replica, %d restored, %d failed, %d deleted on a replica, %d on no replica\n",
		r.referenced, len(volumeIds), r.missing, r.restored, r.failed, r.deleted, r.lost)
	if len(ecVolumes) > 0 {
		fmt.Fprintf(c.writer, "%d erasure coded volumes were not looked at\n", len(ecVolumes))
	}
	if n := r.failed + r.deleted + r.lost; n > 0 {
		left = append(left, fmt.Errorf("%d missing chunks cannot be restored", n))
	}
	if n := c.uncheckedChunks.Load(); n > 0 {
		left = append(left, fmt.Errorf("%d chunks were not checked, see above", n))
	}
	if n := c.unresolvedManifestEntries.Load(); n > 0 {
		left = append(left, fmt.Errorf("%d files have a chunk manifest that cannot be read, so not all of their chunks were checked", n))
	}
	return errors.Join(left...)
}

func (c *commandVolumeFsck) restoreOneVolume(r *chunkRestorer, volumeId uint32, replicas []*restoreReplica) error {
	for _, rep := range replicas {
		rep.index = needle_map.NewMemDb()
		defer rep.index.Close()
		if err := loadReplicaIndex(rep.index, getVolumeFileIdFile(c.tempFolder, rep.dataNodeId, volumeId)); err != nil {
			return fmt.Errorf("load the index from %s: %w", rep.dataNodeId, err)
		}
	}
	return r.restoreVolume(volumeId, replicas, func(fn func(item *Item)) error {
		return c.readFilerFileIdItems(volumeId, fn)
	})
}

// loadReplicaIndex keeps the deletes, unlike MemDb.LoadFromIdx: a needle that a
// replica has deleted is not one that it lacks.
func loadReplicaIndex(db *needle_map.MemDb, idxFileName string) error {
	f, err := os.Open(idxFileName)
	if err != nil {
		return err
	}
	defer f.Close()
	return db.LoadFilterFromReaderAt(f, false, false)
}

type listedChunk struct {
	fid  needle.FileId
	path util.FullPath
}

// readChunkList reads lines of "<fid> <path>". Empty lines and those that start
// with # are skipped; the path is the rest of its line, with the spaces it ends in.
func readChunkList(r io.Reader) (chunks []listedChunk, err error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, 1024*1024)
	for lineNo := 1; scanner.Scan(); lineNo++ {
		line := strings.TrimLeft(scanner.Text(), " \t")
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fidString, p, _ := strings.Cut(line, " ")
		if p = strings.TrimLeft(p, " \t"); !strings.HasPrefix(p, "/") {
			return nil, fmt.Errorf("line %d: want \"<fid> </path>\", got %q", lineNo, line)
		}
		fid, err := needle.ParseFileIdFromString(fidString)
		if err != nil {
			return nil, fmt.Errorf("line %d: %w", lineNo, err)
		}
		chunks = append(chunks, listedChunk{fid: *fid, path: util.FullPath(p)})
	}
	return chunks, scanner.Err()
}

func readChunkListFile(name string) ([]listedChunk, error) {
	f, err := os.Open(name)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	chunks, err := readChunkList(f)
	if err == nil && len(chunks) == 0 {
		err = errors.New("no chunk is listed")
	}
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", name, err)
	}
	return chunks, nil
}

func referencesChunk(chunks []*filer_pb.FileChunk, fid needle.FileId) bool {
	return slices.ContainsFunc(chunks, func(chunk *filer_pb.FileChunk) bool {
		got, err := needle.ParseFileIdFromString(chunk.GetFileIdString())
		return err == nil && *got == fid
	})
}

// collectListedFileIds stands in for collectFilerFileIdAndPaths. A listed chunk
// that its file does not reference any more is left out: the file was removed
// or written again after the list was made.
func (c *commandVolumeFsck) collectListedFileIds(chunks []listedChunk, dataNodeVolumeIdToVInfo map[string]map[uint32]VInfo) (err error) {
	files := make(map[uint32]*os.File)
	defer func() {
		for _, f := range files {
			if closeErr := f.Close(); closeErr != nil && err == nil {
				err = closeErr
			}
		}
	}()
	for _, volumeIdToVInfo := range dataNodeVolumeIdToVInfo {
		for vid, vinfo := range volumeIdToVInfo {
			if _, ok := files[vid]; ok || vinfo.isEcVolume {
				continue
			}
			if files[vid], err = os.Create(getFilerFileIdFile(c.tempFolder, vid)); err != nil {
				delete(files, vid)
				return err
			}
		}
	}

	checked := 0
	for _, chunk := range chunks {
		f, ok := files[uint32(chunk.fid.VolumeId)]
		if !ok {
			fmt.Fprintf(c.writer, "NOT CHECKED %s %s: no replicated volume of this id is looked at\n", chunk.fid.String(), chunk.path)
			c.uncheckedChunks.Add(1)
			continue
		}
		hardLinkId, referenced, err := c.lookUpReference(chunk)
		if errors.Is(err, errManifestUnreadable) {
			fmt.Fprintf(c.writer, "NOT CHECKED %s %s: %v\n", chunk.fid.String(), chunk.path, err)
			c.uncheckedChunks.Add(1)
			continue
		}
		if err != nil {
			return fmt.Errorf("look up %s: %w", chunk.path, err)
		}
		if !referenced {
			fmt.Fprintf(c.writer, "UNREFERENCED %s %s\n", chunk.fid.String(), chunk.path)
			continue
		}
		item := &Item{fileKey: uint64(chunk.fid.Key), cookie: uint32(chunk.fid.Cookie), path: chunk.path, hardLinkId: hardLinkId}
		if err := item.writeTo(f, make([]byte, readbufferSize)); err != nil {
			return err
		}
		checked++
	}
	fmt.Fprintf(c.writer, "%d of %d listed chunks are referenced by their file and checked\n", checked, len(chunks))
	return nil
}

// lookUpReference looks among the direct chunks of the file first: they can be
// restored also when a manifest next to them cannot be read.
func (c *commandVolumeFsck) lookUpReference(chunk listedChunk) (hardLinkId []byte, referenced bool, err error) {
	ctx, cancel := context.WithTimeout(context.Background(), restoreCallTime)
	defer cancel()
	dir, name := chunk.path.DirAndName()
	err = c.env.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		hardLinkId = resp.Entry.GetHardLinkId()
		if referenced = referencesChunk(resp.Entry.GetChunks(), chunk.fid); referenced {
			return nil
		}
		dataChunks, manifestChunks, err := filer.ResolveChunkManifest(ctx, filer.LookupFn(c.env), resp.Entry.GetChunks(), 0, math.MaxInt64, nil, false)
		if err != nil {
			return fmt.Errorf("%w: %w", errManifestUnreadable, err)
		}
		referenced = referencesChunk(dataChunks, chunk.fid) || referencesChunk(manifestChunks, chunk.fid)
		return nil
	})
	return
}
