package shell

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"sort"
	"strings"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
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
	// makeWritable lifts the read-only mark of the replica, and returns what
	// puts the same mark back, also when it failed half-way.
	makeWritable(rep *restoreReplica, volumeId uint32) (putBack func() error, err error)
}

var errReplicaReadOnly = errors.New("read-only, only -restoreToReadOnly copies to it")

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
func (r *chunkRestorer) restoreVolume(volumeId uint32, replicas []*restoreReplica, eachItem func(fn func(item *Item)) error) error {
	madeWritable := make(map[*restoreReplica]func() error)
	defer func() {
		for rep, putBack := range madeWritable {
			if err := putBack(); err != nil {
				fmt.Fprintf(r.writer, "ERROR volume %d on %s was made writable for the restore and is not read-only again: %v\n", volumeId, rep.dataNodeId, err)
			}
		}
	}()

	type chunk struct {
		key    types.NeedleId
		cookie types.Cookie
	}
	seen := make(map[chunk]struct{})
	return eachItem(func(item *Item) {
		c := chunk{types.NeedleId(item.fileKey), types.Cookie(item.cookie)}
		if _, dup := seen[c]; dup {
			return
		}
		seen[c] = struct{}{}
		r.referenced++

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
		for _, rep := range deleted {
			r.deleted++
			fmt.Fprintf(r.writer, "DELETED %s: %s has deleted it, %s has it; left as it is\n", name, rep.dataNodeId, holders[0].dataNodeId)
		}
		for _, rep := range lacking {
			r.missing++
			if err := r.restoreChunk(volumeId, item, name, holders, rep, madeWritable); err != nil {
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
		if referenced, err := r.inFile(volumeId, item); err != nil {
			return fmt.Errorf("look up its file again: %w", err)
		} else if !referenced {
			fmt.Fprintf(r.writer, "UNREFERENCED %s: its file does not have it any more\n", name)
			return nil
		}
		if target.vinfo.isReadOnly && madeWritable[target] == nil {
			putBack, err := r.needles.makeWritable(target, volumeId)
			if putBack != nil {
				madeWritable[target] = putBack
			}
			if err != nil {
				return fmt.Errorf("read-only, and not made writable: %w", err)
			}
		}
		if err := r.needles.write(target, volumeId, *nv, record); err != nil {
			return err
		}
		if _, err := r.needles.cookie(target, volumeId, key); err != nil {
			return fmt.Errorf("copied, but not read there: %w", err)
		}
		r.restored++
		fmt.Fprintf(r.writer, "RESTORED %s: to %s from %s, size %d\n", name, target.dataNodeId, source.dataNodeId, nv.Size)
		return nil
	}
	return errors.Join(errs...)
}

// volumeServerNeedles is replicaNeedles on real volume servers.
type volumeServerNeedles struct {
	grpcDialOption grpc.DialOption
}

func (s volumeServerNeedles) cookie(rep *restoreReplica, volumeId uint32, key types.NeedleId) (types.Cookie, error) {
	status, err := readNeedleStatus(s.grpcDialOption, rep.vinfo.server, volumeId, needle_map.NeedleValue{Key: key})
	return types.Cookie(status.GetCookie()), err
}

func (s volumeServerNeedles) read(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue) (record []byte, n *needle.Needle, err error) {
	err = operation.WithVolumeServerClient(false, rep.vinfo.server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		status, err := client.ReadVolumeFileStatus(context.Background(), &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: volumeId})
		if err != nil {
			return fmt.Errorf("read volume file status: %w", err)
		}
		record, n, err = readNeedleRecord(client, volumeId, nv.Offset, nv.Size, needle.Version(status.Version))
		return err
	})
	return
}

func (s volumeServerNeedles) write(rep *restoreReplica, volumeId uint32, nv needle_map.NeedleValue, record []byte) error {
	return operation.WithVolumeServerClient(false, rep.vinfo.server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		_, err := client.WriteNeedleBlob(context.Background(), &volume_server_pb.WriteNeedleBlobRequest{
			VolumeId:   volumeId,
			NeedleId:   uint64(nv.Key),
			Size:       int32(nv.Size),
			NeedleBlob: record,
		})
		return err
	})
}

func (s volumeServerNeedles) makeWritable(rep *restoreReplica, volumeId uint32) (putBack func() error, err error) {
	persisted := false // in the volume's .vif, where it outlives a restart
	if err := operation.WithVolumeServerClient(false, rep.vinfo.server, s.grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		status, err := client.ReadVolumeFileStatus(context.Background(), &volume_server_pb.ReadVolumeFileStatusRequest{VolumeId: volumeId})
		persisted = status.GetVolumeInfo().GetReadOnly()
		return err
	}); err != nil {
		return nil, fmt.Errorf("read volume file status: %w", err)
	}
	mark := func(writable bool) error {
		return markVolumeState(context.Background(), s.grpcDialOption, needle.VolumeId(volumeId), rep.vinfo.server, writable, rep.vinfo.canDelete, persisted)
	}
	return func() error { return mark(false) }, mark(true)
}

// restoreMissingChunks runs once the volume indexes and the references of the
// filer are in the temp folder.
func (c *commandVolumeFsck) restoreMissingChunks(dataNodeVolumeIdToVInfo map[string]map[uint32]VInfo, apply, toReadOnly bool) error {
	replicasOf := make(map[uint32][]*restoreReplica)
	for dataNodeId, volumeIdToVInfo := range dataNodeVolumeIdToVInfo {
		for volumeId, vinfo := range volumeIdToVInfo {
			if !vinfo.isEcVolume {
				replicasOf[volumeId] = append(replicasOf[volumeId], &restoreReplica{dataNodeId: dataNodeId, vinfo: vinfo})
			}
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
	for _, volumeId := range volumeIds {
		if err := c.restoreOneVolume(r, volumeId, replicasOf[volumeId]); err != nil {
			return fmt.Errorf("volume %d: %w", volumeId, err)
		}
	}
	fmt.Fprintf(c.writer, "\n%d referenced chunks in %d volumes: %d missing on a replica, %d restored, %d failed, %d deleted on a replica, %d on no replica\n",
		r.referenced, len(volumeIds), r.missing, r.restored, r.failed, r.deleted, r.lost)
	if left := r.failed + r.deleted + r.lost; left > 0 {
		return fmt.Errorf("%d missing chunks cannot be restored", left)
	}
	return nil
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
// with # are skipped; the path is the rest of its line.
func readChunkList(r io.Reader) (chunks []listedChunk, err error) {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(nil, 1024*1024)
	for lineNo := 1; scanner.Scan(); lineNo++ {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		fidString, p, _ := strings.Cut(line, " ")
		if p = strings.TrimSpace(p); !strings.HasPrefix(p, "/") {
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
			continue
		}
		hardLinkId, referenced, err := c.lookUpReference(chunk)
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

func (c *commandVolumeFsck) lookUpReference(chunk listedChunk) (hardLinkId []byte, referenced bool, err error) {
	dir, name := chunk.path.DirAndName()
	err = c.env.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		dataChunks, manifestChunks, err := filer.ResolveChunkManifest(context.Background(), filer.LookupFn(c.env), resp.Entry.GetChunks(), 0, math.MaxInt64, nil, false)
		if err != nil {
			return fmt.Errorf("resolve its chunk manifest: %w", err)
		}
		hardLinkId = resp.Entry.GetHardLinkId()
		referenced = referencesChunk(dataChunks, chunk.fid) || referencesChunk(manifestChunks, chunk.fid)
		return nil
	})
	return
}
