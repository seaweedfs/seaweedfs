package shell

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"slices"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/operation/volume_move"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"google.golang.org/grpc"
)

// mergeIdleTimeoutSeconds is the timeout for idle streams during needle tailing.
// This ensures that slow or stalled streams don't block the merge indefinitely.
// Set to 5 seconds to handle network congestion and avoid premature stream termination.
// Can be made configurable in the future if needed for different deployment scenarios.
const mergeIdleTimeoutSeconds = 5

// mergeDeduplicationWindowNs defines the time window for deduplication across replicas.
// Since the same needle ID can have different timestamps on different servers due to
// clock skew and replication lag, we deduplicate needles with the same ID within this window.
// Set to 5 seconds in nanoseconds to handle typical server clock differences.
const mergeDeduplicationWindowNs = 5 * time.Second

func init() {
	Commands = append(Commands, &commandVolumeMerge{})
}

type commandVolumeMerge struct{}

func (c *commandVolumeMerge) Name() string {
	return "volume.merge"
}

func (c *commandVolumeMerge) Help() string {
	return `merge replicas for a volume id in timestamp order into a fresh copy

	volume.merge -volumeId <volume id>

This command:
	1) marks the volume readonly on replicas (if not already)
	2) allocates a temporary copy on a third location
	3) merges replicas in append timestamp order, skipping duplicates
	4) verifies the merged copy is not short before touching the replicas
	5) replaces the original replicas with the merged volume
	6) restores writable state if it was writable before, or the read-only mark set with volume.mark

A version 1 volume is refused, since its records have no timestamps.
A version 2 volume is refused if it holds deletes or empty files, since those
records have no timestamps either.
`
}

func (c *commandVolumeMerge) HasTag(CommandTag) bool {
	return false
}

func (c *commandVolumeMerge) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	mergeCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	volumeIdInt := mergeCommand.Int("volumeId", 0, "the volume id")
	targetNodeStr := mergeCommand.String("target", "", "optional target volume server <host>:<port> for temporary merge output")
	noLock := mergeCommand.Bool("noLock", false, "do not lock the admin shell at one's own risk")
	if err = mergeCommand.Parse(args); err != nil {
		return err
	}

	if *volumeIdInt == 0 {
		return fmt.Errorf("volumeId is required")
	}

	if *noLock {
		commandEnv.noLock = true
	} else if err = commandEnv.confirmIsLocked(args); err != nil {
		return err
	}

	volumeId := needle.VolumeId(*volumeIdInt)

	topologyInfo, _, err := collectTopologyInfo(commandEnv, 0)
	if err != nil {
		return err
	}
	volumeReplicas, allLocations := collectVolumeReplicaLocations(topologyInfo)
	replicas := volumeReplicas[uint32(volumeId)]
	if len(replicas) < 2 {
		return fmt.Errorf("volume %d has %d replica(s); merge requires at least two", volumeId, len(replicas))
	}
	if len(replicas) > mergeMaxReplicas {
		return fmt.Errorf("volume %d has %d replicas; merge supports at most %d", volumeId, len(replicas), mergeMaxReplicas)
	}

	for _, replica := range replicas {
		if needle.Version(replica.info.Version) == needle.Version1 {
			return fmt.Errorf("volume %d on %s is version 1, whose records have no timestamps to merge by", volumeId, replica.location.dataNode.Id)
		}
	}

	// the merged copy replaces the files that the read-only marks are saved in
	saved := make([]*volume_server_pb.VolumeInfo, len(replicas))
	for i, replica := range replicas {
		server := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		status, statusErr := volume_move.NewMover(commandEnv.option.GrpcDialOption).ReadVolumeFileStatus(context.Background(), volumeId, server)
		if statusErr != nil {
			return fmt.Errorf("read volume %d status on %s: %w", volumeId, server, statusErr)
		}
		saved[i] = status.GetVolumeInfo()
	}

	volumeInfo := replicas[0].info
	replicaPlacement, err := super_block.NewReplicaPlacementFromByte(byte(volumeInfo.ReplicaPlacement))
	if err != nil {
		return fmt.Errorf("parse replica placement for volume %d: %w", volumeId, err)
	}

	var targetServer pb.ServerAddress
	if *targetNodeStr != "" {
		targetServer = pb.ServerAddress(*targetNodeStr)
		if isReplicaServer(targetServer, replicas) {
			return fmt.Errorf("target %s already hosts volume %d", *targetNodeStr, volumeId)
		}
		if err = allocateMergeVolume(commandEnv.option.GrpcDialOption, targetServer, volumeInfo, replicaPlacement); err != nil {
			return err
		}
	} else {
		targetServer, err = allocateMergeVolumeOnThirdLocation(commandEnv.option.GrpcDialOption, allLocations, replicas, volumeInfo, replicaPlacement)
		if err != nil {
			return err
		}
	}

	cleanupTarget := true
	defer func() {
		if !cleanupTarget {
			return
		}
		if delErr := deleteVolume(context.Background(), commandEnv.option.GrpcDialOption, volumeId, targetServer, false, false, false); delErr != nil {
			err = errors.Join(err, fmt.Errorf("temporary merge volume %d is left on %s: %w", volumeId, targetServer, delErr))
		}
	}()

	writableReplicaIndices, err := ensureVolumeReadonly(commandEnv, replicas)
	if len(writableReplicaIndices) > 0 {
		defer func() {
			// Only restore writable state for replicas that were originally writable
			for _, idx := range writableReplicaIndices {
				if restoreErr := markReplicasWritable(commandEnv.option.GrpcDialOption, replicas[idx:idx+1], true, false); restoreErr != nil {
					err = errors.Join(err, fmt.Errorf("volume %d stays read-only on %s: %w", volumeId, replicas[idx].location.dataNode.Id, restoreErr))
				}
			}
		}()
	}
	if err != nil {
		return err
	}

	done := make(chan struct{})
	defer close(done)

	keys := make(mergedKeys)
	histories := make([]*keyHistoryStream, 0, len(replicas))
	for i, replica := range replicas {
		server := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		history := &keyHistoryStream{needleStream: startTailNeedleStream(commandEnv.option.GrpcDialOption, volumeId, server, done), bit: 1 << i, keys: keys}
		histories = append(histories, history)
	}

	mergeErr := operation.WithVolumeServerClient(false, targetServer, commandEnv.option.GrpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		version := needle.Version(volumeInfo.Version)
		if version == 0 {
			version = needle.GetCurrentVersion()
		}
		return mergeNeedleStreams(histories, func(streamIndex int, n *needle.Needle) error {
			return keys.writeMergedNeedle(client, volumeId, version, n, histories[streamIndex].hadKey)
		})
	})
	if mergeErr != nil {
		return mergeErr
	}

	// Verify the merged copy before overwriting any replica. A short or empty
	// merge stamped over every replica at once is unrecoverable; on failure the
	// originals are left intact and the bad merged copy is cleaned up.
	if err = verifyMergedVolume(commandEnv.option.GrpcDialOption, volumeId, targetServer, replicas, keys.deletedCount()); err != nil {
		return err
	}

	// The merged copy is now the only authoritative copy. Keep it until every
	// replica is rebuilt from it so a mid-loop failure can still be finished.
	cleanupTarget = false

	// A re-run no longer finds these marks: name them whatever else fails.
	var leftWritable []error
	defer func() {
		err = errors.Join(append([]error{err}, leftWritable...)...)
	}()
	for i, replica := range replicas {
		sourceServer := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		if _, err = copyVolume(context.Background(), commandEnv.option.GrpcDialOption, writer, volumeId, targetServer, sourceServer, "", 0, false); err != nil {
			if saved[i].GetReadOnly() {
				leftWritable = append(leftWritable, fmt.Errorf("volume %d was marked read-only on %s, mark it again once it is rebuilt", volumeId, replica.location.dataNode.Id))
			}
			return fmt.Errorf("rebuild replica %d/%d on %s from merged volume %d: %w; merged copy kept on %s, re-run to finish", i+1, len(replicas), sourceServer, volumeId, err, targetServer)
		}
		if saved[i].GetReadOnly() {
			if markErr := markVolumeState(context.Background(), commandEnv.option.GrpcDialOption, volumeId, sourceServer, false, saved[i].GetReadOnlyCanDelete(), true); markErr != nil {
				leftWritable = append(leftWritable, fmt.Errorf("volume %d was read-only on %s and is not marked so again: %w", volumeId, replica.location.dataNode.Id, markErr))
			}
		}
	}

	if err = deleteVolume(context.Background(), commandEnv.option.GrpcDialOption, volumeId, targetServer, false, false, false); err != nil {
		return err
	}

	fmt.Fprintf(writer, "merged volume %d from %d replicas via %s\n", volumeId, len(replicas), targetServer)
	return nil
}

// mergedKeys holds, per key, a bit for each source stream that has returned a
// record for it, and mergedKeyDeleted once the merged copy holds it deleted.
type mergedKeys map[types.NeedleId]uint64

const mergeMaxReplicas = 63

const mergedKeyDeleted = uint64(1) << mergeMaxReplicas

// keyHistoryStream records the keys its source returns. hadKey reports whether
// the key of the record returned last appeared earlier in the same source.
type keyHistoryStream struct {
	needleStream
	bit    uint64
	keys   mergedKeys
	hadKey bool
}

func (s *keyHistoryStream) Next() (*needle.Needle, bool) {
	n, ok := s.needleStream.Next()
	if ok {
		s.hadKey = s.keys[n.Id]&s.bit != 0
		s.keys[n.Id] |= s.bit
	}
	return n, ok
}

// writeMergedNeedle copies one merged record to the target. A delete and an
// empty write both arrive as a size-0 record; it is a delete when its source
// already had a record for the key, and an empty write otherwise. A size-0
// record never revives a key the merged copy already deleted.
func (keys mergedKeys) writeMergedNeedle(client volume_server_pb.VolumeServerClient, volumeId needle.VolumeId, version needle.Version, n *needle.Needle, sourceHadKey bool) error {
	if n.Size == 0 && keys[n.Id]&mergedKeyDeleted != 0 {
		return nil
	}
	if n.Size == 0 && sourceHadKey {
		fid := needle.NewFileId(volumeId, uint64(n.Id), 0).String()
		// the source copies are read-only and get replaced by this copy
		resp, err := client.BatchDelete(context.Background(), &volume_server_pb.BatchDeleteRequest{
			FileIds:          []string{fid},
			SkipCookieCheck:  true,
			SkipReplicaCheck: true,
		})
		if err != nil {
			return fmt.Errorf("delete merged needle %s: %w", fid, err)
		}
		for _, result := range resp.Results {
			if result.Status != http.StatusAccepted && result.Status != http.StatusNotModified {
				return fmt.Errorf("delete merged needle %s: status %d: %s", fid, result.Status, result.Error)
			}
		}
		keys[n.Id] |= mergedKeyDeleted
		return nil
	}
	blob, size, err := needleBlobFromNeedle(n, version)
	if err != nil {
		return err
	}
	if _, err = client.WriteNeedleBlob(context.Background(), &volume_server_pb.WriteNeedleBlobRequest{
		VolumeId:   uint32(volumeId),
		NeedleId:   uint64(n.Id),
		Size:       int32(size),
		NeedleBlob: blob,
	}); err != nil {
		return err
	}
	keys[n.Id] &^= mergedKeyDeleted
	return nil
}

func (keys mergedKeys) deletedCount() (count uint64) {
	for _, state := range keys {
		if state&mergedKeyDeleted != 0 {
			count++
		}
	}
	return count
}

type needleStream interface {
	Next() (*needle.Needle, bool)
	Err() error
}

type tailNeedleStream struct {
	ch    <-chan *needle.Needle
	errMu sync.Mutex
	err   error
}

func (s *tailNeedleStream) Next() (*needle.Needle, bool) {
	n, ok := <-s.ch
	return n, ok
}

func (s *tailNeedleStream) Err() error {
	s.errMu.Lock()
	defer s.errMu.Unlock()
	return s.err
}

func (s *tailNeedleStream) setErr(err error) {
	s.errMu.Lock()
	s.err = err
	s.errMu.Unlock()
}

func startTailNeedleStream(grpcDialOption grpc.DialOption, volumeId needle.VolumeId, server pb.ServerAddress, done <-chan struct{}) *tailNeedleStream {
	ch := make(chan *needle.Needle, 32)
	stream := &tailNeedleStream{ch: ch}
	go func() {
		err := operation.TailVolumeFromSource(server, volumeId, 0, mergeIdleTimeoutSeconds, func(n *needle.Needle) error {
			select {
			case ch <- n:
			case <-done:
				return fmt.Errorf("merge cancelled")
			}
			return nil
		}, grpcDialOption)
		close(ch)
		stream.setErr(err)
	}()
	return stream
}

type needleMergeItem struct {
	streamIndex int
	needle      *needle.Needle
	timestamp   uint64
	isDelete    bool
}

type needleMergeHeap []needleMergeItem

func (h needleMergeHeap) Len() int { return len(h) }
func (h needleMergeHeap) Less(i, j int) bool {
	if h[i].timestamp == h[j].timestamp {
		return h[i].needle.Id < h[j].needle.Id
	}
	return h[i].timestamp < h[j].timestamp
}
func (h needleMergeHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }
func (h *needleMergeHeap) Push(x any) {
	*h = append(*h, x.(needleMergeItem))
}
func (h *needleMergeHeap) Pop() any {
	old := *h
	n := len(old)
	item := old[n-1]
	*h = old[:n-1]
	return item
}

// recordContent tells the records of one key apart. The replicas of a write
// share its modified time, TTL and data. A delete has none of them.
type recordContent struct {
	lastModified uint64
	ttl          needle.TTL
	dataSize     uint32
	checksum     needle.CRC
	cookie       types.Cookie
	isDelete     bool
}

// mergedRecord is a record of a key and the bits of the sources that returned it.
type mergedRecord struct {
	recordContent
	timestamp uint64
	sources   uint64
}

// keyRecords holds the recent records of one key in order, the last one kept
// at the end.
type keyRecords []mergedRecord

// add reports whether to keep record. It is skipped if it is another source's
// copy of a known record, or older than the last one kept.
func (records keyRecords) add(record mergedRecord) (keyRecords, bool) {
	const window = uint64(mergeDeduplicationWindowNs)

	// A source returns the records of a key in order, so this one can only be a
	// copy of a record after the last one the source returned.
	next := len(records)
	for next > 0 && records[next-1].sources&record.sources == 0 {
		next--
	}
	for i := next; i < len(records); i++ {
		known := &records[i]
		if known.recordContent == record.recordContent &&
			record.timestamp <= known.timestamp+window && known.timestamp <= record.timestamp+window {
			known.sources |= record.sources
			return records, false
		}
	}

	if last := len(records) - 1; last >= 0 && record.timestamp < records[last].timestamp && records[last].sources&record.sources == 0 {
		if record.timestamp+window < records[last].timestamp {
			return records, false // its copies are older than the last one too
		}
		return slices.Insert(records, last, record), false
	}
	for len(records) > 0 && records[0].timestamp+window < record.timestamp {
		records = records[1:]
	}
	return append(records, record), true
}

func mergeNeedleStreams(streams []*keyHistoryStream, consume func(int, *needle.Needle) error) error {
	h := &needleMergeHeap{}
	heap.Init(h)

	pushNext := func(streamIndex int) error {
		n, ok := streams[streamIndex].Next()
		if !ok {
			return nil
		}
		timestamp := needleTimestamp(n)
		if timestamp == 0 {
			return fmt.Errorf("a record of needle %d has no timestamp to merge by", n.Id)
		}
		heap.Push(h, needleMergeItem{streamIndex: streamIndex, needle: n, timestamp: timestamp, isDelete: n.Size == 0 && streams[streamIndex].hadKey})
		return nil
	}

	for i := range streams {
		if err := pushNext(i); err != nil {
			return err
		}
	}

	// A vacuumed source is in key order, not in timestamp order, so a record is
	// compared with the others of its key.
	recordsByKey := make(map[types.NeedleId]keyRecords)

	for h.Len() > 0 {
		item := heap.Pop(h).(needleMergeItem)
		n := item.needle
		content := recordContent{isDelete: true}
		if !item.isDelete {
			content = recordContent{lastModified: n.LastModified, dataSize: n.DataSize, checksum: n.Checksum, cookie: n.Cookie}
			if n.Ttl != nil {
				content.ttl = *n.Ttl
			}
		}
		records, keep := recordsByKey[n.Id].add(mergedRecord{recordContent: content, timestamp: item.timestamp, sources: streams[item.streamIndex].bit})
		recordsByKey[n.Id] = records
		if keep {
			if err := consume(item.streamIndex, n); err != nil {
				return err
			}
		}
		if err := pushNext(item.streamIndex); err != nil {
			return err
		}
	}

	for _, stream := range streams {
		if err := stream.Err(); err != nil {
			return err
		}
	}
	return nil
}

func needleTimestamp(n *needle.Needle) uint64 {
	if n.AppendAtNs != 0 {
		return n.AppendAtNs
	}
	if n.LastModified != 0 {
		return uint64(time.Unix(int64(n.LastModified), 0).UnixNano())
	}
	return 0
}

// memoryBackendFile implements backend.BackendStorageFile using an in-memory buffer
type memoryBackendFile struct {
	buf *bytes.Buffer
}

func (m *memoryBackendFile) ReadAt(p []byte, off int64) (n int, err error) {
	data := m.buf.Bytes()
	if off >= int64(len(data)) {
		return 0, io.EOF
	}
	n = copy(p, data[off:])
	if off+int64(n) < int64(len(data)) {
		return n, nil
	}
	return n, io.EOF
}

func (m *memoryBackendFile) WriteAt(p []byte, off int64) (n int, err error) {
	data := m.buf.Bytes()
	if off > int64(len(data)) {
		// Pad with zeros
		m.buf.Write(make([]byte, off-int64(len(data))))
		// Refresh data snapshot after padding to see the padded length
		data = m.buf.Bytes()
	}
	if off == int64(len(data)) {
		return m.buf.Write(p)
	}
	// Overwrite existing data: preserve any trailing bytes beyond the write range
	newLen := off + int64(len(p))
	if newLen < int64(len(data)) {
		newLen = int64(len(data))
	}
	newData := make([]byte, newLen)
	copy(newData, data)
	copy(newData[off:], p)
	m.buf = bytes.NewBuffer(newData)
	return len(p), nil
}

func (m *memoryBackendFile) Truncate(off int64) error {
	data := m.buf.Bytes()
	if off > int64(len(data)) {
		m.buf.Write(make([]byte, off-int64(len(data))))
	} else {
		m.buf = bytes.NewBuffer(data[:off])
	}
	return nil
}

func (m *memoryBackendFile) Close() error {
	return nil
}

func (m *memoryBackendFile) GetStat() (datSize int64, modTime time.Time, err error) {
	return int64(m.buf.Len()), time.Now(), nil
}

func (m *memoryBackendFile) Name() string {
	return "memory"
}

func (m *memoryBackendFile) Sync() error {
	return nil
}

func newMemoryBackendFile() *memoryBackendFile {
	return &memoryBackendFile{
		buf: &bytes.Buffer{},
	}
}

func needleBlobFromNeedle(n *needle.Needle, version needle.Version) ([]byte, types.Size, error) {
	// Use in-memory buffer for serialization to avoid expensive temporary file I/O
	memFile := newMemoryBackendFile()
	defer memFile.Close()

	// Append reports Size(n.DataSize); the .dat header and the needle map both use
	// n.Size, which Append fills in as it serializes.
	_, _, actualSize, err := n.Append(memFile, version)
	if err != nil {
		return nil, 0, err
	}

	buf := make([]byte, actualSize)
	read, err := memFile.ReadAt(buf, 0)
	if err != nil && err != io.EOF {
		return nil, 0, err
	}
	return buf[:read], n.Size, nil
}

func allocateMergeVolumeOnThirdLocation(grpcDialOption grpc.DialOption, allLocations []location, replicas []*VolumeReplica, info *master_pb.VolumeInformationMessage, replicaPlacement *super_block.ReplicaPlacement) (pb.ServerAddress, error) {
	replicaNodes := map[string]struct{}{}
	for _, replica := range replicas {
		replicaNodes[replica.location.dataNode.Id] = struct{}{}
	}

	for _, loc := range allLocations {
		if _, exists := replicaNodes[loc.dataNode.Id]; exists {
			continue
		}
		if !locationHasDiskType(loc, info.DiskType) {
			continue
		}
		server := pb.NewServerAddressFromDataNode(loc.dataNode)
		if err := allocateMergeVolume(grpcDialOption, server, info, replicaPlacement); err != nil {
			glog.V(1).Infof("failed to allocate merge volume on %s with replication %s: %v", server, replicaPlacement.String(), err)
			continue
		}
		return server, nil
	}

	return "", fmt.Errorf("no third location available to merge volume %d", info.Id)
}

func allocateMergeVolume(grpcDialOption grpc.DialOption, server pb.ServerAddress, info *master_pb.VolumeInformationMessage, replicaPlacement *super_block.ReplicaPlacement) error {
	return operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		_, err := client.AllocateVolume(context.Background(), &volume_server_pb.AllocateVolumeRequest{
			VolumeId:    info.Id,
			Collection:  info.Collection,
			Preallocate: 0,
			Replication: replicaPlacement.String(),
			Ttl:         needle.LoadTTLFromUint32(info.Ttl).String(),
			DiskType:    info.DiskType,
			Version:     info.Version,
		})
		return err
	})
}

// ensureVolumeReadonly marks all replicas as readonly and returns the indices of replicas that were writable
func ensureVolumeReadonly(commandEnv *CommandEnv, replicas []*VolumeReplica) ([]int, error) {
	var writableReplicaIndices []int
	for i, replica := range replicas {
		server := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		status, err := readVolumeStatus(context.Background(), commandEnv.option.GrpcDialOption, server, needle.VolumeId(replica.info.Id))
		if err != nil {
			return nil, err
		}
		if !status.IsReadOnly {
			writableReplicaIndices = append(writableReplicaIndices, i)
		}
	}
	if len(writableReplicaIndices) == 0 {
		return nil, nil
	}
	for i := range replicas {
		if err := markReplicasWritable(commandEnv.option.GrpcDialOption, replicas[i:i+1], false, false); err != nil {
			// the caller reopens the replicas frozen so far, the failed one may be half-marked
			return slices.DeleteFunc(writableReplicaIndices, func(idx int) bool { return idx > i }), err
		}
	}
	return writableReplicaIndices, nil
}

// verifyMergedVolume checks the freshly merged copy is at least as complete as the
// most complete source replica before the originals are overwritten.
func verifyMergedVolume(grpcDialOption grpc.DialOption, volumeId needle.VolumeId, targetServer pb.ServerAddress, replicas []*VolumeReplica, mergedDeleted uint64) error {
	merged, err := readVolumeStatus(context.Background(), grpcDialOption, targetServer, volumeId)
	if err != nil {
		return fmt.Errorf("read merged volume %d on %s: %w", volumeId, targetServer, err)
	}
	replicaLive := make(map[pb.ServerAddress]uint64, len(replicas))
	for _, replica := range replicas {
		server := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		status, err := readVolumeStatus(context.Background(), grpcDialOption, server, volumeId)
		if err != nil {
			return fmt.Errorf("read replica volume %d on %s: %w", volumeId, server, err)
		}
		replicaLive[server] = liveNeedleCount(status)
	}
	return evaluateMergedVolume(volumeId, liveNeedleCount(merged), mergedDeleted, replicaLive)
}

// evaluateMergedVolume reports why a merged copy with mergedLive live needles is
// unsafe to overwrite replicas whose live counts are replicaLive. The merge is the
// union of every replica's needles, so the merged copy must be non-empty, and every
// key live on the most complete replica must be live or deleted in it: mergedLive
// plus the mergedDeleted keys the merge deleted is at least that replica's count.
func evaluateMergedVolume(volumeId needle.VolumeId, mergedLive, mergedDeleted uint64, replicaLive map[pb.ServerAddress]uint64) error {
	if mergedLive == 0 {
		return fmt.Errorf("merged volume %d is empty; keeping original replicas", volumeId)
	}
	var maxLive uint64
	var maxFrom pb.ServerAddress
	for server, live := range replicaLive {
		if live > maxLive {
			maxLive, maxFrom = live, server
		}
	}
	if mergedLive+mergedDeleted < maxLive {
		return fmt.Errorf("merged volume %d has %d live and %d deleted needles, fewer than replica %s with %d live; refusing to overwrite replicas", volumeId, mergedLive, mergedDeleted, maxFrom, maxLive)
	}
	return nil
}

func liveNeedleCount(status *volume_server_pb.VolumeStatusResponse) uint64 {
	if status == nil || status.FileCount < status.FileDeletedCount {
		return 0
	}
	return status.FileCount - status.FileDeletedCount
}

func readVolumeStatus(ctx context.Context, grpcDialOption grpc.DialOption, server pb.ServerAddress, volumeId needle.VolumeId) (*volume_server_pb.VolumeStatusResponse, error) {
	var resp *volume_server_pb.VolumeStatusResponse
	err := operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
		r, statusErr := client.VolumeStatus(ctx, &volume_server_pb.VolumeStatusRequest{VolumeId: uint32(volumeId)})
		if statusErr != nil {
			return statusErr
		}
		resp = r
		return nil
	})
	if err == nil && resp == nil {
		return nil, fmt.Errorf("empty volume status response from %s", server)
	}
	return resp, err
}

func isReplicaServer(target pb.ServerAddress, replicas []*VolumeReplica) bool {
	for _, replica := range replicas {
		if pb.NewServerAddressFromDataNode(replica.location.dataNode).Equals(target) {
			return true
		}
	}
	return false
}

func locationHasDiskType(loc location, diskType string) bool {
	for _, diskInfo := range loc.dataNode.DiskInfos {
		if diskInfo.Type == diskType {
			return true
		}
	}
	return false
}

func markReplicasWritable(grpcDialOption grpc.DialOption, replicas []*VolumeReplica, writable bool, persist bool) error {
	for _, replica := range replicas {
		server := pb.NewServerAddressFromDataNode(replica.location.dataNode)
		err := operation.WithVolumeServerClient(false, server, grpcDialOption, func(client volume_server_pb.VolumeServerClient) error {
			if writable {
				_, err := client.VolumeMarkWritable(context.Background(), &volume_server_pb.VolumeMarkWritableRequest{VolumeId: replica.info.Id})
				return err
			}
			_, err := client.VolumeMarkReadonly(context.Background(), &volume_server_pb.VolumeMarkReadonlyRequest{VolumeId: replica.info.Id, Persist: persist})
			return err
		})
		if err != nil {
			return err
		}
	}
	return nil
}
