package filer

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"os"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

func (f *Filer) appendToFile(ctx context.Context, targetFile string, data []byte, lastTsNs int64) error {

	chunk, ttlSec, err := f.assignAndUpload(ctx, targetFile, data)
	if err != nil {
		return err
	}

	// The piece is already uploaded; commit it on a detached context so an
	// expired shutdown deadline does not strand the chunk.
	ctx = context.WithoutCancel(ctx)

	return f.commitAppendedChunk(ctx, util.FullPath(targetFile), chunk, ttlSec, lastTsNs)
}

// These name, on a metadata log file, the filer that wrote it. The id in the
// file's name does not: every start of a filer draws a new one.
const (
	ExtLogWriterKey     = "Seaweed-X-Log-Writer"      // its address
	ExtLogWriterHostKey = "Seaweed-X-Log-Writer-Host" // see logWriterHost
)

// logWriterHost is the host name and port of this filer. A pod that is started
// again often has another address, but still this name.
func (f *Filer) logWriterHost() string {
	hostname, err := os.Hostname()
	if err != nil {
		return ""
	}
	_, port, _ := net.SplitHostPort(f.Dlm.Host.ToHttpAddress())
	return net.JoinHostPort(hostname, port)
}

// commitAppendedChunk appends an uploaded chunk to the file, releasing the
// chunk when it cannot be committed: the flush retries with a new upload.
func (f *Filer) commitAppendedChunk(ctx context.Context, fullpath util.FullPath, chunk *filer_pb.FileChunk, ttlSec int32, lastTsNs int64) error {
	// Expiry cleanup deletes by path under this lock, so it cannot remove the
	// row this append writes after the old one expired.
	if lt := f.EntryLockTable; lt != nil {
		lock := lt.AcquireLock("appendToFile", fullpath, util.ExclusiveLock)
		defer lt.ReleaseLock(fullpath, lock)
	}
	entry, err := f.FindEntry(ctx, fullpath)
	if err == filer_pb.ErrNotFound {
		entry = &Entry{
			FullPath: fullpath,
			Attr: Attr{
				// The volume counts the chunk's TTL from its append, so the
				// row's must not start later.
				Crtime: time.Unix(0, chunk.ModifiedTsNs),
				Mtime:  time.Now(),
				Mode:   os.FileMode(0644),
				Uid:    OS_UID,
				Gid:    OS_GID,
				TtlSec: ttlSec,
			},
		}
		if f.Dlm != nil && f.Dlm.Host != "" {
			entry.Extended = map[string][]byte{ExtLogWriterKey: []byte(f.Dlm.Host), ExtLogWriterHostKey: []byte(f.logWriterHost())}
		}
		if ttlSec > 0 && entry.Crtime.Add(time.Duration(ttlSec)*time.Second).Before(time.Now()) {
			f.DeleteUncommittedChunks(ctx, []*filer_pb.FileChunk{chunk})
			return fmt.Errorf("%s expired before its commit", fullpath)
		}
	} else if err != nil {
		f.DeleteUncommittedChunks(ctx, []*filer_pb.FileChunk{chunk})
		return fmt.Errorf("find %s: %v", fullpath, err)
	} else {
		chunk.Offset = int64(TotalSize(entry.GetChunks()))
	}

	// Readers skip a chunk by its time. So that is on the clock of the stamps in it, and
	// after them, even if that clock was set back since.
	chunk.ModifiedTsNs = max(f.metaLogInflight.fence(), lastTsNs)

	// append to existing chunks
	entry.Chunks = append(entry.GetChunks(), chunk)

	// update the entry
	if err := f.CreateEntry(ctx, entry, nil, false, false, nil, false, f.MaxFilenameLength); err != nil {
		// A create can store the entry and then fail on its parent folders;
		// a retry would only append the piece again.
		stored, findErr := f.FindEntry(ctx, fullpath)
		if findErr == nil && slices.ContainsFunc(stored.GetChunks(), func(c *filer_pb.FileChunk) bool {
			return c.GetFileIdString() == chunk.GetFileIdString()
		}) {
			glog.V(0).Infof("append to %s landed despite: %v", fullpath, err)
			return nil
		}
		if findErr == nil || errors.Is(findErr, filer_pb.ErrNotFound) {
			f.DeleteUncommittedChunks(ctx, []*filer_pb.FileChunk{chunk})
		}
		return err
	}
	return nil
}

// resolveMetadataLogAssignDiskType returns the disk type and matched path rule for
// metadata log volume assigns. Disk type uses the rule when set, otherwise
// Filer.DefaultDiskType (from -filer.disk), mirroring resolveAssignStorageOption.
func (f *Filer) resolveMetadataLogAssignDiskType(targetFile string) (string, *filer_pb.FilerConf_PathConf) {
	if f.FilerConf == nil {
		return f.DefaultDiskType, &filer_pb.FilerConf_PathConf{}
	}
	rule := f.FilerConf.MatchStorageRule(targetFile)
	return util.Nvl(rule.DiskType, f.DefaultDiskType), rule
}

// metaLogCollectionFor resolves the system metadata log's collection: the
// filer.options.metaLog.collection override, then the filer default, then the
// matched storage rule.
func (f *Filer) metaLogCollectionFor(ruleCollection string) string {
	return util.Nvl(f.metaLogTargetCollection, f.metaLogCollection, ruleCollection)
}

// MetaLogCollection is where the metadata logs go unless a storage rule decides.
func (f *Filer) MetaLogCollection() string {
	return f.metaLogCollectionFor("")
}

func (f *Filer) metaLogReplicationFor(ruleReplication string) string {
	return util.Nvl(f.metaLogTargetReplication, f.metaLogReplication, ruleReplication)
}

// metaLogAssignRequests lists the assigns to try, in order, for a metadata log
// piece: the meta log collection, then the collection the log uses without
// it, so a meta log collection that cannot grow does not stall the log.
// Resolve the entry TTL here too, since the rule can change during upload.
func (f *Filer) metaLogAssignRequests(targetFile string, size int) ([]*operation.VolumeAssignRequest, int32) {
	diskType, rule := f.resolveMetadataLogAssignDiskType(targetFile)
	request := &operation.VolumeAssignRequest{
		Count:               1,
		Collection:          f.metaLogCollectionFor(rule.Collection),
		Replication:         f.metaLogReplicationFor(rule.Replication),
		DiskType:            diskType,
		WritableVolumeCount: rule.VolumeGrowthCount,
		ExpectedDataSize:    uint64(size),
	}
	var ttlSec int32
	if rule.Ttl != "" {
		ttl, err := needle.ReadTTL(rule.Ttl)
		if err != nil || ttl.ToSeconds() == 0 || ttl.ToSeconds() > math.MaxInt32 {
			glog.Warningf("ignoring invalid metadata log TTL %q for %s", rule.Ttl, targetFile)
		} else {
			request.Ttl = rule.Ttl
			ttlSec = int32(ttl.ToSeconds())
		}
	}
	if f.metaLogTargetCollection == "" {
		return []*operation.VolumeAssignRequest{request}, ttlSec
	}
	request.WritableVolumeCount = f.metaLogVolumeGrowthCount
	shared := *request
	shared.Collection = util.Nvl(f.metaLogCollection, rule.Collection)
	shared.Replication = util.Nvl(f.metaLogReplication, rule.Replication)
	shared.WritableVolumeCount = rule.VolumeGrowthCount
	if shared.Collection == request.Collection {
		return []*operation.VolumeAssignRequest{request}, ttlSec
	}
	return []*operation.VolumeAssignRequest{request, &shared}, ttlSec
}

var (
	metaLogOwnAssignBudget = 10 * time.Second
	metaLogOwnAssignPause  = time.Minute
)

// assignMetaLogPiece gives the meta log collection a bounded share of the
// assign budget, since a collection that cannot grow can keep answering with
// retryable errors. After it fails, pieces go straight to the fallback for a
// while instead of waiting on it again at every flush, until the fallback
// fails too.
func (f *Filer) assignMetaLogPiece(ctx context.Context, requests []*operation.VolumeAssignRequest) (*operation.AssignResult, error) {
	if len(requests) == 1 {
		return operation.Assign(ctx, f.GetMaster, f.masterGrpcDialOption(), requests[0])
	}
	if time.Now().UnixNano() >= f.metaLogOwnAssignPausedUntil.Load() {
		ownCtx, cancel := context.WithTimeout(ctx, metaLogOwnAssignBudget)
		assignResult, err := operation.Assign(ownCtx, f.GetMaster, f.masterGrpcDialOption(), requests[0])
		cancel()
		if err == nil || ctx.Err() != nil {
			return assignResult, err
		}
		glog.V(1).Infof("assign metadata log piece in collection %q: %v; using %q for %v", requests[0].Collection, err, requests[1].Collection, metaLogOwnAssignPause)
		f.metaLogOwnAssignPausedUntil.Store(time.Now().Add(metaLogOwnAssignPause).UnixNano())
	}
	assignResult, err := operation.Assign(ctx, f.GetMaster, f.masterGrpcDialOption(), requests[1])
	if err != nil {
		f.metaLogOwnAssignPausedUntil.Store(0)
	}
	return assignResult, err
}

func (f *Filer) assignAndUpload(ctx context.Context, targetFile string, data []byte) (*filer_pb.FileChunk, int32, error) {
	// Consecutive events repeat whole chunk lists, but the uploader only
	// samples the first bytes before deciding to compress.
	isCompressed := false
	if compressed, err := util.GzipData(data); err == nil && len(compressed)*10 < len(data)*9 {
		data, isCompressed = compressed, true
	}

	requests, ttlSec := f.metaLogAssignRequests(targetFile, len(data))
	// Several flushes can append to the same minute file. A rule change
	// takes effect on the next file, even when the old TTL was zero.
	entry, err := f.FindEntry(ctx, util.FullPath(targetFile))
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, 0, fmt.Errorf("find %s before log assignment: %w", targetFile, err)
	}
	if entry != nil && entry.TtlSec != ttlSec {
		ttlSec = entry.TtlSec
		for _, request := range requests {
			request.Ttl = needle.SecondsToTTL(ttlSec)
		}
	}
	assignResult, err := f.assignMetaLogPiece(ctx, requests)
	if err != nil {
		return nil, 0, fmt.Errorf("AssignVolume: %w", err)
	}
	if assignResult.Error != "" {
		return nil, 0, fmt.Errorf("AssignVolume error: %v", assignResult.Error)
	}
	assignedTsNs := time.Now().UnixNano()

	// upload data
	targetUrl := "http://" + assignResult.Url + "/" + assignResult.Fid
	if _, rule := f.resolveMetadataLogAssignDiskType(targetFile); rule.GetFsync() {
		// The entry naming this chunk can outlive a crash the chunk's bytes did
		// not, and readers then fail on it or skip its events.
		targetUrl = util_http.AppendQueryParameter(targetUrl, "fsync", "true")
	}
	uploadOption := &operation.UploadOption{
		UploadUrl:         targetUrl,
		Filename:          "",
		Cipher:            f.Cipher,
		IsInputCompressed: isCompressed,
		MimeType:          "",
		PairMap:           nil,
		Jwt:               assignResult.Auth,
	}

	uploader, err := operation.NewUploader()
	if err != nil {
		return nil, 0, fmt.Errorf("upload data %s: %v", targetUrl, err)
	}

	uploadResult, err := uploader.UploadData(ctx, data, uploadOption)
	if err != nil {
		return nil, 0, fmt.Errorf("upload data %s: %v", targetUrl, err)
	}
	return uploadResult.ToPbFileChunk(assignResult.Fid, 0, assignedTsNs), ttlSec, nil
}
