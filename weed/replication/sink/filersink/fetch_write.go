package filersink

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"time"

	"github.com/schollz/progressbar/v3"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

// sourceRecoveryGrace allows missing volume locations and ambiguous proxied
// 404s to recover from a volume server restart or master failover before the
// chunk counts as permanently missing.
var sourceRecoveryGrace = 30 * time.Minute

// confirmedChunkMissingGrace bounds retries when the source answers that the
// chunk itself is missing: every located volume replica answered 404, or a
// filer-proxied 404 carried no volume-level marker. Allow brief read/write
// races without stalling each vacuumed needle for the volume recovery window.
// Keep the longer grace for missing volume locations and ambiguous proxied
// 404s.
var confirmedChunkMissingGrace = 30 * time.Second

// sourceLookupTimeout bounds a best-effort source entry probe: a source that
// accepts the call but whose metadata store never answers must stall
// replication only this long, not forever. A variable so tests can shorten it.
var sourceLookupTimeout = 30 * time.Second

// sourceEntry returns the source's live entry at sourcePath within
// sourceLookupTimeout.
func (fs *FilerSink) sourceEntry(sourcePath util.FullPath) (*filer_pb.Entry, error) {
	ctx, cancel := context.WithTimeout(context.Background(), sourceLookupTimeout)
	defer cancel()
	entry, _, _, err := filer_pb.GetEntry(ctx, fs.filerSource, sourcePath)
	return entry, err
}

// errSourceChunkMissing is a permanent replication failure: the source cluster
// no longer holds the chunk's data, so no later attempt can fetch it.
var errSourceChunkMissing = errors.New("source chunk missing")

// isSourceChunkMissing reports whether the source answered that it does not have
// the chunk — no location for its volume, or a 404 from the volume server that
// does. Both shapes also cover a volume that is merely offline, which is why the
// gate below waits them out instead of trusting a single answer.
func isSourceChunkMissing(err error) bool {
	return errors.Is(err, source.ErrVolumeNotFound) || errors.Is(err, source.ErrChunkNotFound) || errors.Is(err, util_http.ErrNotFound)
}

// missingSourceChunkGate decides when to stop retrying a chunk the source cannot
// produce, so a lookup race or a restarting volume server is waited out while a
// vacuumed one is written off instead of retried forever. A volume that is gone
// took every file it held with it, so its wait is kept per volume on the sink;
// an ambiguous 404 is one needle's answer, so its wait is kept per file id
// instead — a sibling needle succeeding must not restart it, and a different
// needle must get its own full wait. A confirmed missing-chunk answer keeps its
// own per-needle clock too: an earlier ambiguous 404 must not shorten its grace.
type missingSourceChunkGate struct {
	sink     *FilerSink
	volumeId string
	fileId   string
	gaveUp   bool
}

func (g *missingSourceChunkGate) isPermanent(err error) bool {
	var since time.Time
	switch {
	case errors.Is(err, source.ErrVolumeNotFound):
		since = g.sink.sourceVolumeMissingSince(g.volumeId)
	case errors.Is(err, source.ErrChunkNotFound):
		since = g.sink.sourceConfirmedChunkMissingSince(g.fileId)
	case errors.Is(err, util_http.ErrNotFound):
		since = g.sink.sourceNeedleMissingSince(g.fileId)
	default:
		return false
	}
	if time.Since(since) < g.gracePeriod(err) {
		return false
	}
	g.gaveUp = true
	return true
}

func (g *missingSourceChunkGate) gracePeriod(err error) time.Duration {
	if errors.Is(err, source.ErrChunkNotFound) {
		return confirmedChunkMissingGrace
	}
	return sourceRecoveryGrace
}

// wrap marks err permanent once the gate gave up, so the sink can tell a source
// that lost the data from one that is only unreachable right now.
func (g *missingSourceChunkGate) wrap(err error) error {
	if err == nil || !g.gaveUp {
		return err
	}
	return fmt.Errorf("%w: %w", errSourceChunkMissing, err)
}

// lastingErrorGate decides when a chunk error goes back to a caller that does
// not retry the entry. Other callers replay their whole stream after an error,
// so for them the chunk is retried here.
type lastingErrorGate struct {
	sink  *FilerSink
	since time.Time
}

func (g *lastingErrorGate) isLasting(err error) bool {
	if !g.sink.disableErrorRetry || isSourceChunkMissing(err) {
		return false
	}
	if isRetryableSourceError(err) || operation.IsUploadBackpressure(err) {
		g.since = time.Time{}
		return false
	}
	if operation.IsUploadRejected(err) {
		return true
	}
	if g.since.IsZero() {
		g.since = time.Now()
	}
	return time.Since(g.since) >= sourceRecoveryGrace
}

// ErrGaveUp marks an entry that no later attempt is expected to copy. Only a
// sink whose caller disabled the retries returns it.
var ErrGaveUp = errors.New("gave up")

// IsNameTooLong reports that the target refuses a name for its length. A rename
// tells it only in the message.
func IsNameTooLong(err error) bool {
	return errors.Is(err, filer_pb.ErrEntryNameTooLong) ||
		status.Code(err) == codes.InvalidArgument && strings.HasSuffix(err.Error(), ": "+filer_pb.ErrEntryNameTooLong.Error())
}

// gaveUp marks the error that ended the retries, unless it is a missing source
// chunk: that can be an outage of the source.
func (fs *FilerSink) gaveUp(err error) error {
	if err == nil || !fs.disableErrorRetry || isSourceChunkMissing(err) {
		return err
	}
	return fmt.Errorf("%w: %w", ErrGaveUp, err)
}

// topLevelId anchors nested chunks to the entry-level chunk that contains them:
// supersession is judged by whether the live entry still lists that chunk, since
// a manifest's id is the identity of its contents.
func (fs *FilerSink) copyChunks(ctx context.Context, sourceChunks []*filer_pb.FileChunk, path string, replayed *filer_pb.Entry, topLevelId string, stored *storedFileIds) (replicatedChunks []*filer_pb.FileChunk, err error) {
	if len(sourceChunks) == 0 {
		return
	}

	// a simple progress bar. Not ideal. Fix me.
	var bar *progressbar.ProgressBar
	if len(sourceChunks) > 1 {
		name := filepath.Base(path)
		bar = progressbar.NewOptions64(int64(len(sourceChunks)),
			progressbar.OptionClearOnFinish(),
			progressbar.OptionOnCompletion(func() {
				fmt.Fprint(os.Stderr, "\n")
			}),
			progressbar.OptionFullWidth(),
			progressbar.OptionSetDescription(name),
		)
	}

	replicatedChunks = make([]*filer_pb.FileChunk, len(sourceChunks))
	var errLock sync.Mutex
	setError := func(e error) {
		if e == nil {
			return
		}
		errLock.Lock()
		if err == nil {
			err = e
		}
		errLock.Unlock()
	}
	hasError := func() bool {
		errLock.Lock()
		defer errLock.Unlock()
		return err != nil
	}

	var wg sync.WaitGroup
	for chunkIndex, sourceChunk := range sourceChunks {
		if hasError() {
			break
		}

		if sourceChunk.IsChunkManifest {
			anchor := topLevelId
			if anchor == "" {
				anchor = sourceChunk.GetFileIdString()
			}
			replicatedChunk, replicateErr := fs.replicateOneManifestChunk(ctx, sourceChunk, path, replayed, anchor, stored)
			if replicateErr != nil {
				setError(replicateErr)
				break
			}
			stored.add(replicatedChunk.FileId)
			replicatedChunks[chunkIndex] = replicatedChunk
			if bar != nil {
				bar.Add(1)
			}
			continue
		}

		wg.Add(1)
		index, source := chunkIndex, sourceChunk
		fs.executor.Execute(func() {
			defer wg.Done()
			var replicatedChunk *filer_pb.FileChunk
			retryErr := util.Retry("replicate chunks", func() error {
				chunk, e := fs.replicateOneChunk(source, path, replayed, topLevelId)
				if e != nil {
					return e
				}
				replicatedChunk = chunk
				return nil
			})
			if retryErr != nil {
				setError(retryErr)
				return
			}

			stored.add(replicatedChunk.FileId)
			replicatedChunks[index] = replicatedChunk
			if bar != nil {
				bar.Add(1)
			}
		})
	}
	wg.Wait()

	return
}

func (fs *FilerSink) replicateOneChunk(sourceChunk *filer_pb.FileChunk, path string, replayed *filer_pb.Entry, topLevelId string) (*filer_pb.FileChunk, error) {

	stored, err := fs.fetchAndWrite(sourceChunk, path, replayed, topLevelId)
	if err != nil {
		return nil, fmt.Errorf("copy %s: %w", sourceChunk.GetFileIdString(), err)
	}

	return &filer_pb.FileChunk{
		FileId:       stored.FileId,
		Offset:       sourceChunk.Offset,
		Size:         sourceChunk.Size,
		ModifiedTsNs: sourceChunk.ModifiedTsNs,
		ETag:         sourceChunk.ETag,
		SourceFileId: sourceChunk.GetFileIdString(),
		CipherKey:    stored.CipherKey,
		IsCompressed: stored.IsCompressed,
		SseType:      sourceChunk.SseType,
		SseMetadata:  sourceChunk.SseMetadata,
	}, nil
}

func (fs *FilerSink) replicateOneManifestChunk(ctx context.Context, sourceChunk *filer_pb.FileChunk, path string, replayed *filer_pb.Entry, topLevelId string, stored *storedFileIds) (*filer_pb.FileChunk, error) {
	// LookupFileId can transiently fail during a write burst (volume not yet
	// registered). Retry like the data-chunk path does; the gate stops on
	// supersession or, when that cannot be checked, after a few attempts.
	var resolvedChunks []*filer_pb.FileChunk
	resolveName := fmt.Sprintf("resolve manifest %s", sourceChunk.GetFileIdString())
	missingGate := fs.newMissingSourceChunkGate(sourceChunk.GetFileIdString())
	sourceCtx := util_http.WithHttpClient(ctx, fs.filerSource.HttpClient())
	err := util.RetryUntil(resolveName, func() error {
		rc, e := filer.ResolveOneChunkManifestWithFilerJwt(sourceCtx, fs.filerSource.LookupFileId, fs.filerSource.FilerJwt(), sourceChunk, nil)
		if e != nil {
			return e
		}
		resolvedChunks = rc
		return nil
	}, fs.manifestResolveRetryGate(path, replayed, topLevelId, missingGate))
	if err != nil {
		return nil, fmt.Errorf("resolve manifest %s: %w", sourceChunk.GetFileIdString(), fs.gaveUp(missingGate.wrap(err)))
	}
	fs.sourceServed(sourceChunk.GetFileIdString())

	replicatedResolvedChunks, err := fs.copyChunks(ctx, resolvedChunks, path, replayed, topLevelId, stored)
	if err != nil {
		return nil, fmt.Errorf("replicate manifest data chunks %s: %w", sourceChunk.GetFileIdString(), err)
	}

	manifestDataChunks := make([]*filer_pb.FileChunk, len(replicatedResolvedChunks))
	for i, chunk := range replicatedResolvedChunks {
		manifestDataChunks[i] = proto.Clone(chunk).(*filer_pb.FileChunk)
	}
	filer_pb.BeforeEntrySerialization(manifestDataChunks)
	manifestData, err := proto.Marshal(&filer_pb.FileChunkManifest{
		Chunks: manifestDataChunks,
	})
	if err != nil {
		return nil, fmt.Errorf("marshal manifest %s: %w", sourceChunk.GetFileIdString(), err)
	}

	manifest, err := fs.uploadManifestChunk(path, replayed, sourceChunk.GetFileIdString(), manifestData, filer.HasCipherKey(manifestDataChunks))
	if err != nil {
		return nil, err
	}

	return &filer_pb.FileChunk{
		FileId:          manifest.FileId,
		CipherKey:       manifest.CipherKey,
		IsCompressed:    manifest.IsCompressed,
		Offset:          sourceChunk.Offset,
		Size:            sourceChunk.Size,
		ModifiedTsNs:    sourceChunk.ModifiedTsNs,
		ETag:            sourceChunk.ETag,
		SourceFileId:    sourceChunk.GetFileIdString(),
		IsChunkManifest: true,
	}, nil
}

// maxUnverifiableResolveAttempts bounds manifest-resolve retries when
// supersession cannot be checked for the target path.
const maxUnverifiableResolveAttempts = 3

// manifestResolveRetryGate decides whether a failing manifest resolve keeps
// retrying: stop when the source superseded the replayed version (the caller
// skips it as lossless), stop once the source has been unable to produce the
// manifest for the whole grace period, stop immediately on non-transient errors
// (e.g. corrupt manifest data) so the configured metadata error policy applies,
// and stop after a few attempts when supersession cannot be checked at all (incremental
// dated target keys don't map back to a source path) — propagating lets
// filer.backup decide with the event's real source key instead of spinning
// here forever. A caller that does not retry the entry would drop it, so there
// lastingErrorGate sets the limit.
func (fs *FilerSink) manifestResolveRetryGate(path string, replayed *filer_pb.Entry, chunkName string, missingGate *missingSourceChunkGate) func(error) bool {
	_, canCheckSupersession := fs.targetPathToSourcePath(path)
	lastingGate := &lastingErrorGate{sink: fs}
	attempts := 0
	return func(resolveErr error) (shouldContinue bool) {
		if fs.sourceMovedOn(path, replayed) {
			glog.V(1).Infof("skip retrying stale source manifest %s for %s: %v", chunkName, path, resolveErr)
			return false
		}
		if missingGate.isPermanent(resolveErr) {
			glog.Errorf("source has not had manifest %s for %s in %v, giving up on it: %v",
				chunkName, path, missingGate.gracePeriod(resolveErr), resolveErr)
			return false
		}
		if isSourceChunkMissing(resolveErr) && fs.sourceDroppedChunk(path, chunkName, replayed) {
			glog.V(0).Infof("source no longer lists manifest %s for %s, skipping the obsolete version: %v",
				chunkName, path, resolveErr)
			return false
		}
		if !isTransientResolveError(resolveErr) {
			glog.V(0).Infof("resolve manifest %s for %s: non-transient error, propagating: %v", chunkName, path, resolveErr)
			return false
		}
		attempts++
		callerDecides := !fs.disableErrorRetry || isSourceChunkMissing(resolveErr)
		if !canCheckSupersession && callerDecides && attempts >= maxUnverifiableResolveAttempts {
			glog.V(0).Infof("resolve manifest %s for %s: supersession unverifiable, propagating after %d attempts: %v", chunkName, path, attempts, resolveErr)
			return false
		}
		if lastingGate.isLasting(resolveErr) {
			glog.Errorf("giving up on manifest %s for %s: %v", chunkName, path, resolveErr)
			return false
		}
		glog.V(0).Infof("resolve manifest %s for %s: %v", chunkName, path, resolveErr)
		return true
	}
}

// isTransientResolveError reports whether a manifest resolve failure belongs to
// the classes that clear on their own during a write burst — volume-lookup
// races, network interruptions and a failure status of the source. Anything
// else (corrupt manifest data, bad file ids, a 404) must propagate rather than
// retry forever.
func isTransientResolveError(err error) bool {
	if err == nil {
		return false
	}
	var statusErr *util_http.HTTPStatusError
	if errors.As(err, &statusErr) {
		return statusErr.StatusCode != http.StatusNotFound
	}
	if isRetryableNetworkError(err) {
		return true
	}
	errStr := err.Error()
	return strings.Contains(errStr, "LookupFileId") ||
		(strings.Contains(errStr, "volume id") && strings.Contains(errStr, "not found"))
}

// dataTtlSec is the ttl the chunks of entry are stored with. A filer removes only
// the name of a file whose ttl is over, so the data has to go by itself, unless
// the ttl is of S3, which counts from the last change and removes both.
func (fs *FilerSink) dataTtlSec(entry *filer_pb.Entry) int32 {
	ttlSec := entry.GetAttributes().GetTtlSec()
	if _, isS3Expiry := entry.GetExtended()[s3_constants.SeaweedFSExpiresS3]; isS3Expiry || ttlSec <= 0 || fs.ttlSec > 0 && fs.ttlSec < ttlSec {
		return fs.ttlSec
	}
	return ttlSec
}

// expireWithData gives attributes, which an entry's copy gets with extended, the
// sink's ttl: chunks copied now go after it, and the name has to go with them. A
// copy that keeps chunks of stored, which is at its path now, goes when stored
// would have gone. It returns what extended has to be then. The ttl of the chunk
// copied first counts from copiedFrom or later.
func (fs *FilerSink) expireWithData(attributes *filer_pb.FuseAttributes, extended map[string][]byte, stored *filer_pb.Entry, kept, copied []*filer_pb.FileChunk, copiedFrom time.Time) map[string][]byte {
	if fs.ttlSec <= 0 || attributes == nil {
		return extended
	}
	var expiresAt int64
	if storedTtl := stored.GetAttributes().GetTtlSec(); len(kept) > 0 && storedTtl > 0 {
		expiresAt = ttlBase(stored.GetAttributes(), stored.GetExtended()) + int64(storedTtl)
	} else if len(copied) > 0 {
		expiresAt = copiedFrom.Unix() + int64(fs.ttlSec)
	} else {
		return extended
	}
	// The filer marks an S3 object that it creates with a ttl, and not one it updates.
	marked := filer.FromPbEntry("/", &filer_pb.Entry{Attributes: &filer_pb.FuseAttributes{TtlSec: fs.ttlSec}, Extended: maps.Clone(extended)})
	marked.ApplyS3ExpiryMetadata()
	written := proto.Clone(attributes).(*filer_pb.FuseAttributes)
	if stored != nil {
		written.Crtime = stored.GetAttributes().GetCrtime() // the filer leaves it
	}
	ttlSec := int32(min(max(expiresAt-ttlBase(written, marked.Extended), 1), math.MaxInt32))
	if attributes.TtlSec > 0 && attributes.TtlSec <= ttlSec {
		return extended
	}
	attributes.TtlSec = ttlSec
	return marked.Extended
}

// holdsContent is destinationHoldsContent for a copy that got the sink's ttl: what
// expireWithData put on it is no difference that another copy would remove.
func (fs *FilerSink) holdsContent(existing, reference *filer_pb.Entry) bool {
	if ttlSec := existing.GetAttributes().GetTtlSec(); ttlSec > 0 && fs.ttlSec > 0 && reference.GetAttributes() != nil && fs.dataTtlSec(reference) == fs.ttlSec {
		reference = proto.Clone(reference).(*filer_pb.Entry)
		reference.Attributes.TtlSec = ttlSec
		if mark, found := existing.GetExtended()[s3_constants.SeaweedFSExpiresS3]; found && reference.Extended != nil {
			reference.Extended[s3_constants.SeaweedFSExpiresS3] = mark
		}
	}
	return destinationHoldsContent(existing, reference)
}

// ttlBase is the time that the ttl of an entry counts from.
func ttlBase(attributes *filer_pb.FuseAttributes, extended map[string][]byte) int64 {
	if _, isS3Expiry := extended[s3_constants.SeaweedFSExpiresS3]; isS3Expiry {
		return attributes.GetMtime()
	}
	return attributes.GetCrtime()
}

// uploadManifestChunk returns the chunk as stored: its file id, and how it is
// encoded if the sink encrypted it, which it does when cipher is set or the
// target filer encrypts all.
func (fs *FilerSink) uploadManifestChunk(path string, replayed *filer_pb.Entry, sourceFileId string, manifestData []byte, cipher bool) (stored *filer_pb.FileChunk, err error) {
	uploader, err := fs.getUploader()
	if err != nil {
		glog.V(0).Infof("upload manifest data %v: %v", sourceFileId, err)
		return nil, fmt.Errorf("upload manifest data: %w", err)
	}

	retryName := fmt.Sprintf("replicate manifest chunk %s", sourceFileId)
	lastingGate := &lastingErrorGate{sink: fs}
	err = util.RetryUntil(retryName, func() error {
		targetCipher, err := fs.targetEncrypts()
		if err != nil {
			return err
		}
		uploadOption := &operation.UploadOption{
			Filename:          "",
			Cipher:            cipher || targetCipher,
			IsInputCompressed: false,
			MimeType:          "application/octet-stream",
			PairMap:           nil,
			RetryForever:      false,
		}
		if fs.writeChunkByFiler {
			uploadOption.GenUploadUrl = operation.GenUploadUrlProxy(fs.address)
			uploadOption.FilerJwt = fs.jwtForFiler
		}
		currentFileId, uploadResult, uploadErr, _ := uploader.UploadWithRetry(
			fs,
			&filer_pb.AssignVolumeRequest{
				Count:       1,
				Replication: fs.replication,
				Collection:  fs.collection,
				TtlSec:      fs.dataTtlSec(replayed),
				DataCenter:  fs.dataCenter,
				DiskType:    fs.diskType,
				Path:        path,
			},
			uploadOption,
			bytes.NewReader(manifestData),
		)
		if uploadErr != nil {
			return fmt.Errorf("upload manifest data: %w", uploadErr)
		}
		if uploadResult.Error != "" {
			return fmt.Errorf("upload manifest result: %v", uploadResult.Error)
		}

		stored = &filer_pb.FileChunk{FileId: currentFileId}
		if uploadOption.Cipher {
			stored.CipherKey, stored.IsCompressed = uploadResult.CipherKey, uploadResult.Gzip > 0
		}
		return nil
	}, func(uploadErr error) (shouldContinue bool) {
		if fs.sourceMovedOn(path, replayed) {
			glog.V(1).Infof("skip retrying stale source manifest %s for %s: %v", sourceFileId, path, uploadErr)
			return false
		}
		if lastingGate.isLasting(uploadErr) {
			glog.Errorf("giving up on manifest %s for %s: %v", sourceFileId, path, uploadErr)
			return false
		}
		glog.V(0).Infof("replicate manifest %s for %s: %v", sourceFileId, path, uploadErr)
		return true
	})
	if err != nil {
		return nil, fs.gaveUp(err)
	}

	return stored, nil
}

// fetchAndWrite copies one chunk and returns it as stored: its file id, and how
// it is encoded, which differs from the source's if the sink encrypted it.
func (fs *FilerSink) fetchAndWrite(sourceChunk *filer_pb.FileChunk, path string, replayed *filer_pb.Entry, topLevelId string) (stored *filer_pb.FileChunk, err error) {
	uploader, err := fs.getUploader()
	if err != nil {
		glog.V(0).Infof("upload source data %v: %v", sourceChunk.GetFileIdString(), err)
		return nil, fmt.Errorf("upload data: %w", err)
	}

	transferStatus := &ChunkTransferStatus{
		ChunkTransferSnapshot: ChunkTransferSnapshot{
			ChunkFileId: sourceChunk.GetFileIdString(),
			Path:        path,
			Status:      "downloading",
		},
	}
	fs.activeTransfers.Store(sourceChunk.GetFileIdString(), transferStatus)
	defer fs.activeTransfers.Delete(sourceChunk.GetFileIdString())

	transientBackoff := time.Duration(0)
	_, canCheckSupersession := fs.targetPathToSourcePath(path)
	missingGate := fs.newMissingSourceChunkGate(sourceChunk.GetFileIdString())
	lastingGate := &lastingErrorGate{sink: fs}
	var partialData []byte
	var savedFilename string
	var savedHeader http.Header
	var savedSourceUrl string
	retryName := fmt.Sprintf("replicate chunk %s", sourceChunk.GetFileIdString())
	err = util.RetryUntil(retryName, func() error {
		filename, header, resp, readErr := fs.filerSource.ReadPart(sourceChunk.GetFileIdString(), int64(len(partialData)))
		if readErr != nil {
			return fmt.Errorf("read part %s: %w", sourceChunk.GetFileIdString(), readErr)
		}
		defer util_http.CloseResponse(resp)

		// Save metadata from first successful response
		if len(partialData) == 0 {
			savedFilename = filename
			savedHeader = header
			if resp.Request != nil && resp.Request.URL != nil {
				savedSourceUrl = resp.Request.URL.String()
			}
		}

		// Read the response body
		data, readBodyErr := io.ReadAll(resp.Body)
		if readBodyErr != nil {
			// Keep whatever bytes we received before the error
			partialData = append(partialData, data...)
			return fmt.Errorf("read body: %w", readBodyErr)
		}

		// Combine with previously accumulated partial data
		var fullData []byte
		if len(partialData) > 0 {
			fullData = append(partialData, data...)
			glog.V(0).Infof("resumed reading %s, got %d + %d = %d bytes",
				sourceChunk.GetFileIdString(), len(partialData), len(data), len(fullData))
			partialData = nil
		} else {
			fullData = data
		}

		if err := validateReplicatedRead(sourceChunk, fullData); err != nil {
			return err
		}
		fs.sourceServed(sourceChunk.GetFileIdString())

		transferStatus.mu.Lock()
		transferStatus.BytesReceived = int64(len(fullData))
		transferStatus.Status = "uploading"
		transferStatus.mu.Unlock()

		uploadOption := &operation.UploadOption{
			Filename:          savedFilename,
			Cipher:            false,
			IsInputCompressed: "gzip" == savedHeader.Get("Content-Encoding"),
			MimeType:          savedHeader.Get("Content-Type"),
			PairMap:           nil,
			RetryForever:      false,
			SourceUrl:         savedSourceUrl,
		}
		if len(sourceChunk.CipherKey) != 0 {
			// Forward the ciphertext as-is, including when it wraps gzip data.
			uploadOption.IsReplication = true
			uploadOption.ContentCrc32c = needle.ContentCrc32c(fullData)
		} else {
			cipher, cipherErr := fs.targetEncrypts()
			if cipherErr != nil {
				return cipherErr
			}
			uploadOption.Cipher = cipher
		}
		if fs.writeChunkByFiler {
			uploadOption.GenUploadUrl = operation.GenUploadUrlProxy(fs.address)
			uploadOption.FilerJwt = fs.jwtForFiler
		}
		currentFileId, uploadResult, uploadErr, _ := uploader.UploadWithRetry(
			fs,
			&filer_pb.AssignVolumeRequest{
				Count:       1,
				Replication: fs.replication,
				Collection:  fs.collection,
				TtlSec:      fs.dataTtlSec(replayed),
				DataCenter:  fs.dataCenter,
				DiskType:    fs.diskType,
				Path:        path,
			},
			uploadOption,
			util.NewBytesReader(fullData),
		)
		if uploadErr != nil {
			return fmt.Errorf("upload data: %w", uploadErr)
		}
		if uploadResult.Error != "" {
			return fmt.Errorf("upload result: %v", uploadResult.Error)
		}

		transientBackoff = 0
		stored = &filer_pb.FileChunk{FileId: currentFileId, CipherKey: sourceChunk.CipherKey, IsCompressed: sourceChunk.IsCompressed}
		if uploadOption.Cipher {
			stored.CipherKey, stored.IsCompressed = uploadResult.CipherKey, uploadResult.Gzip > 0
		}
		return nil
	}, func(retryErr error) (shouldContinue bool) {
		if errors.Is(retryErr, errChunkSizeMismatch) {
			glog.V(0).Infof("permanent size mismatch replicating %s for %s: %v",
				sourceChunk.GetFileIdString(), path, retryErr)
			transferStatus.mu.Lock()
			transferStatus.LastErr = retryErr.Error()
			transferStatus.mu.Unlock()
			return false
		}
		if fs.sourceMovedOn(path, replayed) {
			glog.V(1).Infof("skip retrying stale source %s for %s: %v", sourceChunk.GetFileIdString(), path, retryErr)
			return false
		}
		transferStatus.mu.Lock()
		transferStatus.LastErr = retryErr.Error()
		transferStatus.mu.Unlock()
		if isSourceChunkMissing(retryErr) {
			if !canCheckSupersession {
				glog.V(0).Infof("source does not have %s for %s, supersession unverifiable, propagating: %v",
					sourceChunk.GetFileIdString(), path, retryErr)
				return false
			}
			anchorId := topLevelId
			if anchorId == "" {
				anchorId = sourceChunk.GetFileIdString()
			}
			if fs.sourceDroppedChunk(path, anchorId, replayed) {
				glog.V(0).Infof("source no longer lists %s for %s, skipping the obsolete version: %v",
					anchorId, path, retryErr)
				return false
			}
		}
		if missingGate.isPermanent(retryErr) {
			glog.Errorf("source has not had %s for %s in %v, giving up on it: %v",
				sourceChunk.GetFileIdString(), path, missingGate.gracePeriod(retryErr), retryErr)
			return false
		}
		if lastingGate.isLasting(retryErr) {
			glog.Errorf("giving up on %s for %s: %v", sourceChunk.GetFileIdString(), path, retryErr)
			return false
		}
		if isRetryableSourceError(retryErr) || operation.IsUploadBackpressure(retryErr) {
			transientBackoff = nextTransientBackoff(transientBackoff)
			transferStatus.mu.Lock()
			transferStatus.BytesReceived = int64(len(partialData))
			transferStatus.Status = fmt.Sprintf("waiting %v", transientBackoff)
			transferStatus.mu.Unlock()
			glog.V(0).Infof("interrupted while replicating %s for %s (%d bytes received so far), backing off %v: %v",
				sourceChunk.GetFileIdString(), path, len(partialData), transientBackoff, retryErr)
			transientBackoffSleep(transientBackoff)
			transferStatus.mu.Lock()
			transferStatus.Status = "downloading"
			transferStatus.mu.Unlock()
		} else {
			glog.V(0).Infof("replicate %s for %s: %v", sourceChunk.GetFileIdString(), path, retryErr)
		}
		return true
	})
	if err != nil {
		return nil, fs.gaveUp(missingGate.wrap(err))
	}

	return stored, nil
}

const maxTransientBackoff = 2 * time.Minute

// transientBackoffSleep waits out a transient backoff; tests replace it so
// they can assert the escalating waits without sleeping for them.
var transientBackoffSleep = time.Sleep

// nextTransientBackoff escalates 10s -> doubling -> 2m cap so an overloaded
// destination can recover instead of being hammered by the RetryUntil loop.
func nextTransientBackoff(current time.Duration) time.Duration {
	if current < 10*time.Second {
		return 10 * time.Second
	}
	current *= 2
	if current > maxTransientBackoff {
		current = maxTransientBackoff
	}
	return current
}

func isEofError(err error) bool {
	if err == nil {
		return false
	}
	return errors.Is(err, io.ErrUnexpectedEOF) || errors.Is(err, io.EOF)
}

// isRetryableNetworkError reports whether err is a transient network failure worth
// a backoff-and-retry. A bare io.EOF counts here but not in util.IsTransientError:
// mid-transfer it means the chunk read was truncated, not that a stream ended
// cleanly. So does an expired deadline: a copy has none of its own, so it is the
// timeout of one connect, request or call.
func isRetryableNetworkError(err error) bool {
	if err == nil {
		return false
	}
	return isEofError(err) || errors.Is(err, context.DeadlineExceeded) ||
		status.Code(err) == codes.DeadlineExceeded || util.IsTransientError(err)
}

// isRetryableUploadError reports whether a target upload failure is a transient
// transport interruption worth backing off on. An HTTP failure status the target
// answered with (4xx or 5xx) and a complete but malformed reply are not network
// failures, whatever words their formatted errors (which carry the target URL)
// might match. An interrupted success reply is still a transport failure, and so
// is an answer that the request body could not be read, so they stay retryable.
func isRetryableUploadError(err error) bool {
	if operation.IsUploadBodyInterrupted(err) {
		return true
	}
	if operation.IsUploadAnsweredFailure(err) {
		return false
	}
	if operation.IsUploadResponseInterrupted(err) {
		return true
	}
	if operation.IsUploadAnswered(err) {
		return false
	}
	return isRetryableNetworkError(err)
}

// isRetryableSourceError reports whether a failed source read is a transient
// failure worth backing off on. An answer the source gave with an HTTP status
// is classified by that status before the message keyword matcher runs: the
// error text also carries the source URL, so a host name containing a transient
// keyword (such as "unavailable") must not turn a persistent answer like a 500
// into an endless retry. 429 and 503 are the refusals a volume server sends
// while it is short of capacity, and 502 and 504 come from a proxy that does
// not reach it, so those stay retryable. Upload failures use the same rule for
// the target host name.
func isRetryableSourceError(err error) bool {
	var statusErr *util_http.HTTPStatusError
	if errors.As(err, &statusErr) {
		switch statusErr.StatusCode {
		case http.StatusTooManyRequests, http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			return true
		}
		return false
	}
	return isRetryableUploadError(err)
}

// errChunkSizeMismatch is a permanent (non-retriable) replication failure.
var errChunkSizeMismatch = errors.New("chunk size mismatch")

// validateReplicatedRead checks the bytes read for sourceChunk against its
// metadata. A truncate shortens a chunk's Size and leaves its needle and ETag
// as they were, so more bytes than Size are fine when they are the needle the
// ETag names: the copy is stored the same way, whole under the shorter Size.
func validateReplicatedRead(sourceChunk *filer_pb.FileChunk, data []byte) error {
	if len(sourceChunk.CipherKey) != 0 {
		return validateEncryptedRead(sourceChunk, data)
	}
	if uint64(len(data)) == sourceChunk.Size {
		return nil
	}
	if uint64(len(data)) > sourceChunk.Size && etagNamesData(sourceChunk.ETag, data) {
		return nil
	}
	return fmt.Errorf("%w: read %s got %d bytes, source metadata says %d",
		errChunkSizeMismatch, sourceChunk.GetFileIdString(),
		len(data), sourceChunk.Size)
}

// validateEncryptedRead checks the ciphertext read for sourceChunk, whose Size
// counts the plaintext. The key is the chunk's own, so bytes it opens are the
// chunk's needle, and more of them than Size are a truncate whatever the ETag.
func validateEncryptedRead(sourceChunk *filer_pb.FileChunk, data []byte) error {
	plain, err := util.Decrypt(data, sourceChunk.CipherKey)
	if err != nil {
		return fmt.Errorf("%w: decrypt %s: %v", errChunkSizeMismatch, sourceChunk.GetFileIdString(), err)
	}
	size := uint64(len(plain))
	if sourceChunk.IsCompressed {
		var n int64
		gr, err := gzip.NewReader(bytes.NewReader(plain))
		if err == nil {
			// a chunk's logical size is a uint32, so decode no further
			n, err = io.Copy(io.Discard, io.LimitReader(gr, math.MaxUint32+1))
		}
		if err != nil || n > math.MaxUint32 {
			// err can read "unexpected EOF", which passes for a network failure
			return fmt.Errorf("%w: invalid gzip data for %s", errChunkSizeMismatch, sourceChunk.GetFileIdString())
		}
		size = uint64(n)
	}
	if size < sourceChunk.Size {
		return fmt.Errorf("%w: decrypted %s to %d bytes, source metadata says %d",
			errChunkSizeMismatch, sourceChunk.GetFileIdString(),
			size, sourceChunk.Size)
	}
	return nil
}

// etagNamesData reports whether etag is the digest of data. The chunk was
// hashed in its filer's digest mode, which filer.sync does not adopt.
func etagNamesData(etag string, data []byte) bool {
	digest := util.Base64Md5ToBytes(etag)
	if len(digest) != md5.Size {
		return false
	}
	if bytes.Equal(digest, util.Md5For(util.DigestSha256, data)) {
		return true
	}
	return util.CheckDigest(util.DigestMd5) == nil && bytes.Equal(digest, util.Md5For(util.DigestMd5, data))
}

func (fs *FilerSink) newMissingSourceChunkGate(fileId string) *missingSourceChunkGate {
	return &missingSourceChunkGate{sink: fs, volumeId: filer.VolumeId(fileId), fileId: fileId}
}

// sourceVolumeMissingSince returns when the sink first found volumeId
// unlocatable, recording now on the first sighting.
func (fs *FilerSink) sourceVolumeMissingSince(volumeId string) time.Time {
	since, _ := fs.missingVolumes.LoadOrStore(volumeId, time.Now())
	return since.(time.Time)
}

// sourceNeedleMissingSince returns when fileId first came back not-found from
// an answering volume, recording now on the first sighting.
func (fs *FilerSink) sourceNeedleMissingSince(fileId string) time.Time {
	since, _ := fs.missingNeedles.LoadOrStore(fileId, time.Now())
	return since.(time.Time)
}

// sourceConfirmedChunkMissingSince returns when fileId first came back
// confirmed missing, recording now on the first sighting.
func (fs *FilerSink) sourceConfirmedChunkMissingSince(fileId string) time.Time {
	since, _ := fs.confirmedMissingNeedles.LoadOrStore(fileId, time.Now())
	return since.(time.Time)
}

// maxServedProbes bounds the probes kept. They are of different volumes, so
// the volume of the newest one being down does not decide alone.
const maxServedProbes = 8

// sourceServed records a chunk the source did serve: a probe
// sourceStillServesChunks re-checks, proof its volume is locatable again, and
// proof the needle itself is back if it had been reported missing.
func (fs *FilerSink) sourceServed(fileId string) {
	fs.rememberServed(fileId)
	fs.missingVolumes.Delete(filer.VolumeId(fileId))
	fs.missingNeedles.Delete(fileId)
	fs.confirmedMissingNeedles.Delete(fileId)
}

// rememberServed makes fileId the newest probe, in place of an older one of
// its volume.
func (fs *FilerSink) rememberServed(fileId string) {
	volumeId := filer.VolumeId(fileId)
	fs.servedMu.Lock()
	defer fs.servedMu.Unlock()
	if len(fs.servedProbes) > 0 && filer.VolumeId(fs.servedProbes[0]) == volumeId {
		fs.servedProbes[0] = fileId
		return
	}
	probes := make([]string, 0, maxServedProbes)
	probes = append(probes, fileId)
	for _, probe := range fs.servedProbes {
		if len(probes) == maxServedProbes {
			break
		}
		if filer.VolumeId(probe) != volumeId {
			probes = append(probes, probe)
		}
	}
	fs.servedProbes = probes
}

// ServedChunks returns the probes, newest first, for the sync cursor: a
// restarted sync takes them back with SeedServedChunks.
func (fs *FilerSink) ServedChunks() []string {
	fs.servedMu.Lock()
	defer fs.servedMu.Unlock()
	return append([]string(nil), fs.servedProbes...)
}

// SeedServedChunks takes the probes a previous run of the sync kept in its
// cursor. A sync that has served nothing since it started has no probe of its
// own, so without them it could never write off an entry whose volume has no
// location, however long the rest of the source keeps serving. They queue
// behind the chunks served since, which stay newer.
func (fs *FilerSink) SeedServedChunks(fileIds []string) {
	fs.servedMu.Lock()
	defer fs.servedMu.Unlock()
	for _, fileId := range fileIds {
		if len(fs.servedProbes) == maxServedProbes {
			return
		}
		if fileId == "" || fs.hasProbeOfVolumeLocked(filer.VolumeId(fileId)) {
			continue
		}
		fs.servedProbes = append(fs.servedProbes, fileId)
	}
}

func (fs *FilerSink) hasProbeOfVolumeLocked(volumeId string) bool {
	for _, probe := range fs.servedProbes {
		if filer.VolumeId(probe) == volumeId {
			return true
		}
	}
	return false
}

// sourceStillServesChunks reports whether the source cluster can still produce one
// of the last chunks it served. A volume with no locations reads the same whether it
// was vacuumed away or every replica is down, so before an entry is written off the
// sink re-reads file ids the source did serve: if none of them can be produced
// either the source is in an outage, and skipping would drop live files wholesale.
// It is a read and not a lookup because a lookup only proves the master still has
// the topology, not that a volume server answers.
func (fs *FilerSink) sourceStillServesChunks() bool {
	if fs.filerSource == nil {
		return false
	}
	for _, probe := range fs.ServedChunks() {
		_, _, resp, err := fs.filerSource.ReadPart(probe, 0)
		if err != nil {
			glog.V(0).Infof("source cannot serve %s either, so it is not only the one chunk: %v", probe, err)
			continue
		}
		util_http.CloseResponse(resp)
		return true
	}
	return false
}

// sourceDroppedChunk reports whether the live source entry still exists but no
// longer references fileId — a version rewritten in place, which the mtime
// supersession check cannot see. The live entry's mtime does not matter: a
// client that preserves timestamps stamps a rewrite with an older mtime, and
// the chunk it stopped referencing is just as gone. A live entry committed
// before the replayed version lags the event and proves nothing.
func (fs *FilerSink) sourceDroppedChunk(targetPath string, fileId string, replayed *filer_pb.Entry) bool {
	sourcePath, ok := fs.targetPathToSourcePath(targetPath)
	if !ok {
		return false
	}
	live, _, err := fs.sourceFile(sourcePath, replayed)
	if err != nil || live == nil || committedBefore(live, replayed) {
		return false
	}
	return !chunkFileIds(live.GetChunks())[fileId]
}

// chunkFileIds indexes a chunk list by file id. The id is the immutable needle
// identity, so the sets compare chunk content exactly — manifest chunks need no
// resolution, and no volume reads are involved.
func chunkFileIds(chunks []*filer_pb.FileChunk) map[string]bool {
	ids := make(map[string]bool, len(chunks))
	for _, c := range chunks {
		ids[c.GetFileIdString()] = true
	}
	return ids
}

// SourceSupersedes reports whether the live source's entry at sourcePath has
// moved past the replayed version (mtimeNs) — deleted or strictly newer — so
// skipping it is lossless. Exported for filer.backup's non-filer-sink decision.
func SourceSupersedes(ctx context.Context, filerSource *source.FilerSource, sourcePath util.FullPath, mtimeNs int64) bool {
	if filerSource == nil {
		return false
	}
	sourceEntry, _, _, err := filer_pb.GetEntry(ctx, filerSource, sourcePath)
	return sourceSupersedes(sourcePath, sourceEntry, err, mtimeNs)
}

// sourceSupersedes reports whether the replayed version (sourceMtimeNs) is stale:
// true if the source entry is gone or strictly newer, false on a same/older version
// or any non-"not found" lookup error (so a transient failure never skips a live
// file). GetEntry signals missing as ErrNotFound — possibly wrapped or a plain gRPC
// string, occasionally a nil entry — all treated as gone.
func sourceSupersedes(sourcePath util.FullPath, sourceEntry *filer_pb.Entry, lookupErr error, sourceMtimeNs int64) bool {
	if lookupErr != nil {
		if errors.Is(lookupErr, filer_pb.ErrNotFound) || strings.Contains(lookupErr.Error(), filer_pb.ErrNotFound.Error()) {
			glog.V(1).Infof("source entry %s no longer exists: %v", sourcePath, lookupErr)
			return true
		}
		glog.V(1).Infof("lookup source entry %s: %v", sourcePath, lookupErr)
		return false
	}
	if sourceEntry == nil {
		glog.V(1).Infof("source entry %s no longer exists", sourcePath)
		return true
	}

	// source still holds the entry; only a strictly-newer mtime proves staleness,
	// and only when there is a valid replayed mtime to compare against.
	if sourceMtimeNs <= 0 {
		return false
	}
	return getEntryMtimeNs(sourceEntry) > sourceMtimeNs
}

func (fs *FilerSink) targetPathToSourcePath(targetPath string) (util.FullPath, bool) {
	if fs.filerSource == nil {
		return "", false
	}

	// Incremental sink keys carry a date prefix (sinkDir/YYYY-MM-DD/relPath) that
	// can't be reversed to a source path; report unmappable rather than build a path
	// under a nonexistent dated dir, which would read as ErrNotFound and skip a live entry.
	if fs.isIncremental {
		return "", false
	}

	normalizePath := func(p string) string {
		p = strings.TrimSuffix(p, "/")
		if p == "" {
			return "/"
		}
		return p
	}

	sourceRoot := normalizePath(fs.filerSource.Dir)
	targetRoot := normalizePath(fs.dir)
	targetPath = normalizePath(targetPath)

	var relative string
	switch {
	case targetRoot == "/":
		relative = strings.TrimPrefix(targetPath, "/")
	case targetPath == targetRoot:
		relative = ""
	case strings.HasPrefix(targetPath, targetRoot+"/"):
		relative = targetPath[len(targetRoot)+1:]
	default:
		return "", false
	}

	if relative == "" {
		return util.FullPath(sourceRoot), true
	}
	return util.FullPath(sourceRoot).Child(relative), true
}

var _ = filer_pb.FilerClient(&FilerSink{})

func (fs *FilerSink) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {

	return pb.WithGrpcClient(context.Background(), streamingMode, fs.signature, func(grpcConnection *grpc.ClientConn) error {
		client := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(grpcConnection, fs.filerTokenSource))
		return fn(client)
	}, fs.grpcAddress, false, fs.grpcDialOption)

}

func (fs *FilerSink) AdjustedUrl(location *filer_pb.Location) string {
	return location.Url
}

func (fs *FilerSink) GetDataCenter() string {
	return fs.dataCenter
}
