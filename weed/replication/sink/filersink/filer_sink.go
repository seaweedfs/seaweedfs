package filersink

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"math"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"

	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/security"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/sink"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	util_http_client "github.com/seaweedfs/seaweedfs/weed/util/http/client"
)

// ChunkTransferSnapshot is a lock-free, copyable view of a chunk transfer's
// progress, returned by ActiveTransfers.
type ChunkTransferSnapshot struct {
	ChunkFileId   string
	Path          string
	BytesReceived int64
	Status        string // "downloading", "uploading", or "waiting 10s" etc.
	LastErr       string
}

// ChunkTransferStatus tracks the progress of a single chunk being replicated.
// Fields are guarded by mu: ChunkFileId and Path are immutable after creation,
// while BytesReceived, Status, and LastErr are updated by fetchAndWrite and
// read by ActiveTransfers.
type ChunkTransferStatus struct {
	mu sync.RWMutex
	ChunkTransferSnapshot
}

type FilerSink struct {
	filerSource       *source.FilerSource
	grpcAddress       string
	dir               string
	replication       string
	collection        string
	ttlSec            int32
	diskType          string
	dataCenter        string
	grpcDialOption    grpc.DialOption
	address           string
	writeChunkByFiler bool
	isIncremental     bool
	executor          *util.LimitedConcurrentExecutor
	signature         int32
	activeTransfers   sync.Map // chunkFileId -> *ChunkTransferStatus
	uploader          *operation.Uploader
	httpClient        *util_http_client.HTTPClient // nil reads the target with the global one
	jwtForFiler       security.FilerJwtProvider
	filerTokenSource  security.FilerTokenSource
	// servedProbes are the chunks the source did serve most recently, newest
	// first and one per volume: the probes sourceStillServesChunks re-checks
	// before writing an entry off.
	servedMu       sync.Mutex
	servedProbes   []string
	missingVolumes sync.Map // source volume id -> time.Time first found unlocatable
	// missingNeedles records when each file id first came back not-found from an
	// answering volume: only that needle serving again resets it, so a live
	// volume's other needles neither shorten nor restart the wait.
	missingNeedles sync.Map // source file id -> time.Time first answered not-found
	// confirmedMissingNeedles records when each file id first came back
	// confirmed missing (source.ErrChunkNotFound). It is kept apart from
	// missingNeedles so the short confirmed grace starts at the first confirmed
	// answer instead of inheriting the age of an earlier ambiguous 404.
	confirmedMissingNeedles sync.Map // source file id -> time.Time first confirmed missing
	// targetConfig is the target filer's configuration, nil until it answered
	targetConfig atomic.Pointer[filer_pb.GetFilerConfigurationResponse]
	linkLocks    *util.LockTable[string] // by source link id
	twoWay       bool                    // another sync runs back from the target
	// disableErrorRetry returns a lasting chunk error to a caller that logs it and moves on
	disableErrorRetry bool
}

func init() {
	sink.Sinks = append(sink.Sinks, &FilerSink{})
}

func (fs *FilerSink) GetName() string {
	return "filer"
}

func (fs *FilerSink) GetSinkToDirectory() string {
	return fs.dir
}

func (fs *FilerSink) GetDestinationIdentity() string {
	return fs.grpcAddress + "\x00" + fs.dir
}

func (fs *FilerSink) IsIncremental() bool {
	return fs.isIncremental
}

func (fs *FilerSink) Initialize(configuration util.Configuration, prefix string) error {
	fs.isIncremental = configuration.GetBool(prefix + "is_incremental")
	fs.dataCenter = configuration.GetString(prefix + "dataCenter")
	fs.signature = util.RandomInt32()
	return fs.DoInitialize(
		"",
		configuration.GetString(prefix+"grpcAddress"),
		configuration.GetString(prefix+"directory"),
		configuration.GetString(prefix+"replication"),
		configuration.GetString(prefix+"collection"),
		configuration.GetInt(prefix+"ttlSec"),
		configuration.GetString(prefix+"disk"),
		security.LoadClientTLS(util.GetViper(), "grpc.client"),
		false)
}

func (fs *FilerSink) SetSourceFiler(s *source.FilerSource) {
	fs.filerSource = s
}

// TargetFiler names the filer this sink writes into.
func (fs *FilerSink) TargetFiler() string {
	return fs.grpcAddress
}

// TargetDigest returns the digest the target filer reports, empty for a
// filer that predates the setting.
func (fs *FilerSink) TargetDigest() (digest string, err error) {
	err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return err
		}
		digest = resp.Digest
		return nil
	})
	return
}

// targetEncrypts reports whether what is uploaded for the target filer must be
// encrypted, as that filer does with what it writes itself.
func (fs *FilerSink) targetEncrypts() (bool, error) {
	config, err := fs.targetConfiguration()
	return config.GetCipher(), err
}

func (fs *FilerSink) targetConfiguration() (config *filer_pb.GetFilerConfigurationResponse, err error) {
	if known := fs.targetConfig.Load(); known != nil {
		return known, nil
	}
	err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
		config, err = client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
		return err
	})
	if err != nil {
		return nil, fmt.Errorf("read target filer configuration: %w", err)
	}
	fs.targetConfig.Store(config)
	return config, nil
}

// SetUploader sets a custom uploader for this sink, used when the target
// cluster requires different TLS certificates than the global config.
// Must be called during initialization, before any replication goroutines
// start, since it writes fs.uploader without synchronization.
func (fs *FilerSink) SetUploader(uploader *operation.Uploader) {
	fs.uploader = uploader
}

// SetHttpClient sets the HTTP client for chunks on the target, used when the
// target cluster requires different TLS certificates than the global config.
// Must be called during initialization, before any replication goroutines start.
func (fs *FilerSink) SetHttpClient(client *util_http_client.HTTPClient) {
	fs.httpClient = client
	fs.SetUploader(operation.NewUploaderWithHttpClient(client))
}

// SetTwoWay tells the sink that another sync runs back from its target.
// Must be called during initialization, before any replication goroutines start.
func (fs *FilerSink) SetTwoWay(twoWay bool) {
	fs.twoWay = twoWay
}

// SetDisableErrorRetry tells the sink that its caller logs a failed entry and
// moves on. Must be called during initialization, before any replication
// goroutines start.
func (fs *FilerSink) SetDisableErrorRetry(disableErrorRetry bool) {
	fs.disableErrorRetry = disableErrorRetry
}

// SetFilerJwtProvider sets the filer API credential for proxied chunk writes.
// Must be called during initialization, before any replication goroutines start.
func (fs *FilerSink) SetFilerJwtProvider(provider security.FilerJwtProvider) {
	fs.jwtForFiler = provider
}

// SetFilerTokenSource sets the per-RPC gRPC credential source for this filer.
// It is resolved again for every RPC attempt, including reconnects.
func (fs *FilerSink) SetFilerTokenSource(source security.FilerTokenSource) {
	fs.filerTokenSource = source
}

func (fs *FilerSink) getUploader() (*operation.Uploader, error) {
	if fs.uploader != nil {
		return fs.uploader, nil
	}
	return operation.NewUploader()
}

func (fs *FilerSink) DoInitialize(address, grpcAddress string, dir string,
	replication string, collection string, ttlSec int, diskType string, grpcDialOption grpc.DialOption, writeChunkByFiler bool) (err error) {
	fs.address = address
	if fs.address == "" {
		fs.address = pb.GrpcAddressToServerAddress(grpcAddress)
	}
	fs.grpcAddress = grpcAddress
	fs.dir = dir
	fs.replication = replication
	fs.collection = collection
	fs.ttlSec = int32(ttlSec)
	fs.diskType = diskType
	fs.grpcDialOption = grpcDialOption
	fs.writeChunkByFiler = writeChunkByFiler
	fs.executor = util.NewLimitedConcurrentExecutor(32)
	fs.linkLocks = util.NewLockTable[string]()
	return nil
}

// SetChunkConcurrency replaces the chunk replication executor with one using the
// given concurrency limit. Must be called during initialization, before any
// replication goroutines start, since it replaces fs.executor without
// synchronization.
func (fs *FilerSink) SetChunkConcurrency(concurrency int) {
	if concurrency > 0 {
		fs.executor = util.NewLimitedConcurrentExecutor(concurrency)
	}
}

// ActiveTransfers returns an immutable snapshot of all in-progress chunk transfers.
func (fs *FilerSink) ActiveTransfers() []ChunkTransferSnapshot {
	var transfers []ChunkTransferSnapshot
	fs.activeTransfers.Range(func(key, value any) bool {
		t := value.(*ChunkTransferStatus)
		t.mu.RLock()
		transfers = append(transfers, t.ChunkTransferSnapshot)
		t.mu.RUnlock()
		return true
	})
	return transfers
}

var _ sink.EntryMover = (*FilerSink)(nil)

// MoveEntry relocates oldKey to newKey on the target filer via AtomicRenameEntry:
// a metadata-only move that relocates a whole subtree in one transaction, so a
// directory rename never leaves descendants missing and chunks are neither
// re-copied nor leaked.
//
// When the move fails because the old path is genuinely gone on the sink — a
// descendant the parent rename already relocated, or one never replicated —
// there is nothing to move, so it creates the new path instead (CreateEntry
// short-circuits when the entry is already there, and never deletes). Existence
// is re-checked with a direct lookup rather than inferred from the rename error,
// so a rolled-back move that left the old entry intact propagates for retry
// instead of being mistaken for "gone".
func (fs *FilerSink) MoveEntry(oldKey, newKey string, oldEntry, newEntry *filer_pb.Entry, signatures []int32) error {
	oldDir, oldName := util.FullPath(oldKey).DirAndName()
	newDir, newName := util.FullPath(newKey).DirAndName()

	kept, err := fs.keepsMoveTarget(newKey, newEntry, false)
	if err != nil {
		return fmt.Errorf("move %s => %s: %w", oldKey, newKey, err)
	}
	if kept {
		if len(newEntry.HardLinkId) > 0 {
			// leaves newKey alone too, and brings the file's other names up to date
			return fs.CreateEntry(newKey, newEntry, signatures)
		}
		return nil
	}

	// The rename relocates whatever version the destination holds, which can
	// predate the event's snapshot — e.g. a queued update skipped after the
	// source already moved to the new name. Reconcile content the same way an
	// in-place update does, and before the rename: once the old path is gone, a
	// retry falls back to creating the new one, which keeps an entry already
	// there if its mtime is newer.
	if oldEntry != nil {
		found, err := fs.updateEntry(oldKey, oldDir, newKey, oldEntry, newEntry, true, signatures)
		if errors.Is(err, errKeepsOwn) {
			glog.Warningf("move %s => %s: the old path is not what the source moved, creating %s", oldKey, newKey, newKey)
			return fs.CreateEntry(newKey, newEntry, signatures)
		}
		if found && err != nil {
			return err
		}
	}

	err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(context.Background(), &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: oldDir,
			OldName:      oldName,
			NewDirectory: newDir,
			NewName:      newName,
			Signatures:   signatures,
		})
		return err
	})
	if err == nil {
		return nil
	}
	if missing, lookupErr := fs.entryMissing(oldKey); lookupErr == nil && missing {
		glog.V(2).Infof("move %s => %s: old path gone, creating %s", oldKey, newKey, newKey)
		return fs.CreateEntry(newKey, newEntry, signatures)
	}
	if kept, lookupErr := fs.keepsMoveTarget(newKey, newEntry, true); lookupErr == nil && kept {
		return nil
	}
	return fmt.Errorf("move %s => %s: %w", oldKey, newKey, err)
}

// entryMissing reports whether key has no entry on the target filer. A lookup
// not-found (sentinel or the gRPC string form) means missing; any other lookup
// error is returned so the caller does not treat an unknown state as missing.
func (fs *FilerSink) entryMissing(key string) (bool, error) {
	dir, name := util.FullPath(key).DirAndName()
	missing := false
	err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, lookupErr := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: dir,
			Name:      name,
		})
		if lookupErr == nil {
			return nil
		}
		if isEntryNotFound(lookupErr) {
			missing = true
			return nil
		}
		return lookupErr
	})
	return missing, err
}

// isEntryNotFound reports a lookup not-found. filer_pb.LookupEntry already maps
// every miss, plain-text ones included, to the sentinel; the same text on any
// other status is a failed read.
func isEntryNotFound(err error) bool {
	return errors.Is(err, filer_pb.ErrNotFound)
}

// CreateEntry writes entry at key and never deletes. A destination entry that
// already holds the content keeps its chunks and takes the source's metadata
// (see catchUpMetadata). A write over an existing entry of the same object
// version keeps the stronger object lock of the two and the later WORM stamp.
func (fs *FilerSink) CreateEntry(key string, entry *filer_pb.Entry, signatures []int32) error {
	return fs.createEntry(key, entry, signatures, true)
}

// CreateEntryLatest writes an entry the caller already resolved as the current
// source state, so the stale-replay check against the key's own source path
// does not apply.
func (fs *FilerSink) CreateEntryLatest(key string, entry *filer_pb.Entry, signatures []int32) error {
	return fs.createEntry(key, entry, signatures, false)
}

func (fs *FilerSink) createEntry(key string, entry *filer_pb.Entry, signatures []int32, checkSourceVersion bool) error {
	defer fs.lockLink(entry)()

	return fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

		dir, name := util.FullPath(key).DirAndName()

		// look up existing entry
		lookupRequest := &filer_pb.LookupDirectoryEntryRequest{
			Directory: dir,
			Name:      name,
		}
		// glog.V(1).Infof("lookup: %v", lookupRequest)
		// A resolved-latest write carries the caller's pick of the current
		// version, which can be older than the destination copy it replaces
		// (the deleted latest) — only provably identical content skips it.
		satisfied := destinationHoldsContent
		if checkSourceVersion {
			satisfied = destinationSatisfiesSource
		}
		var existing *filer_pb.Entry
		isNewerFile := false
		if resp, err := filer_pb.LookupEntry(context.Background(), client, lookupRequest); err == nil {
			existing = resp.Entry
			if !checkSourceVersion && existing.IsDirectory && !entry.IsDirectory {
				if existing.IsDirectoryKeyObject() && !existing.IsPrefixObject() {
					glog.Warningf("skip %s: the folder object %s/ is at its path", key, key)
					return nil
				}
				entry = onFolder(entry, existing)
			}
			// The destination may already hold this content, with metadata the
			// source changed in place since: an object lock, tags, a version
			// pointer, or a chunk stored again under a new file id. Bring the
			// metadata over without copying any data.
			var updated *filer_pb.Entry
			var sourceErr error
			holdsContent := false
			// a name of another file on the target is decided below: an update would change all its names
			sameFile := fs.sameLink(resp.Entry, entry)
			if checkSourceVersion && sameFile {
				updated, holdsContent = catchUpMetadata(resp.Entry, entry, fs.ttlSec, time.Now())
				if holdsContent && updated != nil {
					// a replayed event can be older than what the destination
					// already took: write the source's current version
					current, gone, err := fs.catchUpSource(key, entry)
					if err != nil {
						glog.Warningf("look up source of %s before metadata update, taking only a stronger lock: %v", key, err)
						sourceErr = fmt.Errorf("look up source of %s: %w", key, err)
					}
					switch {
					case gone || err != nil:
						// The source deleted the entry since or cannot be read, so
						// nothing but the event tells its lock: the copy takes the
						// stronger lock and the later WORM stamp, which roll nothing
						// back, and keeps the rest as it is. An unread source
						// retries the event for the rest.
						updated = keepStrongerLockOnly(resp.Entry, entry, time.Now())
						if updated == nil {
							glog.V(1).Infof("skip %s, the copy holds the event's lock", key)
							return sourceErr
						}
					case current != entry:
						// the event's lock still counts, as had the sink run before
						// the source moved on, but not for another object version
						// unless a pending rename keeps the copy on the event's
						locked := keepStrongerLockOnly(resp.Entry, entry, time.Now())
						base := resp.Entry
						_, pending := resp.Entry.GetExtended()[filer.ExtRemoteRenameSourceKey]
						if locked != nil && (pending || bytes.Equal(entry.GetExtended()[s3_constants.ExtVersionIdKey], current.GetExtended()[s3_constants.ExtVersionIdKey])) {
							base = locked
						}
						// other live content is decided on the replayed event, as
						// before; the live version's own event brings it, and the
						// copy of the event's content takes the event's lock meanwhile
						if u, h := catchUpMetadata(base, current, fs.ttlSec, time.Now()); h && fs.sameLink(resp.Entry, current) {
							if u == nil && base != resp.Entry {
								u = base
							}
							entry, updated = current, u
						} else if locked != nil {
							updated = locked
						} else {
							holdsContent = false
						}
					}
				}
			} else if sameFile && !checkSourceVersion && fs.holdsContent(resp.Entry, entry) {
				// A resolved-latest write carries the caller's pick of the current
				// version, which can be older than the destination copy it replaces
				// (the deleted latest): only provably identical content is kept, and
				// of its metadata only a later WORM stamp is taken.
				holdsContent = true
				if entry.GetWormEnforcedAtTsNs() > resp.Entry.GetWormEnforcedAtTsNs() {
					updated = proto.Clone(resp.Entry).(*filer_pb.Entry)
					updated.WormEnforcedAtTsNs = entry.GetWormEnforcedAtTsNs()
				}
			}
			if holdsContent {
				if updated == nil {
					glog.V(3).Infof("skip overwriting %s", key)
					return nil
				}
				glog.V(2).Infof("update metadata of %s", key)
				updated.Attributes = fs.targetAttributes(key, resp.Entry, updated)
				// a concurrent write since the lookup fails the update, and the retried event decides again
				if _, err := client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
					Directory:          dir,
					Entry:              updated,
					IsFromOtherCluster: true,
					Signatures:         signatures,
					Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
						{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: resp.Entry},
					}},
				}); err != nil {
					return fmt.Errorf("update metadata of %s: %w", key, err)
				}
				return sourceErr
			}
			// One without a link may be from before the file was linked, unless it was written since.
			isNewer := getEntryMtimeNs(existing) > getEntryMtimeNs(entry)
			// Such a file stays, but the linked one may have other names here that need the write.
			isNewerFile = isNewer && checkSourceVersion && len(fs.targetLinkId(entry.HardLinkId)) > 0 && !fs.sameLink(existing, entry)
			if !isNewerFile && (len(entry.HardLinkId) == 0 || fs.sameLink(existing, entry) || isNewer) && satisfied(existing, entry) {
				glog.V(3).Infof("skip overwriting %s", key)
				return nil
			}
			glog.Warningf("re-replicating %s: destination not current (dst %d chunks, src %d chunks)",
				key, len(resp.Entry.GetChunks()), len(entry.GetChunks()))
		}

		// A version the source already moved past is superseded by a later
		// event, so fetching its chunks only feeds a write that is obsolete on
		// arrival — skip before any read. When the source holds a newer live
		// version, replicate it directly: the superseding event may never be
		// delivered to this sink.
		nameReused := false
		if checkSourceVersion {
			var live *filer_pb.Entry
			var movedOn bool
			if live, movedOn, nameReused = fs.sourceVersion(key, entry); movedOn {
				if live == nil {
					glog.Warningf("skip stale entry %s, source superseded before replicate", key)
					return nil
				}
				glog.Warningf("entry %s superseded before replicate; syncing live version", key)
				if len(entry.HardLinkId) == 0 {
					defer fs.lockLink(live)()
				}
				entry = live
				satisfied = destinationHoldsContent // live is current whatever its mtime
			}
		}
		if isNewerFile && getEntryMtimeNs(existing) > getEntryMtimeNs(entry) {
			if len(entry.HardLinkId) == 0 {
				return nil
			}
			nameReused = true
		}
		kept := otherKind(existing, entry)
		if checkSourceVersion && !kept {
			var err error
			if kept, err = fs.keepsOwn(client, key, existing, entry); err != nil {
				return err
			}
		}
		if (nameReused || kept) && !fs.sameLink(existing, entry) && len(fs.targetLinkId(entry.HardLinkId)) > 0 {
			return fs.writeLinkedFile(client, key, nil, entry, signatures, func(linked *filer_pb.Entry) bool { return satisfied(linked, entry) })
		}
		if kept {
			glog.Errorf("skip %s, it is not synced: the target keeps what it has there", key)
			return nil
		}
		return fs.writeEntry(client, key, existing, entry, signatures, satisfied)
	})
}

// onFolder returns the object entry as the filer stores it on a folder that other
// keys are in: the folder keeps its mode and owner, and is no name of a linked file.
func onFolder(entry, folder *filer_pb.Entry) *filer_pb.Entry {
	entry = proto.Clone(entry).(*filer_pb.Entry)
	entry.MarkPrefixObject()
	entry.HardLinkId, entry.HardLinkCounter = nil, 0
	if to, from := entry.Attributes, folder.Attributes; to != nil && from != nil {
		to.FileMode, to.Uid, to.Gid, to.UserName, to.GroupName = from.FileMode, from.Uid, from.Gid, from.UserName, from.GroupName
		to.TtlSec = 0
	}
	return entry
}

// writeEntry stores entry at key, which holds existing now. satisfied tells that
// the target's hard-linked file needs no write once key is a name of it.
func (fs *FilerSink) writeEntry(client filer_pb.SeaweedFilerClient, key string, existing, entry *filer_pb.Entry, signatures []int32, satisfied func(existing, entry *filer_pb.Entry) bool) error {
	dir, name := util.FullPath(key).DirAndName()
	linkId, isTaken := fs.targetLinkId(entry.HardLinkId), existing != nil
	stored := existing
	if existing != nil && fs.sameLink(existing, entry) {
		linkId = existing.HardLinkId
	} else if len(linkId) > 0 {
		linked, err := fs.linkName(client, key, existing, linkId, signatures, nil)
		if isLinkRefused(err) {
			glog.Warningf("replicate %s as a file of its own: %v", key, err)
			linkId = nil
		} else if err != nil {
			return err
		} else if linked != nil {
			if satisfied(linked, entry) {
				return nil
			}
			if kept, err := fs.keepsLinked(client, key, linked, nil, entry); kept || err != nil {
				return err
			}
		}
		existing, isTaken = linked, isTaken || linked != nil
		if linked != nil {
			stored = linked
		}
	} else {
		existing = nil // a name of another file, which lives on
	}
	linkCount := existing.GetHardLinkCounter()
	if len(linkId) > 0 && linkCount == 0 {
		linkCount = 1
	}

	copiedFrom := time.Now()
	replicatedChunks, err := fs.replicateChunks(context.Background(), entry.GetChunks(), key, entry, "")

	if err != nil {
		// don't swallow: committing mismatched bytes would propagate corruption
		if errors.Is(err, errChunkSizeMismatch) {
			return fs.onCorruptChunk(key, entry, err)
		}
		return fs.onReplicateChunkError(key, entry, err)
	}

	// glog.V(4).Infof("replicated %s %+v ===> %+v", key, entry.GetChunks(), replicatedChunks)

	// A write over the same object version never weakens its lock or
	// moves its WORM stamp back. Another version written over the key, as
	// filer.backup -s3.flattenVersions does, or new content of an
	// unversioned key, comes with its own lock: the old one must not stay.
	extended, wormTsNs := entry.Extended, entry.GetWormEnforcedAtTsNs()
	if existing != nil && sameObjectVersion(existing, entry) {
		extended = keepStrongerObjectLock(entry.GetExtended(), existing.GetExtended(), time.Now())
		wormTsNs = max(wormTsNs, existing.GetWormEnforcedAtTsNs())
	}
	attributes := fs.targetAttributes(key, existing, entry)
	extended = fs.expireWithData(attributes, extended, stored, nil, replicatedChunks, copiedFrom)
	request := &filer_pb.CreateEntryRequest{
		Directory: dir,
		Entry: &filer_pb.Entry{
			Name:            name,
			IsDirectory:     entry.IsDirectory,
			Attributes:      attributes,
			Extended:        extended,
			Chunks:          replicatedChunks,
			Content:         entry.Content,
			RemoteEntry:     entry.RemoteEntry,
			HardLinkId:      linkId,
			HardLinkCounter: linkCount,
			// decided with the lock above
			WormEnforcedAtTsNs: wormTsNs,
		},
		// the first name of a file: another writer may have made one since
		OExcl:              !isTaken && len(linkId) > 0,
		IsFromOtherCluster: true,
		Signatures:         signatures,
	}

	glog.V(3).Infof("create: %s", key)
	if err := filer_pb.CreateEntry(context.Background(), client, request); err != nil {
		glog.V(0).Infof("create entry %s: %v", key, err)
		return fmt.Errorf("create entry %s: %w", key, err)
	}

	return nil
}

func (fs *FilerSink) UpdateEntry(key string, oldEntry *filer_pb.Entry, newParentPath string, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (foundExistingEntry bool, err error) {
	foundExistingEntry, err = fs.updateEntry(key, newParentPath, "", oldEntry, newEntry, deleteIncludeChunks, signatures)
	if errors.Is(err, errKeepsOwn) {
		return true, fs.CreateEntry(key, newEntry, signatures)
	}
	return foundExistingEntry, err
}

// updateEntry updates the entry at key, writing it into parentPath. movingTo is
// the path a rename is about to move it to, where the source holds newEntry
// already; it is empty for an in-place update.
func (fs *FilerSink) updateEntry(key, parentPath, movingTo string, oldEntry, newEntry *filer_pb.Entry, deleteIncludeChunks bool, signatures []int32) (foundExistingEntry bool, err error) {
	defer fs.lockLink(newEntry)()

	dir, name := util.FullPath(key).DirAndName()

	// read existing entry
	var existingEntry *filer_pb.Entry
	err = util.RetryOnError("lookup "+key, func(err error) bool { return !isEntryNotFound(err) }, func() error {
		return fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

			request := &filer_pb.LookupDirectoryEntryRequest{
				Directory: dir,
				Name:      name,
			}

			glog.V(4).Infof("lookup entry: %v", request)
			resp, err := filer_pb.LookupEntry(context.Background(), client, request)
			if err != nil {
				glog.V(0).Infof("lookup %s: %v", key, err)
				return err
			}

			existingEntry = resp.Entry

			return nil
		})
	})

	if err != nil {
		// Only a real not-found lets the caller delete and recreate the key; any
		// other lookup error must be retried, or a transient failure would wipe
		// a directory with everything under it.
		return !isEntryNotFound(err), fmt.Errorf("lookup %s: %w", key, err)
	}

	glog.V(4).Infof("entry %s: old %q new %q existing %q", key, oldEntry.GetName(), newEntry.GetName(), existingEntry.GetName())

	// A file that becomes a folder is updated once the filer has made it one.
	if !otherKind(oldEntry, newEntry) && (otherKind(existingEntry, oldEntry) || !sameWrite(existingEntry, oldEntry)) {
		var kept bool
		if err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
			kept, err = fs.keepsOwn(client, key, existingEntry, newEntry)
			return err
		}); err != nil {
			return true, err
		}
		if kept {
			return true, errKeepsOwn
		}
	}
	if movingTo != "" {
		reused, err := fs.oldNameReused(key, existingEntry, newEntry)
		if err != nil {
			return true, err
		}
		if reused {
			return true, errKeepsOwn
		}
	}

	// the supersession checks below must look up where the incoming entry lives
	// now, which for a rename is the new path, not the old key.
	writtenKey := updatedEntryKey(key, parentPath, newEntry)
	targetKey := writtenKey
	if movingTo != "" {
		writtenKey, targetKey = key, movingTo
	}

	choose := func(existing *filer_pb.Entry) (updateAction, error) {
		action := chooseUpdateAction(existing, oldEntry, newEntry)
		if action != updateSkip || movingTo == "" {
			return action, nil
		}
		return fs.chooseMoveAction(context.Background(), existing, newEntry)
	}
	action, err := choose(existingEntry)
	if err != nil {
		return true, fmt.Errorf("inspect %s: %w", key, err)
	}
	if movingTo == "" && action != updateSkip && isUntouchedFolder(existingEntry) && getEntryMtimeNs(existingEntry) > getEntryMtimeNs(newEntry) {
		// The newer folder can be a synced one and the event an old one: only the source tells.
		current, gone, err := fs.catchUpSource(targetKey, newEntry)
		if err != nil {
			return true, fmt.Errorf("look up %s on the source: %w", targetKey, err)
		}
		if gone || !current.GetIsDirectory() {
			glog.V(1).Infof("skip stale folder %s, the source no longer has it", targetKey)
			return true, nil
		}
		newEntry = current
	}
	// An entry newer than the renamed file is replaced only as inspected: a write
	// made on the target since fails the update, and the retried event decides again.
	// That holds for the linked file such an entry becomes too, whatever its mtime,
	// and for a folder that is updated because nobody has changed it.
	renamedMtimeNs := getEntryMtimeNs(newEntry)
	var condition *filer_pb.WriteCondition
	asInspected := func(existing *filer_pb.Entry) *filer_pb.WriteCondition {
		if movingTo == "" && !isUntouchedFolder(existing) || movingTo != "" && condition == nil && getEntryMtimeNs(existing) <= renamedMtimeNs {
			return nil
		}
		return &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{
			{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: proto.Clone(existing).(*filer_pb.Entry)},
		}}
	}
	condition = asInspected(existingEntry)
	isLive, isNewer := false, action == updateSkip
	// The name became another file, whatever the mtime of the one it leaves.
	unlinked := len(newEntry.HardLinkId) == 0 && len(oldEntry.GetHardLinkId()) > 0 && fs.sameLink(existingEntry, oldEntry)
	if unlinked {
		action = updateRepair
	}
	nameReused := false
	if action != updateSkip {
		var live *filer_pb.Entry
		var movedOn bool
		if live, movedOn, nameReused = fs.sourceVersion(targetKey, newEntry); movedOn {
			if live == nil {
				glog.Warningf("skip stale entry %s, source superseded before replicate", targetKey)
				return true, nil
			}
			glog.Warningf("entry %s superseded before replicate; syncing live version", targetKey)
			if len(newEntry.HardLinkId) == 0 {
				defer fs.lockLink(live)()
			}
			newEntry, isLive = live, true
			// The live snapshot is the source's current state, not a replay:
			// a newer destination mtime does not make it stale, and the
			// replayed oldEntry predates it, so an incremental diff could
			// resolve manifests the overwrite already vacuumed. Repair from
			// the snapshot unless the destination already holds it.
			action = updateRepair
			if fs.holdsContent(existingEntry, live) {
				action = updateSkip
			}
		}
	} else if len(newEntry.HardLinkId) > 0 && !fs.sameLink(existingEntry, newEntry) {
		_, _, nameReused = fs.sourceVersion(targetKey, newEntry)
	}

	linkId, linkCount := existingEntry.HardLinkId, existingEntry.HardLinkCounter
	sameFile := existingEntry
	relink := !fs.sameLink(existingEntry, newEntry)
	if relink && len(newEntry.HardLinkId)+len(oldEntry.GetHardLinkId()) == 0 {
		keep, err := fs.keepsLink(targetKey, existingEntry)
		if err != nil {
			return true, fmt.Errorf("look up %s on the source: %w", targetKey, err)
		}
		relink = !keep
	}
	if relink {
		stale := func(existing *filer_pb.Entry) bool {
			return !isLive && !unlinked && chooseUpdateAction(existing, oldEntry, newEntry) == updateSkip
		}
		var linked *filer_pb.Entry
		if linkId = fs.targetLinkId(newEntry.HardLinkId); len(linkId) > 0 {
			err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
				if isNewer && !isLive {
					// the target has put another file here, unless the linked one is not there yet
					if linked, err = linkedFile(client, util.FullPath(targetKey), linkId); err != nil {
						return err
					}
					nameReused = nameReused || linked != nil || bytes.Equal(oldEntry.GetHardLinkId(), newEntry.HardLinkId)
				}
				if nameReused {
					return fs.writeLinkedFile(client, targetKey, oldEntry, newEntry, signatures, func(linked *filer_pb.Entry) bool {
						return stale(linked) || fs.holdsContent(linked, newEntry)
					})
				}
				if linked, err = fs.linkName(client, writtenKey, existingEntry, linkId, signatures, condition); err != nil || linked == nil || asInspected(linked) == nil {
					return err
				}
				// as the filer stored it, to tell a later write from
				resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
				if err != nil {
					return fmt.Errorf("lookup %s: %w", writtenKey, err)
				}
				linked = resp.Entry
				return nil
			})
			if nameReused {
				return true, err
			}
			if isLinkRefused(err) {
				glog.Warningf("replicate %s as a file of its own: %v", targetKey, err)
				linkId = nil
			} else if err != nil {
				return true, err
			}
		}
		switch {
		case linked != nil:
			linkedAction, err := choose(linked)
			if err != nil {
				return true, fmt.Errorf("inspect %s: %w", key, err)
			}
			if linkedAction == updateSkip && (!isLive || movingTo != "") && !unlinked || fs.holdsContent(linked, newEntry) {
				return true, nil
			}
			var kept bool
			if err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) (err error) {
				kept, err = fs.keepsLinked(client, targetKey, linked, oldEntry, newEntry)
				return err
			}); kept || err != nil {
				return true, err
			}
			action = updateRepair
			if linkedAction == updateNormal && stale(linked) {
				action = updateNormal // a move found all the chunks in it
			}
			existingEntry, sameFile, linkCount = linked, linked, linked.HardLinkCounter
			condition = asInspected(linked)
		case len(linkId) == 0 && len(existingEntry.HardLinkId) == 0:
			// refused: it stays the file it is
		case isNewer && !isLive && !unlinked:
			return true, nil
		default:
			// the other names of the file at key keep the chunks it has
			sameFile, linkCount, action = nil, 0, updateRepair
			if len(linkId) > 0 {
				linkCount = 1
			}
		}
	}
	attributes := fs.targetAttributes(writtenKey, sameFile, newEntry)

	if before, now := fs.dataTtlSec(oldEntry), fs.dataTtlSec(newEntry); action == updateNormal && before > 0 && (now <= 0 || now > before) {
		action = updateRepair // the chunks that are there go before the file does now
	}

	var deletedChunks, newChunks []*filer_pb.FileChunk
	if action == updateNormal {
		// source-side chunks resolve via source filer; sink volume IDs may collide.
		deletedChunks, newChunks, err = fs.compareChunks(util_http.WithHttpClient(context.Background(), fs.filerSource.HttpClient()), fs.filerSource.LookupFileId, fs.filerSource.FilerJwt(), oldEntry, newEntry)
		if errors.Is(err, util_http.ErrNotFound) || errors.Is(err, errOldManifestVolumeNotFound) || err != nil && !isTransientResolveError(err) {
			// The incoming entry can be copied without resolving old manifests
			// that are only needed to compute the diff.
			glog.Warningf("%s: a manifest to compare with cannot be read on the source: %v", key, err)
			action = updateRepair
		} else if err != nil {
			return true, fmt.Errorf("replicate %s compare chunks error: %w", key, err)
		}
	}

	copiedFrom := time.Now()
	switch action {
	case updateSkip:
		// a newer, complete version already landed (out-of-order); leave it
		glog.V(2).Infof("late updates %s", key)
		return true, nil
	case updateRepair:
		glog.Warningf("repair %s: destination diverged from source (dst %d chunks, src %d chunks); re-replicating full source content",
			key, len(existingEntry.GetChunks()), len(newEntry.GetChunks()))
		replicatedChunks, err := fs.replicateChunks(context.Background(), newEntry.GetChunks(), targetKey, newEntry, "")
		if err != nil {
			if errors.Is(err, errChunkSizeMismatch) {
				return true, fs.onCorruptChunk(targetKey, newEntry, err)
			}
			return true, fs.onReplicateChunkError(targetKey, newEntry, err)
		}
		existingEntry.Extended = fs.expireWithData(attributes, newEntry.Extended, existingEntry, nil, replicatedChunks, copiedFrom)
		existingEntry.Chunks = replicatedChunks
		existingEntry.Attributes = attributes
		existingEntry.WormEnforcedAtTsNs = max(existingEntry.WormEnforcedAtTsNs, newEntry.GetWormEnforcedAtTsNs())
		existingEntry.HardLinkId = linkId
		existingEntry.HardLinkCounter = linkCount
		existingEntry.Content = newEntry.Content
		existingEntry.RemoteEntry = newEntry.RemoteEntry
	default:
		// delete the chunks that are deleted from the source
		if deleteIncludeChunks {
			// remove the deleted chunks. Actual data deletion happens in filer UpdateEntry FindUnusedFileChunks
			existingEntry.Chunks = filer.DoMinusChunksBySourceFileId(existingEntry.GetChunks(), deletedChunks)
		}

		// A create that was superseded, or a replayed event, may have brought
		// some of the new chunks already.
		newChunks = filer.DoMinusChunksBySourceFileId(newChunks, existingEntry.GetChunks())

		// replicate the chunks that are new in the source
		replicatedChunks, err := fs.replicateChunks(context.Background(), newChunks, targetKey, newEntry, "")
		if err != nil {
			if errors.Is(err, errChunkSizeMismatch) {
				return true, fs.onCorruptChunk(targetKey, newEntry, err)
			}
			return true, fs.onReplicateChunkError(targetKey, newEntry, err)
		}
		takeSourceChunkSizes(existingEntry.GetChunks(), newEntry.GetChunks())
		existingEntry.Extended = fs.expireWithData(attributes, newEntry.Extended, existingEntry, existingEntry.GetChunks(), replicatedChunks, copiedFrom)
		existingEntry.Chunks = append(existingEntry.GetChunks(), replicatedChunks...)
		existingEntry.Attributes = attributes
		existingEntry.WormEnforcedAtTsNs = max(existingEntry.WormEnforcedAtTsNs, newEntry.GetWormEnforcedAtTsNs())
		existingEntry.HardLinkId = linkId
		existingEntry.HardLinkCounter = linkCount
		existingEntry.Content = newEntry.Content
		existingEntry.RemoteEntry = newEntry.RemoteEntry
	}

	// save updated meta data
	return true, fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.UpdateEntryRequest{
			Directory:          parentPath,
			Entry:              existingEntry,
			IsFromOtherCluster: true,
			Signatures:         signatures,
			Condition:          condition,
		}

		if _, err := client.UpdateEntry(context.Background(), request); err != nil {
			return fmt.Errorf("update existingEntry %s: %w", key, err)
		}

		return nil
	})

}

var errOldManifestVolumeNotFound = errors.New("old manifest volume not found")

func (fs *FilerSink) compareChunks(ctx context.Context, lookupFileIdFn wdclient.LookupFileIdFunctionType, filerJwtFn security.FilerJwtProvider, oldEntry, newEntry *filer_pb.Entry) (deletedChunks, newChunks []*filer_pb.FileChunk, err error) {
	// A failed resolution returns no manifests, so a volume it located before
	// the failure ends its wait here.
	lookup := func(ctx context.Context, fileId string) ([]string, error) {
		urls, err := lookupFileIdFn(ctx, fileId)
		if err == nil {
			fs.missingVolumes.Delete(filer.VolumeId(fileId))
		}
		return urls, err
	}
	resolve := func(entry *filer_pb.Entry) (data, manifests []*filer_pb.FileChunk, err error) {
		data, manifests, err = filer.ResolveChunkManifestWithFilerJwt(ctx, lookup, filerJwtFn, entry.GetChunks(), 0, math.MaxInt64, nil, false)
		for _, manifest := range manifests {
			fs.sourceServed(manifest.GetFileIdString())
		}
		return
	}
	aData, aMeta, aErr := resolve(oldEntry)
	if aErr != nil && !errors.Is(aErr, source.ErrVolumeNotFound) {
		return nil, nil, aErr
	}
	bData, bMeta, bErr := resolve(newEntry)
	if bErr != nil {
		return nil, nil, bErr
	}
	if aErr != nil {
		// Only the old entry needs the missing volume. The two can share a
		// manifest, so this is known only once the incoming one is resolved.
		return nil, nil, fmt.Errorf("%w: %w", errOldManifestVolumeNotFound, aErr)
	}

	deletedChunks = append(deletedChunks, filer.DoMinusChunks(aData, bData)...)
	deletedChunks = append(deletedChunks, filer.DoMinusChunks(aMeta, bMeta)...)

	// The destination mirrors the entry's own chunk list. What leaves the list
	// goes, a chunk now inside a manifest included, and only what comes into it
	// is copied: a manifest with all it holds, and after a truncate through a
	// manifest the chunks it held.
	delisted := filer.DoMinusChunks(oldEntry.GetChunks(), newEntry.GetChunks())
	deletedChunks = append(deletedChunks, filer.DoMinusChunks(delisted, deletedChunks)...)
	newChunks = filer.DoMinusChunks(newEntry.GetChunks(), oldEntry.GetChunks())

	return
}

// takeSourceChunkSizes gives the destination's copies the sizes the source's
// chunks have now. A truncate shortens a chunk and keeps its file id, so the
// diff by file id does not see it, and the cut bytes stayed in the copy.
// In two-way sync the destination may hold the original the source chunk was
// copied from, so both ids are matched, as DoMinusChunksBySourceFileId does.
func takeSourceChunkSizes(existing, sourceChunks []*filer_pb.FileChunk) {
	sizes := make(map[string]uint64, 2*len(sourceChunks))
	for _, chunk := range sourceChunks {
		for _, id := range []string{chunk.GetFileIdString(), chunk.GetSourceFileIdString()} {
			if id != "" {
				sizes[filer.ChunkIdentity(id)] = chunk.Size
			}
		}
	}
	for _, chunk := range existing {
		for _, id := range []string{chunk.GetSourceFileIdString(), chunk.GetFileIdString()} {
			if size, found := sizes[filer.ChunkIdentity(id)]; id != "" && found {
				chunk.Size = size
				break
			}
		}
	}
}

// getEntryMtimeNs returns the mtime at full nanosecond precision so versions
// rewritten within the same second can be ordered. int64 ns is safe until ~2262.
func getEntryMtimeNs(entry *filer_pb.Entry) int64 {
	if entry == nil || entry.Attributes == nil {
		return 0
	}
	return entry.Attributes.Mtime*int64(1e9) + int64(entry.Attributes.MtimeNs)
}

// EntryMtimeNs exposes getEntryMtimeNs for filer.backup's supersession check.
func EntryMtimeNs(entry *filer_pb.Entry) int64 {
	return getEntryMtimeNs(entry)
}

// onCorruptChunk handles a permanent chunk size-mismatch (fetched source bytes
// disagree with source metadata). If the source already holds a newer version the
// event is a stale replay whose chunk was overwritten and GC'd — skip it (lossless:
// meta events are full snapshots, so a later event re-carries the current chunks).
// Otherwise the live version is corrupt, so return the error and halt loudly.
func (fs *FilerSink) onCorruptChunk(key string, entry *filer_pb.Entry, err error) error {
	if fs.sourceMovedOn(key, entry) {
		glog.Warningf("skip stale entry %s with superseded corrupt chunk: %v", key, err)
		return nil
	}
	glog.Errorf("refuse to replicate entry with corrupt chunk %s: %v", key, err)
	return err
}

// onReplicateChunkError handles a non-size-mismatch replicateChunks failure.
// Skip (return nil) when the live source has moved past this version — deleted
// or strictly-newer mtime — so a later event carries the current content and the
// skip is lossless, or when the source has lost the chunk for good: it can never
// serve those bytes to anyone, and holding the offset for it only stops every
// later event from ever being checkpointed. Otherwise propagate so the offset
// stays put and the event is retried; returning nil would silently drop the file.
func (fs *FilerSink) onReplicateChunkError(key string, entry *filer_pb.Entry, err error) error {
	if fs.sourceMovedOn(key, entry) {
		glog.Warningf("skip stale entry %s, source superseded during replicate: %v", key, err)
		return nil
	}
	// A confirmed missing-chunk answer — every direct replica answered 404, or a
	// filer-proxied 404 without X-Volume-Not-Local, which names only the needle —
	// needs no liveness probe. An ambiguous proxied 404 (marked not-local) or a
	// missing volume could be an outage, so it still must pass the probe.
	confirmed404 := errors.Is(err, source.ErrChunkNotFound) ||
		(errors.Is(err, util_http.ErrNotFound) && fs.filerSource != nil && !fs.filerSource.ProxyByFiler())
	if errors.Is(err, errSourceChunkMissing) && (confirmed404 || fs.sourceStillServesChunks()) {
		glog.Errorf("skip %s: the source cluster cannot produce its data, so it stays unreplicated: %v", key, err)
		return nil
	}
	return fmt.Errorf("replicate entry chunks %s: %w", key, err)
}

// sourceVersion returns the source's live entry for targetPath and whether it
// moved past the replayed version: gone (live == nil), strictly newer, or
// rewritten so it no longer references the same chunks — the last is invisible
// to the mtime check, and holds whatever mtime the rewrite was stamped with,
// since timestamp-preserving writers make a newer version read older. A failed
// lookup proves nothing, and neither does a live entry committed before the
// replayed version: the lookup lags the event, as when a peer filer's event
// reaches subscribers before the local store applies it. nameReused: see sourceFile.
func (fs *FilerSink) sourceVersion(targetPath string, entry *filer_pb.Entry) (live *filer_pb.Entry, movedOn, nameReused bool) {
	sourcePath, ok := fs.targetPathToSourcePath(targetPath)
	if !ok {
		return nil, false, nameReused
	}
	live, nameReused, lookupErr := fs.sourceFile(sourcePath, entry)
	if lookupErr == nil && live != nil && committedBefore(live, entry) {
		return nil, false, false
	}
	if live, movedOn = movedPast(sourcePath, live, lookupErr, entry); nameReused || live != nil && isOtherFile(live, entry) {
		// a newer version comes with its own event, if under a name that is synced.
		// Another file does too, and a rename still to come would move it with the name.
		live = nil
	}
	return live, movedOn, nameReused
}

// movedPast is sourceVersion's decision on the source's answer.
func movedPast(sourcePath util.FullPath, live *filer_pb.Entry, lookupErr error, entry *filer_pb.Entry) (*filer_pb.Entry, bool) {
	if lookupErr == nil && live != nil && committedBefore(live, entry) {
		return nil, false
	}
	if sourceSupersedes(sourcePath, live, lookupErr, getEntryMtimeNs(entry)) {
		return live, true
	}
	if lookupErr != nil || live == nil {
		return nil, false
	}
	liveIds := chunkFileIds(live.GetChunks())
	replayedIds := chunkFileIds(entry.GetChunks())
	if len(liveIds) != len(replayedIds) {
		return live, true
	}
	for id := range replayedIds {
		if !liveIds[id] {
			return live, true
		}
	}
	return nil, false
}

// catchUpSource returns the source version a metadata update writes: the
// replayed entry, or the source's live entry when that is later. filer.sync
// replays events after a restart or from -a.fromTsMs, and an older event's
// tags, version pointer or chunk file ids would roll the destination back.
// Besides the moves sourceVersion sees, a live entry that the source
// committed after the replayed one is later: a metadata change keeps the
// mtime and the chunks. gone reports that the source no longer holds it. A
// failed lookup proves nothing about the source's version and is returned.
func (fs *FilerSink) catchUpSource(targetPath string, replayed *filer_pb.Entry) (current *filer_pb.Entry, gone bool, err error) {
	sourcePath, ok := fs.targetPathToSourcePath(targetPath)
	if !ok {
		return replayed, false, nil
	}
	live, lookupErr := fs.sourceEntry(sourcePath)
	if lookupErr != nil && !isEntryNotFound(lookupErr) {
		return nil, false, lookupErr
	}
	if lookupErr == nil && live != nil && committedBefore(replayed, live) {
		return live, false, nil
	}
	if live, movedOn := movedPast(sourcePath, live, lookupErr, replayed); movedOn {
		return live, live == nil, nil
	}
	return replayed, false, nil
}

// committedBefore reports whether the source committed live before replayed.
// Both stamps come from the source's meta log, so they order versions that
// mtime cannot; an unstamped live entry predates a stamped replay.
func committedBefore(live, replayed *filer_pb.Entry) bool {
	return replayed.GetCommitTsNs() > 0 && live.GetCommitTsNs() < replayed.GetCommitTsNs()
}

// sourceMovedOn reports whether the live source entry moved past the replayed
// version: gone, strictly newer, or rewritten in place so it no longer
// references the same chunks — the last is invisible to the mtime check.
func (fs *FilerSink) sourceMovedOn(targetPath string, entry *filer_pb.Entry) bool {
	_, movedOn, _ := fs.sourceVersion(targetPath, entry)
	return movedOn
}

// updateAction decides how UpdateEntry reconciles an incoming source version with
// the destination's current entry.
type updateAction int

const (
	// updateNormal applies the source diff: destination at or behind the source.
	updateNormal updateAction = iota
	// updateSkip leaves the destination untouched: a newer complete version already landed.
	updateSkip
	// updateRepair re-replicates full source over a destination strictly shorter than
	// the source despite a newer mtime — a truncated copy from a failed replication.
	updateRepair
)

// updatedEntryKey returns the sink path the incoming entry lands at: for a rename
// newParentPath/newEntry.Name, else key's parent + name. Supersession must use this,
// not the pre-rename key, which would look deleted on the source and skip a live event.
func updatedEntryKey(key, newParentPath string, newEntry *filer_pb.Entry) string {
	targetDir := newParentPath
	if targetDir == "" {
		targetDir, _ = util.FullPath(key).DirAndName()
	}
	return string(util.NewFullPath(targetDir, newEntry.Name))
}

func chooseUpdateAction(existing, oldEntry, incoming *filer_pb.Entry) updateAction {
	exNs, inNs := getEntryMtimeNs(existing), getEntryMtimeNs(incoming)
	if exNs > inNs && !holdsReplayedPredecessor(existing, oldEntry) && !isUntouchedFolder(existing) {
		// Destination is strictly newer: incoming is a stale/out-of-order replay of
		// an older source version, so never roll the destination back to it — even
		// when the newer destination is smaller (a legitimate truncate). A newer copy
		// that is itself incomplete is reconciled by -initialSnapshot, not by an
		// older event.
		return updateSkip
	}
	// Destination at or behind incoming. updateNormal applies the incremental
	// oldEntry->incoming diff, valid only when the destination already holds
	// oldEntry's chunks. A cheap, allocation-free positional identity match proves
	// that for the common (in-sync) path; only when it fails — divergence, chunk
	// reordering, or an out-of-band destination — do we run the precise O(n log n)
	// checks.
	if existing != nil && oldEntry != nil && !destinationMatchesReference(existing, oldEntry) {
		// Truncated/gapped: the destination does not cover every byte range oldEntry
		// holds. Range containment (not a scalar byte count, attr FileSize, or ETag)
		// catches it for any destination, and is safe at equal mtime since a complete
		// destination always covers oldEntry.
		if !coversReference(existing, oldEntry) {
			return updateRepair
		}
		// Stale superseded chunk at full coverage: a chunk this backup wrote whose
		// source oldEntry no longer references. Restricted to backup-written chunks
		// (out-of-band rsync/direct chunks are ignored) AND to a strictly-older
		// destination — at equal mtime same-second versions cannot be ordered, so
		// defer rather than risk a rollback (reliable ordering is a separate fix).
		if exNs < inNs && hasStaleBackupChunk(existing, oldEntry) {
			return updateRepair
		}
		// The destination filer may have folded copies into a manifest of its
		// own, which no diff can take them out of. Where the file got shorter,
		// now or in a deferred event, their bytes would still be read. At equal
		// mtime the destination may hold a local write instead, so defer as above.
		if exNs < inNs && holdsOwnManifest(existing) &&
			(filer.FileSize(existing) > filer.FileSize(incoming) || filer.FileSize(existing) > filer.FileSize(oldEntry)) {
			return updateRepair
		}
	}
	return updateNormal
}

// isUntouchedFolder reports whether entry is a folder as it was made. The filer
// makes the missing parents of an entry with the current time, so what the source
// set on such a folder, even later, can be older. A chmod or chown moves the ctime.
// They can be entered by all: one that cannot was made by hand, with that mode.
// And they hold no data, which a diff against the source would leave in place.
func isUntouchedFolder(entry *filer_pb.Entry) bool {
	attr := entry.GetAttributes()
	ctime, ctimeNs := filer.CtimeOf(attr) // the creation time has no nanoseconds
	if len(entry.GetChunks())+len(entry.GetContent()) > 0 {
		return false
	}
	return entry.GetIsDirectory() && attr.GetFileMode()&0o111 == 0o111 && len(entry.GetExtended()) == 0 && attr.GetMtime() == attr.GetCrtime() && ctime == attr.GetCrtime() && ctimeNs == attr.GetMtimeNs()
}

// holdsOwnManifest reports a manifest the destination made itself: a copy of a
// source manifest names it in SourceFileId.
func holdsOwnManifest(entry *filer_pb.Entry) bool {
	for _, chunk := range entry.GetChunks() {
		if chunk.IsChunkManifest && chunk.SourceFileId == "" {
			return true
		}
	}
	return false
}

// holdsReplayedPredecessor reports whether the destination is exactly the source
// version the incoming event was derived from (its oldEntry): same mtime, same
// size, and the same chunks (or the same inline content). Then the event is the
// direct successor of what the destination holds, not an out-of-order replay,
// even when it moves mtime backwards. A mount writes one rewrite as several
// events — truncate and resize stamped with the current time, then the data
// stamped with the time the client asked for — and cp -p, rsync -t, robocopy
// and Samba ask for the source file's older time. Skipping that last event on
// mtime alone leaves the destination with the right size and no chunks, or with
// the previous bytes. A destination that moved on by itself (a newer local write
// on the other side of a two-way sync) does not match oldEntry and is still kept.
func holdsReplayedPredecessor(existing, oldEntry *filer_pb.Entry) bool {
	if existing == nil || oldEntry == nil {
		return false
	}
	if getEntryMtimeNs(existing) != getEntryMtimeNs(oldEntry) {
		return false
	}
	if existing.GetAttributes().GetFileSize() != oldEntry.GetAttributes().GetFileSize() {
		return false
	}
	return destinationMatchesReference(existing, oldEntry)
}

// oldNameReused reports whether existing, at key on the target, is not what the
// source moved away from there but what it has put there since, as a log that is
// rotated. An event that is replayed after a restart finds that on the target. What
// is in a moved folder comes with events of its own.
func (fs *FilerSink) oldNameReused(key string, existing, moved *filer_pb.Entry) (bool, error) {
	sourcePath, ok := fs.targetPathToSourcePath(key)
	if !ok || !existing.IsDirectory && getEntryMtimeNs(existing) <= getEntryMtimeNs(moved) {
		return false, nil
	}
	if !existing.IsDirectory {
		chunks, isFolded := existing.GetChunks(), holdsOwnManifest(existing)
		if isFolded && !holdsChunkOf(chunks, moved) && !writtenSince(existing, moved) {
			unfolded, err := fs.unfoldOwnManifests(context.Background(), existing)
			if err == nil {
				chunks, isFolded = unfolded, false
			} else if !errors.Is(err, errTargetManifestLost) {
				return false, fmt.Errorf("inspect %s: %w", key, err)
			}
		}
		if holdsChunkOf(chunks, moved) {
			return false, nil // the moved file, maybe not all of it yet
		}
		// The target keeps the creation time of a file that is written over, so the
		// moved file can have another one there. Empty files all look the same, and a
		// manifest that the target made does not show what is in it.
		attr, movedAttr := existing.GetAttributes(), moved.GetAttributes()
		sameContent := destinationMatchesReference(existing, moved) &&
			attr.GetSymlinkTarget() == movedAttr.GetSymlinkTarget() && (attr.GetFileMode()^movedAttr.GetFileMode())&uint32(os.ModeType) == 0
		sameCrtime := attr.GetCrtime() == movedAttr.GetCrtime()
		if sameContent && sameCrtime {
			return false, nil
		}
		if !sameContent && !sameCrtime && !isFolded {
			return true, nil
		}
	}
	live, err := fs.sourceEntry(sourcePath)
	if isEntryNotFound(err) {
		return false, nil
	}
	if err != nil {
		return false, fmt.Errorf("look up %s on the source: %w", key, err)
	}
	return isOtherFile(live, moved), nil
}

// holdsChunkOf reports whether one of chunks was copied from one of moved, or
// the other way round in a two-way sync.
func holdsChunkOf(chunks []*filer_pb.FileChunk, moved *filer_pb.Entry) bool {
	return len(filer.DoMinusChunksBySourceFileId(chunks, moved.GetChunks())) < len(chunks)
}

// isOtherFile reports whether two entries of the source are not one file or folder:
// a write and a rename keep the inode number.
func isOtherFile(a, b *filer_pb.Entry) bool {
	attrA, attrB := a.GetAttributes(), b.GetAttributes()
	if attrA.GetInode() != 0 && attrB.GetInode() != 0 {
		return attrA.GetInode() != attrB.GetInode()
	}
	return attrA.GetCrtime() != attrB.GetCrtime()
}

// chooseMoveAction decides about an entry a rename is about to move although its
// mtime is newer than the renamed file's. A mount publishes a file it is still
// writing, stamped with the current time, and rsync -a sets the source file's
// older mtime on the temporary name before it renames it. Updates of a name that
// is gone from the source are skipped, so the destination can still hold the
// unfinished file, and no later event brings the rest.
//
// Setting mtime back moves ctime forward, so an mtime up to the incoming ctime is
// from before the source's last change. That change can be a mere chmod, so a
// write made on the destination itself is kept even then: it left a chunk
// without SourceFileId, or inline content.
func (fs *FilerSink) chooseMoveAction(ctx context.Context, existing, incoming *filer_pb.Entry) (updateAction, error) {
	if existing.IsDirectory || writtenSince(existing, incoming) {
		return updateSkip, nil
	}
	if len(existing.GetContent()) > 0 || len(existing.GetChunks()) == 0 && (existing.RemoteEntry != nil || existing.GetAttributes().GetSymlinkTarget() != "") {
		return updateSkip, nil
	}

	chunks, err := fs.unfoldOwnManifests(ctx, existing)
	if errors.Is(err, errTargetManifestLost) {
		// a retry would hold up the sync for ever
		glog.Warningf("%s: moved as it is: %v", existing.Name, err)
		return updateSkip, nil
	}
	if err != nil {
		return updateSkip, err
	}

	type sourceRange struct {
		fileId string
		offset int64
		size   uint64
	}
	held, want := make(map[sourceRange]bool), make(map[sourceRange]bool)
	for _, chunk := range chunks {
		sourceFileId := chunk.GetSourceFileIdString()
		if sourceFileId == "" {
			return updateSkip, nil
		}
		held[sourceRange{filer.ChunkIdentity(sourceFileId), chunk.Offset, chunk.Size}] = true
	}
	for _, chunk := range incoming.GetChunks() {
		want[sourceRange{filer.ChunkIdentity(chunk.GetFileIdString()), chunk.Offset, chunk.Size}] = true
	}
	if maps.Equal(held, want) {
		return updateNormal, nil // only the attributes are behind
	}
	return updateRepair, nil
}

// writtenSince reports whether existing was written after the source's last change of incoming.
func writtenSince(existing, incoming *filer_pb.Entry) bool {
	attr := incoming.GetAttributes()
	return getEntryMtimeNs(existing) > attr.GetCtime()*int64(time.Second)+int64(attr.GetCtimeNs())
}

// unfoldOwnManifests returns the chunks of existing. The destination filer folds long
// chunk lists into manifests of its own, which show only inside what they are copies of.
func (fs *FilerSink) unfoldOwnManifests(ctx context.Context, existing *filer_pb.Entry) (chunks []*filer_pb.FileChunk, err error) {
	var ownManifests []*filer_pb.FileChunk
	for _, chunk := range existing.GetChunks() {
		if chunk.IsChunkManifest && chunk.GetSourceFileIdString() == "" {
			ownManifests = append(ownManifests, chunk)
		} else {
			chunks = append(chunks, chunk)
		}
	}
	for _, manifest := range ownManifests {
		folded, err := fs.resolveOwnManifest(ctx, manifest)
		if err != nil {
			return nil, err
		}
		chunks = append(chunks, folded...)
	}
	return chunks, nil
}

// errTargetManifestLost reports a manifest the target could not produce for as
// long as a missing source chunk is waited for.
var errTargetManifestLost = errors.New("target manifest lost")

// resolveOwnManifest returns the chunks in a manifest the target made itself. One
// that is missing is waited for here: a volume server that restarts and a proxy
// that asked a stale replica look the same, and a failed event can come back on a
// new sink that knows nothing of the wait.
func (fs *FilerSink) resolveOwnManifest(ctx context.Context, manifest *filer_pb.FileChunk) (chunks []*filer_pb.FileChunk, err error) {
	ctx = util_http.WithHttpClient(ctx, fs.httpClient)
	// the source can have a volume of the same id
	gate := fs.newMissingSourceChunkGate("target:" + manifest.GetFileIdString())
	err = util.RetryUntil("resolve target manifest "+manifest.GetFileIdString(), func() (err error) {
		locate := filer.LookupFn(fs)
		lookup := func(ctx context.Context, fileId string) ([]string, error) {
			urls, err := locate(ctx, fileId)
			if err != nil && source.IsVolumeNotFoundAnswer(err, filer.VolumeId(fileId)) {
				return nil, fmt.Errorf("%w: %w", source.ErrVolumeNotFound, err)
			}
			if err == nil && fs.writeChunkByFiler {
				urls = []string{util_http.ProxyChunkUrl(fs.address, fileId)}
			}
			return urls, err
		}
		chunks, _, err = filer.ResolveChunkManifestWithFilerJwt(ctx, lookup, fs.jwtForFiler, []*filer_pb.FileChunk{manifest}, 0, math.MaxInt64, nil, true)
		if errors.Is(err, util_http.ErrNotFound) && !fs.writeChunkByFiler {
			err = fmt.Errorf("%w: %w", source.ErrChunkNotFound, err) // by every replica
		}
		return err
	}, func(err error) bool {
		return isSourceChunkMissing(err) && !gate.isPermanent(err)
	})
	if gate.gaveUp {
		return nil, fmt.Errorf("%w: %w", errTargetManifestLost, err)
	}
	fs.missingVolumes.Delete(gate.volumeId)
	fs.missingNeedles.Delete(gate.fileId)
	fs.confirmedMissingNeedles.Delete(gate.fileId)
	return chunks, err
}

// destinationHoldsContent reports whether the destination already holds exactly
// the resolved entry for a CreateEntryLatest write, where a newer destination
// mtime proves nothing: the resolved version may be older than the copy it
// replaces. Skip only when the writable metadata already matches and the content
// is identical — chunk provenance, or an equal ETag over full byte coverage.
func destinationHoldsContent(existing, reference *filer_pb.Entry) bool {
	if existing == nil {
		return false
	}
	// A skip keeps the destination's stored metadata, so identical bytes are not
	// enough: the resolved version's writable attributes and extended entries
	// must already match what the write would install, or a stale tag/version id
	// survives under equal content.
	if !sameWritableMetadata(existing, reference) {
		return false
	}
	if destinationMatchesReference(existing, reference) {
		return true
	}
	return sameInlineContent(existing, reference) &&
		coversReference(existing, reference) &&
		filer.ETag(existing) == filer.ETag(reference)
}

// sameWritableMetadata reports whether the destination already stores the metadata
// the resolved write would install. Inode and creation time are filer-assigned or
// preserved across rewrites — comparing them would re-replicate forever on fields
// a write can never change — so only the writable fields decide.
func sameWritableMetadata(existing, reference *filer_pb.Entry) bool {
	exAttr, refAttr := normalizedAttributes(existing.GetAttributes()), normalizedAttributes(reference.GetAttributes())
	if exAttr != nil && refAttr.GetTtlSec() == 0 {
		// a TTL-less write inherits the destination's storage-rule TTL, so the
		// stored value is one a rewrite reproduces, not one it would change
		exAttr.TtlSec = 0
	}
	if !proto.Equal(exAttr, refAttr) {
		return false
	}
	ex, ref := existing.GetExtended(), reference.GetExtended()
	if len(ex) != len(ref) {
		return false
	}
	for k, v := range ex {
		refValue, found := ref[k]
		if !found || !bytes.Equal(v, refValue) {
			return false
		}
	}
	return true
}

// normalizedAttributes masks the fields the destination filer assigns or preserves
// on write and applies the store's zero-value defaults (access/change time fall
// back to mtime), so the comparison covers only fields a rewrite controls.
func normalizedAttributes(attr *filer_pb.FuseAttributes) *filer_pb.FuseAttributes {
	if attr == nil {
		return nil
	}
	a := proto.Clone(attr).(*filer_pb.FuseAttributes)
	a.Inode = 0
	a.Crtime = 0
	a.CrtimeNs = 0
	if a.Atime == 0 && a.AtimeNs == 0 {
		a.Atime, a.AtimeNs = a.Mtime, a.MtimeNs
	}
	a.Ctime, a.CtimeNs = filer.CtimeOf(a)
	return a
}

// destinationSatisfiesSource reports whether an existing destination entry already
// satisfies the incoming source entry, so CreateEntry can skip the write. Coverage
// is checked first: a chunk-truncated destination (covering fewer bytes than the
// source) must be re-replicated even when its attr.Md5-backed ETag still matches
// the source, so ETag equality must never bypass the coverage check. A destination
// that is at least as complete is skippable when it has identical content (ETag) or
// is a newer-or-equal version.
func destinationSatisfiesSource(existing, incoming *filer_pb.Entry) bool {
	if existing == nil {
		return false
	}
	exNs, inNs := getEntryMtimeNs(existing), getEntryMtimeNs(incoming)
	if exNs > inNs {
		return true // destination strictly newer: incoming is older → keep destination
	}
	if !destinationMatchesReference(existing, incoming) {
		if !sameInlineContent(existing, incoming) {
			return false // equal chunk lists hide nothing: the inline bytes differ
		}
		if !coversReference(existing, incoming) {
			return false // missing a byte range the source covers (truncated/gapped)
		}
		if exNs < inNs && hasStaleBackupChunk(existing, incoming) {
			return false // a provably-older destination holds a superseded backup chunk
		}
	}
	if filer.FileSize(existing) == filer.FileSize(incoming) && filer.ETag(existing) == filer.ETag(incoming) {
		return true // identical content; a truncate alone leaves the chunk ETags as they were
	}
	return exNs >= inNs // equal mtime → keep (deferred); strictly older → re-replicate
}

// destinationMatchesReference is a cheap, allocation-free sufficient check that the
// destination already holds exactly the reference's chunks: equal count and, in
// order, each destination chunk was replicated from the corresponding reference
// chunk (SourceFileId == reference FileId) at the same byte range (Offset/Size).
// True ⇒ full coverage and no stale chunk, so updateNormal/skip is safe and the
// O(n log n) range and identity checks can be skipped — the common in-sync path.
// False is never a false positive: a reordered, diverged, or out-of-band
// (rsync/direct) destination just falls back to the precise checks.
func destinationMatchesReference(existing, reference *filer_pb.Entry) bool {
	ex, ref := existing.GetChunks(), reference.GetChunks()
	if len(ex) != len(ref) {
		return false
	}
	for i := range ref {
		if ex[i].SourceFileId == "" || ex[i].SourceFileId != ref[i].GetFileIdString() {
			return false
		}
		// Require the same byte range too. replicateOneChunk copies the source
		// chunk's Offset/Size verbatim, so SourceFileId identity already implies an
		// identical range today; verifying it here keeps this fast path sound even
		// if replication ever re-chunks (split/coalesce), instead of silently
		// depending on that invariant from another file.
		if ex[i].Offset != ref[i].Offset || ex[i].Size != ref[i].Size {
			return false
		}
	}
	// Identical chunk lists say nothing about content stored outside them:
	// a chunk-less entry keeps its bytes in Content, a remote-only entry in the
	// object RemoteEntry points at. Both must compare equal to claim a match.
	return sameInlineContent(existing, reference)
}

// sameInlineContent reports whether two entries carry the same out-of-chunk
// content — inline bytes, or the same remote object — so a destination can be
// trusted to hold the reference's bytes when the chunk comparison is done.
func sameInlineContent(a, b *filer_pb.Entry) bool {
	ra, rb := a.GetRemoteEntry(), b.GetRemoteEntry()
	if (ra == nil) != (rb == nil) {
		return false
	}
	if ra != nil && (ra.StorageName != rb.StorageName ||
		ra.RemoteETag != rb.RemoteETag ||
		ra.RemoteMtime != rb.RemoteMtime ||
		ra.RemoteSize != rb.RemoteSize) {
		return false
	}
	return bytes.Equal(a.GetContent(), b.GetContent())
}

// catchUpMetadata answers a CreateEntry for a path the destination already
// holds. That write never deletes, so the copy can outlive the source entry,
// and the source's later in-place changes reach the copy only this way: an
// object's retention or legal hold, its tags, a .versions directory's latest
// version pointer, or a chunk the source stored again under a new file id.
//
// holdsContent reports that the destination holds the incoming content, chunk
// for chunk, and is not the newer version. updated is then the destination
// entry with its own chunks, a copy among them naming the incoming chunk as
// its source, and with the incoming metadata; nil when the destination stores
// all of that already. The object lock is the exception: the copy keeps the
// stronger lock of the two (keepStrongerObjectLock), and its WORM stamp is
// never cleared or moved back.
func catchUpMetadata(existing, incoming *filer_pb.Entry, sinkTtlSec int32, now time.Time) (updated *filer_pb.Entry, holdsContent bool) {
	if existing == nil || existing.IsDirectory != incoming.IsDirectory {
		return nil, false
	}
	// a newer destination is not rolled back, as in destinationSatisfiesSource
	if getEntryMtimeNs(existing) > getEntryMtimeNs(incoming) {
		return nil, false
	}
	chunks, rebound, ok := copiedChunks(existing.GetChunks(), incoming.GetChunks())
	if !ok || !sameInlineContent(existing, incoming) {
		return nil, false
	}
	// reads of a copy whose remote rename is pending follow the marker until
	// the remote copy lands: it takes only a stronger lock meanwhile
	if _, pending := existing.GetExtended()[filer.ExtRemoteRenameSourceKey]; pending {
		return keepStrongerLockOnly(existing, incoming, now), true
	}

	updated = proto.Clone(existing).(*filer_pb.Entry)
	updated.Chunks = chunks
	if incoming.Attributes != nil {
		updated.Attributes = proto.Clone(incoming.Attributes).(*filer_pb.FuseAttributes)
		// the TTL counts from the copy's creation, which the update keeps, so the
		// source's TTL could expire the copy at once: the copy keeps its own
		updated.Attributes.TtlSec = existing.GetAttributes().GetTtlSec()
	}
	updated.Extended = keepStrongerObjectLock(incoming.GetExtended(), existing.GetExtended(), now)
	// The mark says that the TTL counts from the last change. When only the
	// destination has this TTL, the data there goes by it: the mark stays, and the
	// TTL ends when it did.
	_, isS3Expiry := existing.GetExtended()[s3_constants.SeaweedFSExpiresS3]
	_, isS3ExpiryOnSource := incoming.GetExtended()[s3_constants.SeaweedFSExpiresS3]
	if ttlSec := existing.GetAttributes().GetTtlSec(); isS3Expiry && incoming.Attributes != nil {
		if isS3ExpiryOnSource && sinkTtlSec <= 0 {
			updated.Attributes.TtlSec = incoming.Attributes.TtlSec // the data stays until the name goes
		} else if ttlSec > 0 && (!isS3ExpiryOnSource || ttlSec != incoming.Attributes.TtlSec) {
			if updated.Extended == nil {
				updated.Extended = make(map[string][]byte)
			}
			updated.Extended[s3_constants.SeaweedFSExpiresS3] = []byte("true")
			updated.Attributes.TtlSec = int32(max(int64(ttlSec)+existing.Attributes.Mtime-incoming.Attributes.Mtime, 1))
		}
	}
	// the lock-required mark guards the destination's own writers: a catch-up neither drops nor adds it
	if mark, found := existing.GetExtended()[filer_pb.ExtLockRequiredKey]; found {
		if updated.Extended == nil {
			updated.Extended = make(map[string][]byte)
		}
		updated.Extended[filer_pb.ExtLockRequiredKey] = mark
	} else {
		delete(updated.Extended, filer_pb.ExtLockRequiredKey)
	}
	// a source's remote rename marker names a key of the source's mount, not one this copy reads
	delete(updated.Extended, filer.ExtRemoteRenameSourceKey)
	updated.WormEnforcedAtTsNs = max(existing.GetWormEnforcedAtTsNs(), incoming.GetWormEnforcedAtTsNs())

	if !rebound && updated.WormEnforcedAtTsNs == existing.GetWormEnforcedAtTsNs() && sameWritableMetadata(existing, updated) {
		return nil, true
	}
	return updated, true
}

// copiedChunks reports whether the destination's chunks hold the incoming
// entry's content, in the same order and at the same ranges. A destination
// chunk holds an incoming chunk when it names that chunk as its source, when
// both store the same bytes the same way (the source wrote them again under a
// new file id, as a restore from another copy does), or when the incoming
// chunk names it as its source (two-way sync). A copy matched by its bytes is
// returned naming the incoming chunk as its source, and rebound reports that.
// A chunk the destination did not copy, with no source, is never given one.
func copiedChunks(existing, incoming []*filer_pb.FileChunk) (chunks []*filer_pb.FileChunk, rebound, ok bool) {
	if len(existing) != len(incoming) {
		return nil, false, false
	}
	chunks = make([]*filer_pb.FileChunk, len(existing))
	for i, in := range incoming {
		ex := existing[i]
		if ex.Offset != in.Offset || ex.Size != in.Size || ex.IsChunkManifest != in.IsChunkManifest {
			return nil, false, false
		}
		chunks[i] = ex
		inId, exSource := in.GetFileIdString(), ex.GetSourceFileIdString()
		switch {
		case exSource != "" && filer.ChunkIdentity(exSource) == filer.ChunkIdentity(inId):
		case sameStoredBytes(ex, in):
			if exSource != "" {
				chunks[i] = proto.Clone(ex).(*filer_pb.FileChunk)
				chunks[i].SourceFileId, chunks[i].SourceFid = inId, nil
				rebound = true
			}
		case in.GetSourceFileIdString() != "" && filer.ChunkIdentity(in.GetSourceFileIdString()) == filer.ChunkIdentity(ex.GetFileIdString()):
		default:
			return nil, false, false
		}
		// overlapping chunks are read in ModifiedTsNs order
		if chunks[i].ModifiedTsNs != in.ModifiedTsNs {
			if chunks[i] == ex {
				chunks[i] = proto.Clone(ex).(*filer_pb.FileChunk)
			}
			chunks[i].ModifiedTsNs = in.ModifiedTsNs
			rebound = true
		}
	}
	return chunks, rebound, true
}

// sameStoredBytes reports whether two chunks hold the same bytes, stored the
// same way: both have the same ETag, compression and encryption.
func sameStoredBytes(a, b *filer_pb.FileChunk) bool {
	return a.ETag != "" && a.ETag == b.ETag &&
		a.IsCompressed == b.IsCompressed &&
		bytes.Equal(a.CipherKey, b.CipherKey) &&
		a.SseType == b.SseType &&
		bytes.Equal(a.SseMetadata, b.SseMetadata)
}

// keepStrongerObjectLock returns the source's extended attributes with the
// destination's object lock kept wherever it protects more. A copy that
// outlives the source's deletes is protected by its own lock alone, so an
// update from the source may extend that lock but never weaken it.
//
// A retention is a valid mode, COMPLIANCE or GOVERNANCE, with a readable
// retain-until date. A date without a valid mode protects nothing, so it never
// joins the other side's mode. When both sides hold a retention, each key is
// decided on its own: the later date, and the stronger mode while the
// destination's retention runs. So COMPLIANCE until day 7 on the copy and
// GOVERNANCE until day 8 on the source give COMPLIANCE until day 8: the
// smallest lock that weakens neither. When the source holds no retention, the
// destination keeps its own mode and date. A legal hold that is on stays on,
// and no lock attribute of the destination is removed. Every other attribute
// is the source's.
func keepStrongerObjectLock(source, destination map[string][]byte, now time.Time) map[string][]byte {
	const modeKey, untilKey = s3_constants.ExtObjectLockModeKey, s3_constants.ExtRetentionUntilDateKey
	merged := make(map[string][]byte, len(source))
	for k, v := range source {
		merged[k] = v
	}
	if string(destination[s3_constants.ExtLegalHoldKey]) == s3_constants.LegalHoldOn {
		merged[s3_constants.ExtLegalHoldKey] = destination[s3_constants.ExtLegalHoldKey]
	}
	sourceUntil, sourceRetains := objectRetention(source)
	destinationUntil, destinationRetains := objectRetention(destination)
	_, destinationHasMode := destination[modeKey]
	_, destinationHasUntil := destination[untilKey]
	switch {
	case sourceRetains && destinationRetains:
		if destinationUntil > sourceUntil {
			merged[untilKey] = destination[untilKey]
		}
		// an expired COMPLIANCE retention on either side must not turn a later GOVERNANCE one into COMPLIANCE
		sourceRuns, destinationRuns := time.Unix(sourceUntil, 0).After(now), time.Unix(destinationUntil, 0).After(now)
		if destinationRuns && (!sourceRuns || lockModeRank(destination[modeKey]) > lockModeRank(source[modeKey])) {
			merged[modeKey] = destination[modeKey]
		}
	case destinationRetains || (!sourceRetains && (destinationHasMode || destinationHasUntil)):
		// the source holds no retention that could stand in for the destination's
		for _, k := range []string{modeKey, untilKey} {
			if v, found := destination[k]; found {
				merged[k] = v
			} else {
				delete(merged, k)
			}
		}
	}
	if len(merged) == 0 {
		return nil
	}
	return merged
}

// keepStrongerLockOnly returns the destination entry with the stronger object
// lock of the two (keepStrongerObjectLock) and the later WORM stamp, and with
// nothing else of incoming; nil when the destination holds that already. It
// serves an event whose entry the source has deleted or changed since: the
// event's lock still counts, but its other metadata may be older than the
// destination's.
func keepStrongerLockOnly(existing, incoming *filer_pb.Entry, now time.Time) *filer_pb.Entry {
	updated := proto.Clone(existing).(*filer_pb.Entry)
	lock := keepStrongerObjectLock(incoming.GetExtended(), existing.GetExtended(), now)
	for _, k := range []string{s3_constants.ExtObjectLockModeKey, s3_constants.ExtRetentionUntilDateKey, s3_constants.ExtLegalHoldKey} {
		if v, found := lock[k]; found {
			if updated.Extended == nil {
				updated.Extended = make(map[string][]byte)
			}
			updated.Extended[k] = v
		} else {
			delete(updated.Extended, k)
		}
	}
	updated.WormEnforcedAtTsNs = max(existing.GetWormEnforcedAtTsNs(), incoming.GetWormEnforcedAtTsNs())
	if updated.WormEnforcedAtTsNs == existing.GetWormEnforcedAtTsNs() && sameWritableMetadata(existing, updated) {
		return nil
	}
	return updated
}

// sameObjectVersion reports whether two entries hold the same S3 object
// version: the same Seaweed-X-Amz-Version-Id. Every write of an unversioned
// key, or of the null version, replaces the object, so those match nothing.
func sameObjectVersion(a, b *filer_pb.Entry) bool {
	versionA := a.GetExtended()[s3_constants.ExtVersionIdKey]
	return len(versionA) > 0 && string(versionA) != "null" && bytes.Equal(versionA, b.GetExtended()[s3_constants.ExtVersionIdKey])
}

// lockModeRank orders the retention modes by the protection they give; a
// value that is neither mode gives none.
func lockModeRank(mode []byte) int {
	switch string(mode) {
	case s3_constants.RetentionModeCompliance:
		return 2
	case s3_constants.RetentionModeGovernance:
		return 1
	}
	return 0
}

// objectRetention returns the retain-until date of an object's extended
// attributes, in unix seconds as the S3 API stores it, and whether they hold
// a retention: a valid mode with a readable date.
func objectRetention(extended map[string][]byte) (until int64, retains bool) {
	value, found := extended[s3_constants.ExtRetentionUntilDateKey]
	if !found || lockModeRank(extended[s3_constants.ExtObjectLockModeKey]) == 0 {
		return 0, false
	}
	until, err := strconv.ParseInt(string(value), 10, 64)
	return until, err == nil
}

// hasStaleBackupChunk reports whether existing holds a chunk that this backup
// wrote (SourceFileId set) whose source chunk `reference` no longer references.
// That means an overwrite/deletion event was missed: the destination still carries
// the superseded source chunk's bytes even though total coverage looks full, so the
// incremental diff cannot fix it. Chunks without SourceFileId (seeded out-of-band,
// e.g. rsync or a direct write) are ignored, so such destinations keep their normal
// path and are never re-copied on this signal.
func hasStaleBackupChunk(existing, reference *filer_pb.Entry) bool {
	if existing == nil || reference == nil {
		return false
	}
	refFids := make(map[string]bool, len(reference.GetChunks()))
	for _, c := range reference.GetChunks() {
		refFids[filer.ChunkIdentity(c.GetFileIdString())] = true
	}
	for _, c := range existing.GetChunks() {
		if c.SourceFileId == "" {
			continue // not backup-written → do not judge staleness
		}
		if !refFids[filer.ChunkIdentity(c.SourceFileId)] {
			return true
		}
	}
	return false
}

// mergedIntervals returns the entry's chunk byte ranges, sorted and merged
// (overlapping or touching ranges combined). Chunk manifests are counted by their
// own offset/size span, which already covers the range they wrap, so no manifest
// resolution is needed.
func mergedIntervals(entry *filer_pb.Entry) [][2]int64 {
	if entry == nil {
		return nil
	}
	chunks := entry.GetChunks()
	if len(chunks) == 0 {
		return nil
	}
	ivs := make([][2]int64, 0, len(chunks))
	for _, c := range chunks {
		ivs = append(ivs, [2]int64{int64(c.Offset), int64(c.Offset) + int64(c.Size)})
	}
	sort.Slice(ivs, func(i, j int) bool { return ivs[i][0] < ivs[j][0] })
	merged := make([][2]int64, 0, len(ivs))
	for _, iv := range ivs {
		if n := len(merged); n > 0 && iv[0] <= merged[n-1][1] {
			if iv[1] > merged[n-1][1] {
				merged[n-1][1] = iv[1]
			}
			continue
		}
		merged = append(merged, iv)
	}
	return merged
}

// coversReference reports whether existing's chunks cover every byte range that
// reference's chunks cover. Equal total coverage is not sufficient proof — extra
// chunks at other offsets can hide a missing range — so containment is verified
// range by range against the merged interval sets.
func coversReference(existing, reference *filer_pb.Entry) bool {
	ex := mergedIntervals(existing)
	i := 0
	for _, r := range mergedIntervals(reference) {
		lo, hi := r[0], r[1]
		for lo < hi {
			for i < len(ex) && ex[i][1] <= lo {
				i++
			}
			if i >= len(ex) || ex[i][0] > lo {
				return false // a byte in reference is not covered by existing
			}
			lo = ex[i][1]
		}
	}
	return true
}
