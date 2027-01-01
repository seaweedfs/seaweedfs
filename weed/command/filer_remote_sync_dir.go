package command

import (
	"bytes"
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"reflect"
	"runtime/debug"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/replication/source"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// Which side holds an entry's content, and the two processors that keep the
// remote in step with it.
//
// An entry with local data (chunks or inline content) is authoritative: the
// update uploads it. A chunkless entry stamped with a RemoteEntry is
// remote-only: its content is the remote object its stamp describes, so the
// chunkless entry is never uploaded, since it would write zero bytes over
// the only copy, and the object goes only while the stamp still describes it
// (remote_storage.StillCurrent). While the entry carries a
// filer.ExtRemoteRenameSourceKey marker the content is the object at the
// renamed-from path, until the rename's copy or upload restamps the entry
// and clears it. A dropped local copy (remote.uncache, eviction,
// remote.meta.sync) keeps the remote object's size; a size that moved off
// the stamp (a truncate) is new content and uploads.
//
// processUpdateEvent serves filer remote.sync over one mounted directory;
// makeBucketedEventProcessor in filer_remote_gateway_buckets.go serves filer
// remote.gateway over the bucketed space. They implement the same protocol
// and must change together: a guard added to one and not the other is how
// the zero-byte re-upload on remote.uncache happened.

// mountWatch lets a -allMounts supervisor end a follow: when stop closes, the
// follow ends after its admitted jobs drain. A nil watch is the -dir process,
// which exits (unmounted) or dies (moved) where the mount ends, as it always
// has; under a watch the follow returns errMountGone there instead, and the
// supervisor starts a successor, from the saved offset, while the directory
// is still mounted.
type mountWatch struct {
	stop <-chan struct{}
}

func followUpdatesAndUploadToRemote(option *RemoteSyncOptions, filerSource *source.FilerSource, mountedDir string) error {
	return followMountedDir(option, filerSource, mountedDir, nil)
}

// followMountedDir writes one mounted directory back.
func followMountedDir(option *RemoteSyncOptions, filerSource *source.FilerSource, mountedDir string, watch *mountWatch) error {

	// The offset as stored now, read once and before the mount table: it is
	// both where this follow starts (without a resume position) and the
	// value its offsetGuard may replace. Read after the table, a
	// remote.unmount completing in between (its mapping write, its purge,
	// then its offset) would start a follow that saw the directory mounted
	// past the unmount's table, into its purge.
	storedOffsetNs, err := remote_storage.GetSyncOffset(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), mountedDir, option.filerTokenSource)
	if err != nil {
		return fmt.Errorf("read sync offset of %s: %w", mountedDir, err)
	}

	// read filer remote storage mount mappings
	_, mountKey, remoteStorageMountLocation, remoteStorage, detectErr := filer.DetectMountInfo(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), mountedDir, option.filerTokenSource)
	if err := option.resumeFor(mountedDir, mountKey, remoteStorageMountLocation, detectErr, storedOffsetNs); err != nil {
		return err
	}
	dirLoc := dirRemoteLocation(mountKey, mountedDir, remoteStorageMountLocation)
	guard := &offsetGuard{dir: mountedDir, last: storedOffsetNs,
		read: func() (int64, error) {
			return remote_storage.GetSyncOffset(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), mountedDir, option.filerTokenSource)
		},
		write: func(ts int64) error {
			return remote_storage.SetSyncOffset(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), mountedDir, ts, option.filerTokenSource)
		},
	}

	eachEntryFunc, err := option.makeEventProcessor(remoteStorage, mountedDir, dirLoc, filerSource)
	if err != nil {
		return err
	}

	lastOffsetTs, err := collectLastSyncOffsetFrom(option, mountedDir, *option.timeAgo, option.resumeTsNs, storedOffsetNs)
	if err != nil {
		return err
	}
	lastOffsetTs, err = startAfterMountOffset(lastOffsetTs, mountKey, mountedDir, *option.timeAgo, option.resumeTsNs, func() (int64, error) {
		return remote_storage.GetSyncOffset(option.grpcDialOption, pb.ServerAddress(*option.filerAddress), mountKey, option.filerTokenSource)
	})
	if err != nil {
		return err
	}
	processor := newWriteBackProcessor(eachEntryFunc, lastOffsetTs.UnixNano())

	// Only the stream goroutine reads or writes mountEnded.
	var mountEnded bool
	mountGone := make(chan struct{})
	onMountEnd := func(*remote_pb.RemoteStorageLocation) {
		mountEnded = true
		close(mountGone)
	}
	if watch == nil {
		onMountEnd = exitProcessAtMountEnd(processor, mountedDir, remoteStorageMountLocation)
	}
	followDone := make(chan struct{})
	defer close(followDone)

	var lastLogTsNs = time.Now().UnixNano()
	processEventFnWithOffset := pb.AddOffsetFunc(admitUntilMountEnds(processor, mountedDir, mountKey, remoteStorageMountLocation, onMountEnd), 3*time.Second, func(counter int64, lastTsNs int64) error {
		if mountEnded {
			// the offset remote.unmount sets after its purge must stay
			return nil
		}
		offsetTsNs := processor.processedTsWatermark.Load()
		if offsetTsNs == 0 {
			return nil
		}
		// use processor.processedTsWatermark instead of the lastTsNs from the most recent job
		now := time.Now().UnixNano()
		glog.V(0).Infof("remote sync %s progressed to %v %0.2f/sec", mountedDir, time.Unix(0, offsetTsNs), float64(counter)/(float64(now-lastLogTsNs)/1e9))
		lastLogTsNs = now
		return guard.save(resumeTsNsFor(processor))
	})

	option.clientEpoch++

	prefix := mountedDir
	if !strings.HasSuffix(prefix, "/") {
		prefix = prefix + "/"
	}

	var stop <-chan struct{}
	if watch != nil {
		stop = watch.stop
	}
	metadataFollowOption := &pb.MetadataFollowOption{
		ClientName:             "filer.remote.sync",
		ClientId:               option.clientId,
		ClientEpoch:            option.clientEpoch,
		SelfSignature:          0,
		PathPrefix:             prefix,
		AdditionalPathPrefixes: []string{filer.DirectoryEtcRemote},
		DirectoriesToWatch:     nil,
		StartTsNs:              lastOffsetTs.UnixNano(),
		StopTsNs:               0,
		EventErrorType:         pb.RetryForeverOnError,
		FilerTokenSource:       option.filerTokenSource,
		GetResumeTsNs: func() int64 {
			return resumeTsNsFor(processor)
		},
		Resubscribe: anyClosed(followDone, processor.ResubscribeCh(), stop, mountGone),
	}

	followErr := pb.FollowMetadata(pb.ServerAddress(*option.filerAddress), option.grpcDialOption, metadataFollowOption, processEventFnWithOffset)
	// however the follow ended, its admitted jobs finish before the caller
	// starts another for the directory: a replayed event must not race a
	// job still running for the same path
	drainLogged(processor, mountedDir)
	if mountEnded {
		// No offset is saved past the end, and no resume position is kept:
		// remote.unmount sets the offset after its purge, and a remount sets
		// its own; a position saved here, behind them, would make the next
		// write-back replay the unmount and stop there again.
		option.clearResume()
		return errMountGone
	}
	resumeTsNs := saveResumeOffsetWith(guard.save, mountedDir, processor)
	if guard.moved {
		// someone else set the offset (remote.unmount after its purge, a
		// mount after its mapping write): the next attempt starts from theirs
		option.clearResume()
	} else {
		option.resumeTsNs, option.resumeLoc, option.resumeStoredNs = resumeTsNs, dirLoc, guard.last
	}
	if isClosed(stop) {
		return errFollowStopped
	}
	return followErr
}

// dirRemoteLocation is where dir, at or below the mount at mountKey, lives
// on the remote.
func dirRemoteLocation(mountKey, dir string, mountLocation *remote_pb.RemoteStorageLocation) *remote_pb.RemoteStorageLocation {
	if strings.TrimSuffix(dir, "/") == strings.TrimSuffix(mountKey, "/") {
		return mountLocation
	}
	location := filer.MapFullPathToRemoteStorageLocation(util.FullPath(mountKey), mountLocation, util.FullPath(dir))
	location.MountedAtNs = mountLocation.MountedAtNs
	return location
}

// startAfterMountOffset keeps a write-back of a directory below the mount at
// mountKey from starting before the offset saved for the mount itself.
// remote.unmount saves that one after its purge and leaves the offsets of
// directories below the mount alone, so resuming from the directory's own
// offset after a remount would replay the unmount and stop there on every
// start. Whatever it skips was purged, or was synced by a write-back of the
// whole mount.
func startAfterMountOffset(start time.Time, mountKey, dir string, timeAgo time.Duration, resumeTsNs int64, readMountOffset func() (int64, error)) (time.Time, error) {
	if timeAgo != 0 || resumeTsNs > 0 || strings.TrimSuffix(dir, "/") == strings.TrimSuffix(mountKey, "/") {
		return start, nil
	}
	mountOffsetTsNs, err := readMountOffset()
	if err != nil {
		return time.Time{}, fmt.Errorf("read the sync offset of %s: %w", mountKey, err)
	}
	if mountOffsetTs := time.Unix(0, mountOffsetTsNs); mountOffsetTsNs > 0 && mountOffsetTs.After(start) {
		glog.V(0).Infof("resume %s from the offset of its mount %s: %v", dir, mountKey, mountOffsetTs)
		return mountOffsetTs, nil
	}
	return start, nil
}

// saveResumeOffset records where the next subscription resumes once this one
// ends. The periodic checkpoint only runs as events arrive, and the retry
// recomputes -timeAgo from now, so a failure before the first checkpoint
// would otherwise start the retry after the event it failed on. The offset is
// returned for the retry in this process, which must not depend on the write.
func saveResumeOffset(grpcDialOption grpc.DialOption, filerAddress pb.ServerAddress, dir string, processor *MetadataProcessor, tokenSource ...security.FilerTokenSource) int64 {
	return saveResumeOffsetWith(func(ts int64) error {
		return remote_storage.SetSyncOffset(grpcDialOption, filerAddress, dir, ts, tokenSource...)
	}, dir, processor)
}

// saveResumeOffsetWith is saveResumeOffset through save: a mounted
// directory's write-back saves through its offsetGuard.
func saveResumeOffsetWith(save func(ts int64) error, dir string, processor *MetadataProcessor) int64 {
	offsetTsNs := resumeTsNsFor(processor)
	if offsetTsNs <= 0 {
		return 0
	}
	if err := save(offsetTsNs); err != nil {
		glog.Errorf("save the sync offset of %s: %v", dir, err)
	}
	return offsetTsNs
}

// admitUntilMountEnds judges each mount-table version before the next event
// is admitted. remote.unmount purges the directory right after writing the
// table, and a purge delete admitted under a directory no longer mounted
// deletes the remote objects. At the end nothing more is admitted and onEnd
// is called with the new location (nil for an unmount); the caller saves no
// offset after it, keeping the one remote.unmount writes after its purge.
func admitUntilMountEnds(processor *MetadataProcessor, mountedDir, mountKey string, mountLocation *remote_pb.RemoteStorageLocation, onEnd func(moved *remote_pb.RemoteStorageLocation)) pb.ProcessMetadataFunc {
	ended := false
	return func(resp *filer_pb.SubscribeMetadataResponse) error {
		if ended {
			return nil
		}
		end, moved, err := mountTableEnds(mountedDir, mountKey, mountLocation, resp)
		if err != nil {
			return err
		}
		if !end {
			processor.AddSyncJob(resp)
			return nil
		}
		ended = true
		if moved != nil {
			glog.V(0).Infof("%s moved %+v => %+v at %d: its write-back stops", mountedDir, mountLocation, moved, resp.TsNs)
		} else {
			glog.V(0).Infof("%s unmounted at %d: its write-back stops", mountedDir, resp.TsNs)
		}
		onEnd(moved)
		return nil
	}
}

// exitProcessAtMountEnd is the -dir process's end: the admitted jobs drain,
// then it exits (unmounted) or dies (moved).
func exitProcessAtMountEnd(processor *MetadataProcessor, mountedDir string, mountLocation *remote_pb.RemoteStorageLocation) func(*remote_pb.RemoteStorageLocation) {
	return func(moved *remote_pb.RemoteStorageLocation) {
		drainLogged(processor, mountedDir)
		exitAtMountEnd(mountedDir, mountLocation, moved)
	}
}

var exitAtMountEnd = func(mountedDir string, from, to *remote_pb.RemoteStorageLocation) {
	if to != nil {
		glog.Fatalf("Unexpected mount changes %+v => %+v", from, to)
	}
	glog.V(0).Infof("unmounted %s exiting ...", mountedDir)
	os.Exit(0)
}

// resumeFor checks the resume position a previous attempt in this process
// kept against the mount and the stored offset as this attempt finds them.
// A mount that cannot be read keeps it for the next attempt to check. The
// position is dropped when the mount at mountKey maps the directory to
// another remote location than the one it was earned under (a remount
// elsewhere, or by a mount above or below the old one, never resumes from
// the old mount's position), and when the
// stored offset is no longer the one that attempt left, nor the position
// itself (its own save at exit, which can land although the call failed):
// someone else set it, remote.unmount after its purge or a mount after its
// mapping write, and this attempt starts from theirs, as a follow whose
// guard saw the offset move drops the position. Replaying the old position
// across an unmount and remount would upload pre-unmount content after the
// remount's pull.
func (option *RemoteSyncOptions) resumeFor(dir, mountKey string, mountLoc *remote_pb.RemoteStorageLocation, detectErr error, storedNs int64) error {
	if detectErr != nil {
		return fmt.Errorf("read mount info: %w", detectErr)
	}
	if option.resumeTsNs <= 0 {
		return nil
	}
	loc := dirRemoteLocation(mountKey, dir, mountLoc)
	switch {
	case !filer.IsSameRemoteLocation(option.resumeLoc, loc):
		glog.V(0).Infof("%s: mounted at %+v now, not %+v where it stopped: not resuming from %d", dir, loc, option.resumeLoc, option.resumeTsNs)
		option.clearResume()
	case storedNs != option.resumeStoredNs && storedNs != option.resumeTsNs:
		glog.V(0).Infof("%s: its sync offset was moved to %d by someone else since it stopped: starting there, not at %d", dir, storedNs, option.resumeTsNs)
		option.clearResume()
	}
	return nil
}

func (option *RemoteSyncOptions) clearResume() {
	option.resumeTsNs, option.resumeLoc, option.resumeStoredNs = 0, nil, 0
}

// offsetGuard saves a follow's offset only over the value it last saved (or
// found at its start). Someone else moved it otherwise: remote.unmount sets it
// after its purge, a mount sets it after its own mapping write, and a
// write-back still behind in the log that saved its older position over
// those would make its successor replay the unmount, end there, and never
// write the directory back again. Read then write, not atomic: it narrows the
// window to one round trip. Once moved, it saves nothing more.
//
// pending is a value this guard wrote whose write reported an error: it may
// have landed all the same (a timeout after the filer applied it), so read
// back later it is this guard's own, not someone else's move.
type offsetGuard struct {
	dir     string
	last    int64
	pending int64
	moved   bool
	read    func() (int64, error)
	write   func(ts int64) error
}

func (g *offsetGuard) save(ts int64) error {
	if g.moved {
		return nil
	}
	cur, err := g.read()
	if err != nil {
		return err
	}
	if cur != g.last && g.pending != 0 && cur == g.pending {
		g.last = g.pending
	}
	g.pending = 0
	if cur != g.last {
		g.moved = true
		glog.V(0).Infof("%s: its sync offset was moved to %d by someone else; this write-back no longer saves it", g.dir, cur)
		return nil
	}
	if err := g.write(ts); err != nil {
		g.pending = ts
		return err
	}
	g.last = ts
	return nil
}

// errFollowStopped ends a follow its mountWatch stopped; errMountGone one
// whose directory the mount table no longer maps to its location.
var (
	errFollowStopped = errors.New("follow stopped")
	errMountGone     = errors.New("unmounted or moved")
)

// anyClosed closes when any of chans does (nil ones never do), and gives up
// when done closes, so its goroutine never outlives the follow.
func anyClosed(done <-chan struct{}, chans ...<-chan struct{}) <-chan struct{} {
	merged := make(chan struct{})
	cases := []reflect.SelectCase{{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(done)}}
	for _, ch := range chans {
		if ch != nil {
			cases = append(cases, reflect.SelectCase{Dir: reflect.SelectRecv, Chan: reflect.ValueOf(ch)})
		}
	}
	go func() {
		if i, _, _ := reflect.Select(cases); i > 0 {
			close(merged)
		}
	}()
	return merged
}

func isClosed(ch <-chan struct{}) bool {
	if ch == nil {
		return false
	}
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// mountTableEnds reports whether a mount-table event ends the write-back of
// mountedDir, which mountKey mounts at loc: a version in which another mount
// or none covers the directory. moved is the location of the covering mount,
// nil for an unmount. A version in which no mount covers it, replacing one
// in which none did, predates the mount: without a saved offset the follow
// starts at the directory's creation second and replays the table's earlier
// versions. Any earlier mount's unmount still ends it, since its purge
// follows.
func mountTableEnds(mountedDir, mountKey string, loc *remote_pb.RemoteStorageLocation, resp *filer_pb.SubscribeMetadataResponse) (ended bool, moved *remote_pb.RemoteStorageLocation, err error) {
	message := resp.EventNotification
	if isMountTable(filer_pb.MetadataEventTargetDirectory(resp), message.NewEntry) {
		key, newLoc, readErr := mountOf(message.NewEntry, mountedDir)
		if readErr != nil {
			return false, nil, fmt.Errorf("unmarshal mappings: %w", readErr)
		}
		if key == mountKey && filer.IsSameRemoteLocation(newLoc, loc) {
			return false, nil, nil
		}
		moved = newLoc
	} else if !isMountTable(resp.Directory, message.OldEntry) {
		return false, nil, nil
	}
	if moved == nil && !replacedTableCovers(mountedDir, resp) {
		return false, nil, nil
	}
	return true, moved, nil
}

// replacedTableCovers reports whether a mount covered mountedDir in the
// mount table an event replaced. A created table replaced none; a replaced
// version the event does not carry, or that does not unmarshal, counts as
// covering it.
func replacedTableCovers(mountedDir string, resp *filer_pb.SubscribeMetadataResponse) bool {
	oldEntry := resp.EventNotification.OldEntry
	if oldEntry == nil {
		return false
	}
	if !isMountTable(resp.Directory, oldEntry) {
		return true
	}
	_, oldLoc, err := mountOf(oldEntry, mountedDir)
	return err != nil || oldLoc != nil
}

// mountOf resolves the mount covering dir in a mount-table version, as
// DetectMountInfo does in the live table: "" and nil when none does.
func mountOf(table *filer_pb.Entry, dir string) (string, *remote_pb.RemoteStorageLocation, error) {
	mappings, err := filer.UnmarshalRemoteStorageMappings(table.Content)
	if err != nil {
		return "", nil, err
	}
	key, loc, _ := filer.FindMountedRemoteMapping(mappings, dir)
	return key, loc, nil
}

// isMountTable reports whether entry, in dir, is the mount table. A table
// renamed away, deleted, or written anywhere else no longer counts.
func isMountTable(dir string, entry *filer_pb.Entry) bool {
	return entry != nil && dir == filer.DirectoryEtcRemote && entry.Name == filer.REMOTE_STORAGE_MOUNT_FILE
}

func (option *RemoteSyncOptions) makeEventProcessor(remoteStorage *remote_pb.RemoteConf, mountedDir string, remoteStorageMountLocation *remote_pb.RemoteStorageLocation, filerSource *source.FilerSource) (pb.ProcessMetadataFunc, error) {
	client, err := remote_storage.GetRemoteStorage(remoteStorage)
	if err != nil {
		return nil, err
	}

	handleEtcRemoteChanges := func(resp *filer_pb.SubscribeMetadataResponse) error {
		message := resp.EventNotification
		if metadataEventUpdatesDirectory(resp, filer.DirectoryEtcRemote) {
			if message.NewEntry.Name == remoteStorage.Name+filer.REMOTE_STORAGE_CONF_SUFFIX {
				conf := &remote_pb.RemoteConf{}
				if err := proto.Unmarshal(message.NewEntry.Content, conf); err != nil {
					return fmt.Errorf("unmarshal %s/%s: %v", filer.DirectoryEtcRemote, message.NewEntry.Name, err)
				}
				remoteStorage = conf
				if newClient, err := remote_storage.GetRemoteStorage(remoteStorage); err == nil {
					client = newClient
				} else {
					return err
				}
			}
		}

		return nil
	}

	eachEntryFunc := func(resp *filer_pb.SubscribeMetadataResponse) error {
		message := resp.EventNotification
		sourceInEtcRemote, targetInEtcRemote := metadataEventDirectoryMembership(resp, filer.DirectoryEtcRemote)
		if sourceInEtcRemote || targetInEtcRemote {
			return handleEtcRemoteChanges(resp)
		}

		if filer_pb.IsEmpty(resp) {
			return nil
		}
		mustSend := false
		var renameSrc util.FullPath
		if message.OldEntry != nil && message.NewEntry != nil {
			reshaped, inMount := reshapeCrossMountRename(mountedDir, resp)
			if !inMount {
				return nil
			}
			// a create reshaped from a rename into the mount can carry a
			// RemoteEntry earned at the old path: it stamps the old key, so
			// it cannot vouch for this destination
			mustSend = filer_pb.IsCreate(reshaped)
			if mustSend {
				renameSrc = util.NewFullPath(resp.Directory, message.OldEntry.Name)
			}
			resp, message = reshaped, reshaped.EventNotification
		}
		if beforeMount(resp, remoteStorageMountLocation) {
			left, err := leftByMount(filerSource, resp)
			if left == nil || err != nil {
				return err
			}
			resp, message = left, left.EventNotification
		}
		if filer_pb.IsCreate(resp) {
			return processCreateEvent(option, filerSource, *option.storageClass, client, mountedDir, remoteStorageMountLocation, resp, mustSend, renameSrc)
		}
		if filer_pb.IsDelete(resp) {
			return processDeleteEvent(filerSource, client, mountedDir, remoteStorageMountLocation, resp)
		}
		if message.OldEntry != nil && message.NewEntry != nil {
			return processUpdateEvent(option, filerSource, *option.storageClass, client, mountedDir, remoteStorageMountLocation, resp)
		}

		return nil
	}
	return recoverJob(mountedDir, retryKeptVersion(option, eachEntryFunc)), nil
}

// recoverJob turns a panic in one directory's job into that job's error: the
// processor pins the event and resubscribes this directory alone, instead of
// the panic ending the process and, with -allMounts, every directory's
// write-back with it.
func recoverJob(dir string, fn pb.ProcessMetadataFunc) pb.ProcessMetadataFunc {
	return func(resp *filer_pb.SubscribeMetadataResponse) (err error) {
		defer func() {
			if r := recover(); r != nil {
				glog.Errorf("%s: job at %d panicked: %v\n%s", dir, resp.GetTsNs(), r, debug.Stack())
				err = fmt.Errorf("%s: job at %d panicked: %v", dir, resp.GetTsNs(), r)
			}
		}()
		return fn(resp)
	}
}

// drainLogged is processor.Drain, logged every drainWarnEvery while it waits:
// a job hung on a remote call keeps its directory from resubscribing or
// ending, and that must not be silent.
func drainLogged(processor *MetadataProcessor, dir string) {
	done := make(chan struct{})
	go func() {
		ticker := time.NewTicker(drainWarnEvery)
		defer ticker.Stop()
		began := time.Now()
		for {
			select {
			case <-done:
				return
			case <-ticker.C:
				glog.Warningf("%s: still waiting for its admitted jobs after %v; its write-back is held until they finish", dir, time.Since(began).Round(time.Second))
			}
		}
	}()
	processor.Drain()
	close(done)
}

const drainWarnEvery = 5 * time.Minute

// reshapeCrossMountRename maps an update event onto the side of it the mount
// covers. The subscription delivers a rename when either of its paths lies
// under the mounted directory, and only a path under it maps to a remote
// key: toRemoteStorageLocation slices the mount prefix off, which panics on
// a shorter path and names a key in the wrong tree on a longer one. A rename
// into the mount is the creation of the new entry, a rename out of it the
// deletion of the old entry's object, unless that entry is remote-only and
// the object holds its only copy. An update with both paths inside is
// returned as is; one with neither is not the mount's (false).
func reshapeCrossMountRename(mountedDir string, resp *filer_pb.SubscribeMetadataResponse) (*filer_pb.SubscribeMetadataResponse, bool) {
	message := resp.EventNotification
	oldInMount := isUnderMount(mountedDir, resp.Directory, message.OldEntry.Name)
	newInMount := isUnderMount(mountedDir, message.NewParentPath, message.NewEntry.Name)
	switch {
	case oldInMount && newInMount:
		return resp, true
	case newInMount:
		glog.V(0).Infof("rename into mount %s: %s/%s -> %s/%s, creating", mountedDir, resp.Directory, message.OldEntry.Name, message.NewParentPath, message.NewEntry.Name)
		return &filer_pb.SubscribeMetadataResponse{
			Directory:         message.NewParentPath,
			EventNotification: &filer_pb.EventNotification{NewEntry: message.NewEntry, NewParentPath: message.NewParentPath, Signatures: message.Signatures},
			TsNs:              resp.TsNs,
			MutationTsNs:      resp.MutationTsNs,
		}, true
	case oldInMount:
		if isRemoteOnly(message.OldEntry) {
			glog.V(0).Infof("rename out of mount %s: %s/%s -> %s/%s, keeping the remote-only object", mountedDir, resp.Directory, message.OldEntry.Name, message.NewParentPath, message.NewEntry.Name)
			return nil, false
		}
		glog.V(0).Infof("rename out of mount %s: %s/%s -> %s/%s, deleting", mountedDir, resp.Directory, message.OldEntry.Name, message.NewParentPath, message.NewEntry.Name)
		return &filer_pb.SubscribeMetadataResponse{
			Directory:         resp.Directory,
			EventNotification: &filer_pb.EventNotification{OldEntry: message.OldEntry, Signatures: message.Signatures},
			TsNs:              resp.TsNs,
			MutationTsNs:      resp.MutationTsNs,
		}, true
	default:
		return nil, false
	}
}

// beforeMount reports whether resp happened before mount, a location in the
// mount table, was mounted. The time is known of mounts made since remote.mount
// and filer.remote.gateway keep it.
func beforeMount(resp *filer_pb.SubscribeMetadataResponse, mount *remote_pb.RemoteStorageLocation) bool {
	return eventTimeNs(resp) < mount.GetMountedAtNs()
}

// eventTimeNs is when the change of resp was made.
func eventTimeNs(resp *filer_pb.SubscribeMetadataResponse) int64 {
	return cmp.Or(resp.MutationTsNs, resp.TsNs)
}

// leftByMount returns what an event from before the folder was mounted still
// asks for, nil for nothing. The remote had no part in that history, and may
// hold an object under a name that was deleted or renamed in it, so nothing is
// deleted there. A file written then goes up as it is now, if it is still in the
// folder, and of a versioned object only the latest version.
func leftByMount(filerSource filer_pb.FilerClient, resp *filer_pb.SubscribeMetadataResponse) (*filer_pb.SubscribeMetadataResponse, error) {
	message := resp.EventNotification
	uploads := func(entry *filer_pb.Entry) bool { return filer.HasData(entry) || isWholeEmptyFile(entry) }
	if message.NewEntry == nil || !uploads(message.NewEntry) {
		return nil, nil
	}
	dir, name := message.NewParentPath, message.NewEntry.Name
	if isVersionedPath(dir, message.NewEntry) {
		parent, versionsFolder := util.FullPath(dir).DirAndName()
		versions, err := currentEntry(filerSource, parent, versionsFolder)
		if err != nil || string(versions.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]) != name {
			return nil, err
		}
	}
	current, err := currentEntry(filerSource, dir, name)
	if err != nil || current == nil || !uploads(current) {
		return nil, err
	}
	return &filer_pb.SubscribeMetadataResponse{
		Directory:         dir,
		EventNotification: &filer_pb.EventNotification{NewEntry: current, NewParentPath: dir, Signatures: message.Signatures},
		TsNs:              resp.TsNs,
		MutationTsNs:      resp.MutationTsNs,
	}, nil
}

// isUnderMount reports whether dir/name is the mounted directory or lies
// below it; a trailing slash on the mount flag does not change the answer.
func isUnderMount(mountedDir string, dir string, name string) bool {
	mount := strings.TrimSuffix(mountedDir, "/")
	path := string(util.NewFullPath(dir, name))
	return path == mount || strings.HasPrefix(path, mount+"/")
}

// processCreateEvent uploads a created entry to the remote key its path maps
// to. mustSend skips the sync-stamp check: a create reshaped out of a rename
// into the mount inherits a RemoteEntry stamped at the old path's key, which
// says nothing about whether this destination holds the content. renameSrc is
// the path that rename came from, and is empty for a genuine create.
func processCreateEvent(
	filerClient filer_pb.FilerClient,
	filerSource filer_pb.FilerClient,
	storageClass string,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	resp *filer_pb.SubscribeMetadataResponse,
	mustSend bool,
	renameSrc util.FullPath,
) error {
	message := resp.EventNotification
	if isMultipartUploadFile(message.NewParentPath, message.NewEntry.Name) {
		return nil
	}
	if isSystemPath(message.NewParentPath, message.NewEntry.Name) {
		glog.V(2).Infof("skipping create of system path: %s/%s", message.NewParentPath, message.NewEntry.Name)
		return nil
	}
	// Propagate delete markers as deletions on the remote.
	// Delete markers are zero-content version entries, so they
	// would be filtered out by the HasData check below.
	if isDeleteMarker(message.NewEntry) {
		if newParent, newName, ok := rewriteVersionedSourcePath(message.NewParentPath, message.NewEntry); ok {
			dest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(newParent, newName), remoteStorageMountLocation)
			return syncDeleteMarker(client, filerClient, message, dest)
		}
		return nil
	}
	// Without data a create uploads nothing, unless it is a whole empty file. A
	// create reshaped from a rename into the mount (mustSend) writes an empty
	// entry as a zero-byte object; a dropped local copy still skips since the
	// rename already copied its object to the new key. A stamped entry whose
	// size diverged since (a truncate) is not a dropped copy and sends its
	// new content.
	if !filer.HasData(message.NewEntry) && !(mustSend && !isDroppedLocalCopy(message.NewEntry)) && !isWholeEmptyFile(message.NewEntry) {
		return nil
	}
	glog.V(2).Infof("create: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
	if !mustSend && !shouldSendToRemote(message.NewEntry) {
		glog.V(2).Infof("skipping creating: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
		return nil
	}
	// Rewrite internal versioning paths to the original S3 key
	// to prevent double-versioning when central also has versioning enabled
	parentPath, entryName := message.NewParentPath, message.NewEntry.Name
	isRewrittenVersion := false
	if newParent, newName, ok := rewriteVersionedSourcePath(parentPath, message.NewEntry); ok {
		glog.V(0).Infof("rewrite versioned path %s/%s -> %s/%s", parentPath, entryName, newParent, newName)
		parentPath, entryName = newParent, newName
		isRewrittenVersion = true
	}
	dest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(parentPath, entryName), remoteStorageMountLocation)
	if message.NewEntry.IsDirectory {
		glog.V(0).Infof("mkdir  %s", remote_storage.FormatLocation(dest))
		return client.WriteDirectory(dest, remoteWriteEntry(message.NewEntry, storageClass))
	}
	if isRewrittenVersion {
		if locked, err := nullVersionLocked(filerClient, message.NewParentPath); locked || err != nil {
			return err
		}
	}
	remoteEntry, writeErr := retriedWriteFile(client, filerSource, message.NewParentPath, remoteWriteEntry(message.NewEntry, storageClass), dest)
	if errors.Is(writeErr, errSuperseded) {
		glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(dest), writeErr)
		if mustSend {
			return recoverSupersededCreate(filerClient, filerSource, client, mountedDir, remoteStorageMountLocation, message.NewParentPath, message.NewEntry.Name, renameSrc, dest, storageClass)
		}
		return nil
	}
	if errors.Is(writeErr, errNotUploadable) {
		// logged and counted by retriedWriteFile; nothing can upload it
		return nil
	}
	if writeErr != nil {
		return writeErr
	}
	// Skip updateLocalEntry for versioned rewrites: an entry at
	// the logical key (e.g. file.xml) is another version, and
	// stamping the internal v_* entry with a RemoteEntry for
	// the logical key is semantically wrong.
	// Replay is safe because S3 PutObject is idempotent.
	if isRewrittenVersion {
		return nil
	}
	return updateLocalEntry(filerClient, message.NewParentPath, message.NewEntry, remoteEntry, client, dest)
}

// processDeleteEvent removes the remote object an entry mapped to. A remote
// object that is already absent counts as deleted: the entry was never
// uploaded (created and deleted faster than the sync ran, or a replay of an
// event the inline delete already handled), and GCS reports that case as
// ErrRemoteObjectNotFound where S3 and Azure answer an idempotent success.
// Returning the error would pin the sync offset on an event that has nothing
// left to do. A file whose path a remote-only entry has taken since keeps its
// object: a rename copied that entry's content to this key, and it exists
// nowhere else.
func processDeleteEvent(
	filerSource filer_pb.FilerClient,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	resp *filer_pb.SubscribeMetadataResponse,
) error {
	message := resp.EventNotification
	// Skip deletion of internal version files; individual version
	// deletes should not propagate to the remote object
	if isVersionedPath(resp.Directory, message.OldEntry) {
		if newParent, newName, ok := rewriteVersionedSourcePath(resp.Directory, message.OldEntry); ok && releasesVersionLock(message.OldEntry, nil) {
			dest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(newParent, newName), remoteStorageMountLocation)
			return syncKeptDeleteMarker(client, filerSource, resp.Directory, dest)
		}
		glog.V(2).Infof("skipping delete of internal version path: %s/%s", resp.Directory, message.OldEntry.Name)
		return nil
	}
	if isSystemPath(resp.Directory, message.OldEntry.Name) {
		glog.V(2).Infof("skipping delete of system path: %s/%s", resp.Directory, message.OldEntry.Name)
		return nil
	}
	if isMultipartUploadFile(resp.Directory, message.OldEntry.Name) && message.OldEntry.RemoteEntry == nil {
		glog.V(2).Infof("skipping delete of multipart upload: %s/%s", resp.Directory, message.OldEntry.Name)
		return nil
	}
	if filer.IsMetadataOnlyDelete(message.OldEntry) {
		glog.V(2).Infof("skipping remote delete of metadata-only delete: %s/%s", resp.Directory, message.OldEntry.Name)
		return nil
	}
	glog.V(2).Infof("delete: %s/%s ts_ns=%d", resp.Directory, message.GetOldEntry().GetName(), resp.TsNs)
	if !message.OldEntry.IsDirectory || filer.KeepsRemoteFolder(message.OldEntry) {
		return deleteEntryObject(filerSource, client, mountedDir, remoteStorageMountLocation, resp)
	}
	dest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(resp.Directory, message.OldEntry.Name), remoteStorageMountLocation)
	glog.V(0).Infof("rmdir  %s", remote_storage.FormatLocation(dest))
	return client.RemoveDirectory(dest)
}

// deleteEntryObject deletes the remote object at the key of the event's old entry:
// a file, or a directory that was also an object. What is below a directory stays.
func deleteEntryObject(
	filerSource filer_pb.FilerClient,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	resp *filer_pb.SubscribeMetadataResponse,
) error {
	message := resp.EventNotification
	oldPath := util.NewFullPath(resp.Directory, message.OldEntry.Name)
	if string(oldPath) == strings.TrimSuffix(mountedDir, "/") {
		return nil // no key of the remote
	}
	dest := toRemoteStorageLocation(util.FullPath(mountedDir), oldPath, remoteStorageMountLocation)
	// a deleted entry whose rename copy was still pending read its
	// content from the source its marker names, which nothing else
	// releases
	if err := releasePendingSource(filerSource, client, mountedDir, remoteStorageMountLocation, message.OldEntry); err != nil {
		return err
	}
	current, err := currentEntry(filerSource, resp.Directory, message.OldEntry.Name)
	if err != nil {
		return err
	}
	if isRemoteOnly(current) {
		glog.V(0).Infof("keep %s: a remote-only entry has taken its path since", remote_storage.FormatLocation(dest))
		recentUploads.forget(dest)
		return nil
	}
	// The object at the key may have been replaced since the delete: a rename
	// copies another entry's content onto it, a rewrite uploads over it, and a
	// copy can land before its entry is visible. Delete only an object the
	// last upload of this process to the key still describes (recentUploads),
	// or the event's stamp.
	glog.V(0).Infof("delete %s", remote_storage.FormatLocation(dest))
	if err := deleteRemoteFileIfUnchanged(client, dest, recentUploads.deleteStamps(dest, message.OldEntry.GetRemoteEntry())...); err != nil {
		return err
	}
	recentUploads.forget(dest)
	return nil
}

// releasePendingSource deletes the source a pending-rename marker on entry
// names, once nothing needs it. The filer never deletes a marked source: a
// concurrent rename can copy onto that key before its entry is visible. So
// the object goes only while it is still the one entry's stamp describes, and
// no remote-only entry holds its path.
func releasePendingSource(filerSource filer_pb.FilerClient, client remote_storage.RemoteStorageClient, mountedDir string, remoteStorageMountLocation *remote_pb.RemoteStorageLocation, entry *filer_pb.Entry) error {
	src := util.FullPath(entry.GetExtended()[filer.ExtRemoteRenameSourceKey])
	if src == "" || !strings.HasPrefix(string(src), strings.TrimSuffix(mountedDir, "/")+"/") {
		return nil
	}
	srcDest := toRemoteStorageLocation(util.FullPath(mountedDir), src, remoteStorageMountLocation)
	srcDir, srcName := src.DirAndName()
	current, err := currentEntry(filerSource, srcDir, srcName)
	if err != nil {
		return err
	}
	if isRemoteOnly(current) {
		glog.V(0).Infof("keep %s: a remote-only entry holds the pending rename's source", remote_storage.FormatLocation(srcDest))
		return nil
	}
	glog.V(0).Infof("delete %s, the source of a pending rename", remote_storage.FormatLocation(srcDest))
	return deleteRemoteFileIfUnchanged(client, srcDest, entry.GetRemoteEntry())
}

// deleteRemoteFile deletes the object and treats an already-absent object as
// deleted.
func deleteRemoteFile(client remote_storage.RemoteStorageClient, dest *remote_pb.RemoteStorageLocation) error {
	if err := client.DeleteFile(dest); err != nil && !errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return err
	}
	recentUploads.forget(dest)
	return nil
}

// deleteRemoteFileIfUnchanged deletes the object only while it is still one
// of the stamps describes. Backends offering a conditional delete bind the
// check and the delete into one preconditioned request; the rest fall back to
// a guarded stat-then-delete.
func deleteRemoteFileIfUnchanged(client remote_storage.RemoteStorageClient, dest *remote_pb.RemoteStorageLocation, stamps ...*filer_pb.RemoteEntry) error {
	if deleter, ok := client.(remote_storage.RemoteStorageConditionalDeleter); ok {
		for _, stamp := range stamps {
			deleted, err := deleter.DeleteFileIfUnchanged(dest, stamp)
			if err != nil {
				return err
			}
			if deleted {
				return nil
			}
		}
		glog.V(0).Infof("keep %s: the object changed since the delete", remote_storage.FormatLocation(dest))
		return nil
	}
	live, err := client.StatFile(dest)
	if err != nil && !errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return err
	}
	if err == nil && !slices.ContainsFunc(stamps, func(stamp *filer_pb.RemoteEntry) bool { return remote_storage.StillCurrent(stamp, live) }) {
		glog.V(0).Infof("keep %s: the object changed since the delete", remote_storage.FormatLocation(dest))
		return nil
	}
	return deleteRemoteFile(client, dest)
}

func processUpdateEvent(
	filerClient filer_pb.FilerClient,
	filerSource filer_pb.FilerClient,
	storageClass string,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	resp *filer_pb.SubscribeMetadataResponse,
) error {
	message := resp.EventNotification
	if isMultipartUploadFile(message.NewParentPath, message.NewEntry.Name) {
		return nil
	}
	if isVersionedPath(message.NewParentPath, message.NewEntry) {
		if newParent, newName, ok := rewriteVersionedSourcePath(message.NewParentPath, message.NewEntry); ok && releasesVersionLock(message.OldEntry, message.NewEntry) {
			dest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(newParent, newName), remoteStorageMountLocation)
			return syncKeptDeleteMarker(client, filerClient, message.NewParentPath, dest)
		}
		glog.V(2).Infof("skipping update of internal version path: %s/%s", message.NewParentPath, message.NewEntry.Name)
		return nil
	}
	if isSystemPath(message.NewParentPath, message.NewEntry.Name) {
		glog.V(2).Infof("skipping update of system path: %s/%s", message.NewParentPath, message.NewEntry.Name)
		return nil
	}
	oldDest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(resp.Directory, message.OldEntry.Name), remoteStorageMountLocation)
	dest := toRemoteStorageLocation(util.FullPath(mountedDir), util.NewFullPath(message.NewParentPath, message.NewEntry.Name), remoteStorageMountLocation)
	eventSource := renameSource{path: util.NewFullPath(resp.Directory, message.OldEntry.Name), loc: oldDest, stamp: message.OldEntry.GetRemoteEntry()}
	// sourceOf is where a remote-only entry's content is: the source its
	// pending-rename marker names, which may be an earlier rename's old key,
	// or else the event's old key
	sourceOf := func(entry *filer_pb.Entry, fallback renameSource) renameSource {
		if src := string(entry.Extended[filer.ExtRemoteRenameSourceKey]); strings.HasPrefix(src, strings.TrimSuffix(mountedDir, "/")+"/") {
			// a pending entry carries the stamp of the source it reads
			return renameSource{path: util.FullPath(src), loc: toRemoteStorageLocation(util.FullPath(mountedDir), util.FullPath(src), remoteStorageMountLocation), stamp: entry.GetRemoteEntry()}
		}
		return fallback
	}
	if proto.Equal(oldDest, dest) && filer.RemovesPrefixObject(message) {
		return deleteEntryObject(filerSource, client, mountedDir, remoteStorageMountLocation, resp)
	}
	if proto.Equal(oldDest, dest) && !shouldSendToRemote(message.NewEntry) {
		glog.V(2).Infof("skipping updating: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
		return nil
	}
	if message.NewEntry.IsDirectory {
		return client.WriteDirectory(dest, remoteWriteEntry(message.NewEntry, storageClass))
	}
	if isMetadataOnlyUpdate(resp.Directory, message) {
		remoteEntry, err := liveRemoteEntry(filerClient, message.NewParentPath, message.NewEntry)
		if errors.Is(err, filer_pb.ErrNotFound) {
			glog.V(2).Infof("skipping updating deleted entry: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
			return nil
		}
		if err != nil {
			return err
		}
		if remoteEntry != nil {
			glog.V(2).Infof("update meta: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
			updated, err := client.UpdateFileMetadata(dest, message.OldEntry, remoteWriteEntry(message.NewEntry, storageClass))
			if err != nil {
				return unlessObjectDeleted(filerSource, message, err)
			}
			// a metadata write can rewrite the object (S3 copies it in place
			// for a Content-Encoding change, minting a new ETag): restamp from
			// the object the update produced when the backend reports it
			if updated != nil {
				remoteEntry = updated
			} else if isStampOnlyUpdate(message) {
				// restamping a stamp's own event logs the next one, and an mtime
				// past RemoteMtime (a touch) keeps reading dirty, forever
				glog.V(2).Infof("skipping restamp of synced entry: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
				return nil
			} else if recentUploads.supersedes(dest, remoteEntry) {
				// the older stamp does not describe the unstamped upload at
				// dest, and its key's delete still needs the record
				glog.V(2).Infof("skipping restamp of %s: its upload is unstamped", remote_storage.FormatLocation(dest))
				return nil
			}
			return updateLocalEntry(filerClient, message.NewParentPath, message.NewEntry, remoteEntry, client, dest)
		}
		glog.V(0).Infof("never replicated, uploading %s", remote_storage.FormatLocation(dest))
	}
	if proto.Equal(oldDest, dest) && isDroppedLocalCopy(message.NewEntry) {
		// The update dropped the local copy: remote.uncache, eviction under
		// storage pressure, or remote.meta.sync pulling a newer remote
		// version. Each clears the sync stamp, so shouldSendToRemote reads
		// the entry as dirty when the remote mtime shares its second. The
		// content is the object at this very key, and uploading the chunkless
		// entry would replace it with zero bytes.
		glog.V(2).Infof("skipping update of remote-only entry: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
		return nil
	}
	glog.V(2).Infof("update: %s/%s ts_ns=%d", filer_pb.MetadataEventTargetDirectory(resp), message.GetNewEntry().GetName(), resp.TsNs)
	// deleteOld removes the renamed-from key, once the new key holds the
	// content. A multipart part or a system path whose old key cannot be
	// deleted is left behind, as it always was; the new key is written, so
	// the event still goes on to stamp the entry.
	deleteOld := func() error {
		glog.V(0).Infof("delete %s", remote_storage.FormatLocation(oldDest))
		if err := client.DeleteFile(oldDest); err != nil {
			if isMultipartUploadFile(resp.Directory, message.OldEntry.Name) || isSystemPath(resp.Directory, message.OldEntry.Name) {
				glog.V(0).Infof("leaving %s: %v", remote_storage.FormatLocation(oldDest), err)
				return nil
			}
			if !errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
				return err
			}
		}
		recentUploads.forget(oldDest)
		return nil
	}
	// The old key can hold the entry's only remote copy, whether or not the
	// event's old entry carries a stamp (an upload whose stamp was refused by
	// a rename in between leaves an unstamped copy there). So it is deleted
	// only once the new key holds the content: a rename whose local data turns
	// out to be gone (errSourceGone) leaves it where it is, and a remote-only
	// entry can still be copied from it. Deleting a key that was never written
	// is harmless (ErrRemoteObjectNotFound).
	renamed := !proto.Equal(oldDest, dest)
	if renamed {
		// A renamed entry that holds no local data now (the snapshot was
		// remote-only, or remote.uncache ran since) has its content only as a
		// remote object. Remote-only reads resolve by the entry's own path, so
		// the rename completes only once the destination object holds it. The
		// filer's current state decides, not the snapshot: an entry rewritten
		// since the event has local data again, and the rewrite's bytes are
		// what the destination must hold.
		current, err := currentEntry(filerSource, message.NewParentPath, message.NewEntry.Name)
		if err != nil {
			return err
		}
		if isRemoteOnly(current) {
			source := sourceOf(current, eventSource)
			if err := completeRemoteOnlyRename(filerClient, client, message.NewParentPath, current, source, dest, storageClass); err != nil {
				return err
			}
			// a pending entry the filer copied on this rename leaves the
			// source its marker named
			if pending := sourceOf(message.OldEntry, renameSource{}); pending.loc != nil && !proto.Equal(pending.loc, source.loc) {
				return releasePendingSource(filerSource, client, mountedDir, remoteStorageMountLocation, message.OldEntry)
			}
			return nil
		}
		if current == nil && len(message.NewEntry.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
			// the rename's copy was pending and the entry has moved on: a
			// later rename carries the source in its own marker and finishes
			// or releases it, so this one leaves it
			glog.V(0).Infof("keep %s: the pending rename moved on", remote_storage.FormatLocation(oldDest))
			return nil
		}
	}
	remoteEntry, writeErr := retriedWriteFile(client, filerSource, message.NewParentPath, remoteWriteEntry(message.NewEntry, storageClass), dest)
	if errors.Is(writeErr, errSuperseded) {
		glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(dest), writeErr)
		if renamed {
			// what the filer holds now goes up first: when it has become
			// remote-only, the old key is what it is copied from
			old, err := uploadCurrentEntry(filerClient, filerSource, client, message.NewParentPath, message.NewEntry.Name, eventSource, dest, storageClass, sourceOf)
			if err != nil {
				return err
			}
			switch old {
			case oldKeyKeep:
				glog.Errorf("source data gone: keeping %s (renamed to %s)", remote_storage.FormatLocation(oldDest), remote_storage.FormatLocation(dest))
				return nil
			case oldKeyDelete:
				if err := deleteOld(); err != nil {
					return err
				}
			}
			// oldKeyHandled: the remote-only copy cleaned up its own source,
			// only while it was still the object the stamp describes
			return releaseRenamedSource(filerSource, client, mountedDir, remoteStorageMountLocation, message)
		}
		return nil
	}
	if errors.Is(writeErr, errNotUploadable) {
		// logged and counted by retriedWriteFile; nothing can upload it
		if renamed {
			glog.Errorf("source data gone: keeping %s (renamed to %s)", remote_storage.FormatLocation(oldDest), remote_storage.FormatLocation(dest))
		}
		return nil
	}
	if writeErr != nil {
		return writeErr
	}
	if renamed {
		if err := deleteOld(); err != nil {
			return err
		}
	}
	if err := updateLocalEntry(filerClient, message.NewParentPath, message.NewEntry, remoteEntry, client, dest); err != nil {
		return err
	}
	if renamed {
		return releaseRenamedSource(filerSource, client, mountedDir, remoteStorageMountLocation, message)
	}
	return nil
}

// releaseRenamedSource releases a pending source the renamed entry's old
// version read, once the destination holds the content on the remote under
// its own key: only after the upload and its stamp, which clears the marker,
// and only if the entry does not read through a marker any more. Released
// earlier, an upload that fails followed by remote.uncache would leave the
// entry reading a deleted source.
func releaseRenamedSource(filerSource filer_pb.FilerClient, client remote_storage.RemoteStorageClient, mountedDir string, remoteStorageMountLocation *remote_pb.RemoteStorageLocation, message *filer_pb.EventNotification) error {
	if len(message.OldEntry.GetExtended()[filer.ExtRemoteRenameSourceKey]) == 0 {
		return nil
	}
	current, err := currentEntry(filerSource, message.NewParentPath, message.NewEntry.Name)
	if err != nil {
		return err
	}
	if current != nil && len(current.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
		return nil
	}
	return releasePendingSource(filerSource, client, mountedDir, remoteStorageMountLocation, message.OldEntry)
}

// remoteSyncLookupTimeout bounds a filer lookup on the sync path. A lookup
// that never answers keeps its job alive, the job keeps its path in the
// processor's conflict index, and the stream stops behind it.
var remoteSyncLookupTimeout = 30 * time.Second

func lookupContext() (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.Background(), remoteSyncLookupTimeout)
}

// currentEntry returns what the filer holds at dir/name now, nil when the
// entry is gone.
func currentEntry(filerSource filer_pb.FilerClient, dir, name string) (*filer_pb.Entry, error) {
	ctx, cancel := lookupContext()
	defer cancel()
	current, _, _, err := filer_pb.GetEntry(ctx, filerSource, util.NewFullPath(dir, name))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	return current, nil
}

// isRemoteOnly reports an entry whose content exists only as its remote
// object: no local data, a RemoteEntry with a size.
func isRemoteOnly(entry *filer_pb.Entry) bool {
	return entry != nil && !filer.HasData(entry) && entry.IsInRemoteOnly()
}

// holdsRemoteContent reports an entry whose content an object holds: a
// remote-only entry, or one without local data whose pending-rename marker
// still reads its source. A mount rewriting the file can keep the marker, but
// its data is then the content. An empty file has no data either, but none
// of its content lives on the remote.
func holdsRemoteContent(entry *filer_pb.Entry) bool {
	return isRemoteOnly(entry) || !filer.HasData(entry) && len(entry.GetExtended()[filer.ExtRemoteRenameSourceKey]) > 0
}

// isWholeEmptyFile reports a new empty file that was written in one piece, as
// by an S3 or HTTP upload, which record the digest of what they wrote. A mount
// creates a file empty, writes it afterwards and records no digest: that
// create is left to the update that brings the data.
func isWholeEmptyFile(entry *filer_pb.Entry) bool {
	return !entry.IsDirectory && entry.RemoteEntry == nil && filer.FileSize(entry) == 0 &&
		(len(entry.GetAttributes().GetMd5()) > 0 || len(entry.GetExtended()[s3_constants.ExtETagKey]) > 0)
}

// isDroppedLocalCopy reports a remote-only entry whose size is still the
// remote object's: its local copy was dropped and the object describes it.
// Uncache and eviction keep the size, and remote.meta.sync sets it from the
// object. A truncate drops the chunks too but changes the size, and the
// truncated content has to reach the remote.
func isDroppedLocalCopy(entry *filer_pb.Entry) bool {
	return isRemoteOnly(entry) && entry.GetAttributes().GetFileSize() == uint64(entry.RemoteEntry.RemoteSize)
}

// completeRemoteOnlyRename finishes a rename whose content exists only on the
// remote. When the destination object already holds what the entry's stamp
// describes (the rename ran before, its offset was not persisted, and
// remote.uncache followed), the old key goes. Otherwise the old object is
// copied over the destination, the entry is stamped with the copy, and the
// old key goes. With neither object present the content is lost: the event
// fails and holds the offset for recovery.
func completeRemoteOnlyRename(filerClient filer_pb.FilerClient, client remote_storage.RemoteStorageClient, dir string, current *filer_pb.Entry, source renameSource, dest *remote_pb.RemoteStorageLocation, storageClass string) error {
	oldDest := source.loc
	// the source's recorded stamp; a retry can find the entry already
	// stamped with the copy, whose ETag a multipart source does not share
	sourceStamp := source.stamp
	if sourceStamp == nil {
		sourceStamp = proto.Clone(current.RemoteEntry).(*filer_pb.RemoteEntry)
	}
	if existing, err := client.StatFile(dest); err == nil {
		if remote_storage.Describes(current.RemoteEntry, existing) {
			glog.V(0).Infof("%s already holds the renamed content", remote_storage.FormatLocation(dest))
			if len(current.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
				// reads still go to the source until the stamp clears the marker
				if err := updateLocalEntry(filerClient, dir, current, existing, client, dest); err != nil {
					return err
				}
			}
			return deleteRenameSource(filerClient, client, dir, current.Name, source, sourceStamp)
		}
		glog.V(0).Infof("%s holds an object the entry does not describe (size %d, want %d); replacing it from %s", remote_storage.FormatLocation(dest), existing.RemoteSize, current.RemoteEntry.RemoteSize, remote_storage.FormatLocation(oldDest))
	} else if !errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return err
	}
	stat, err := client.StatFile(oldDest)
	if errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return fmt.Errorf("%s: content is on neither %s nor %s", util.NewFullPath(dir, current.Name), remote_storage.FormatLocation(oldDest), remote_storage.FormatLocation(dest))
	}
	if err != nil {
		return err
	}
	reader, err := openRemoteObject(client, oldDest, stat.RemoteSize)
	if err != nil {
		return err
	}
	defer reader.Close()
	glog.V(0).Infof("copy %s -> %s", remote_storage.FormatLocation(oldDest), remote_storage.FormatLocation(dest))
	remoteEntry, err := client.WriteFile(dest, remoteWriteEntry(current, storageClass), reader)
	if err != nil {
		return err
	}
	if err := updateLocalEntry(filerClient, dir, current, remoteEntry, client, dest); err != nil {
		return err
	}
	return deleteRenameSource(filerClient, client, dir, current.Name, source, sourceStamp)
}

// renameSource is where a renamed remote-only entry's content was read
// from: the path, the object it maps to, and the stamp describing it.
type renameSource struct {
	path  util.FullPath
	loc   *remote_pb.RemoteStorageLocation
	stamp *filer_pb.RemoteEntry
}

// deleteRenameSource deletes a rename's old key once the renamed entry no
// longer reads it: an entry still carrying the pending-source marker (its
// stamp lost a race) keeps the source, and the event is retried. The key is
// left alone when the object there is no longer the one stamp describes, as
// when another rename copied onto it, visible yet or not.
func deleteRenameSource(filerClient filer_pb.FilerClient, client remote_storage.RemoteStorageClient, dir, name string, source renameSource, stamp *filer_pb.RemoteEntry) error {
	current, err := currentEntry(filerClient, dir, name)
	if err != nil {
		return err
	}
	if current != nil && len(current.Extended[filer.ExtRemoteRenameSourceKey]) > 0 {
		return fmt.Errorf("%s still reads %s", util.NewFullPath(dir, name), remote_storage.FormatLocation(source.loc))
	}
	if err := deleteRemoteFileIfUnchanged(client, source.loc, stamp); err != nil {
		return err
	}
	return nil
}

// openRemoteObject streams the object when the client can, and reads it whole
// otherwise.
func openRemoteObject(client remote_storage.RemoteStorageClient, loc *remote_pb.RemoteStorageLocation, size int64) (io.ReadCloser, error) {
	if streamer, ok := client.(remote_storage.RemoteStorageStreamReader); ok {
		return streamer.ReadFileAsStream(context.Background(), loc, 0, size)
	}
	data, err := client.ReadFile(loc, 0, size)
	if err != nil {
		return nil, err
	}
	return io.NopCloser(bytes.NewReader(data)), nil
}

// uploadCurrentEntry uploads what the filer holds at dir/name now, when the
// event that superseded this rename will not. A rename whose snapshot is
// superseded has already deleted the old key; the rewrite behind it in the
// log uploads the destination itself unless shouldSendToRemote skips it on
// the inherited RemoteEntry, whose RemoteMtime can equal the rewrite's mtime
// within the same second. Only that case uploads here, so the content goes
// up once. A remote-only entry is finished the way completeRemoteOnlyRename
// finishes a rename: its stamp can already describe the destination (a sync
// plus remote.uncache in the meantime), and only then is it complete.
//
// The result says what the caller does with the old key once this returns
// without an error: oldKeyKeep when the current entry's data is gone
// (errSourceGone) and the old key may hold the only copy; oldKeyHandled when
// the remote-only copy came from the old key and already removed it, and only
// if it was still the object its stamp describes; oldKeyDelete otherwise.
func uploadCurrentEntry(filerClient filer_pb.FilerClient, filerSource filer_pb.FilerClient, client remote_storage.RemoteStorageClient, dir, name string, oldSource renameSource, dest *remote_pb.RemoteStorageLocation, storageClass string, sourceOf func(*filer_pb.Entry, renameSource) renameSource) (oldKey, error) {
	ctx, cancel := lookupContext()
	defer cancel()
	current, _, _, err := filer_pb.GetEntry(ctx, filerSource, util.NewFullPath(dir, name))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return oldKeyDelete, nil
	}
	if err != nil {
		return oldKeyDelete, err
	}
	if current.IsDirectory {
		return oldKeyDelete, nil
	}
	if isRemoteOnly(current) {
		source := sourceOf(current, oldSource)
		if err := completeRemoteOnlyRename(filerClient, client, dir, current, source, dest, storageClass); err != nil {
			return oldKeyHandled, err
		}
		if !proto.Equal(source.loc, oldSource.loc) {
			// copied from an earlier rename's source: the entry no longer
			// reads the old key
			return oldKeyDelete, nil
		}
		return oldKeyHandled, nil
	}
	if shouldSendToRemote(current) {
		glog.V(0).Infof("leaving %s to the rewrite that superseded the rename", remote_storage.FormatLocation(dest))
		return oldKeyDelete, nil
	}
	glog.V(0).Infof("uploading the current %s in place of the superseded rename", remote_storage.FormatLocation(dest))
	remoteEntry, writeErr := retriedWriteFile(client, filerSource, dir, remoteWriteEntry(current, storageClass), dest)
	if errors.Is(writeErr, errSuperseded) {
		glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(dest), writeErr)
		return oldKeyDelete, nil
	}
	if errors.Is(writeErr, errNotUploadable) {
		// logged and counted by retriedWriteFile; nothing can upload it
		return oldKeyKeep, nil
	}
	if writeErr != nil {
		return oldKeyDelete, writeErr
	}
	return oldKeyDelete, updateLocalEntry(filerClient, dir, current, remoteEntry, client, dest)
}

// oldKey is what a superseded rename does with its renamed-from key
// (uploadCurrentEntry).
type oldKey int

const (
	oldKeyDelete oldKey = iota
	oldKeyKeep
	oldKeyHandled
)

// recoverSupersededCreate finishes a create reshaped from a rename into the
// mount when the filer has moved past the entry the event described. A plain
// superseded create skips because the superseding event follows in the log; a
// reshaped one has no later event for this destination. remote.uncache accepts
// the rename's inherited stamp and drops the chunks, and the update it logs
// skips the upload through isDroppedLocalCopy, so the content would exist
// nowhere. What the filer holds now decides: local content uploads here only
// when the superseding event will not (the stamp-edge case uploadCurrentEntry
// covers), and remote-only content copies from the object its stamp
// describes, the way completeRemoteOnlyRename finishes a rename.
func recoverSupersededCreate(
	filerClient filer_pb.FilerClient,
	filerSource filer_pb.FilerClient,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	dir, name string,
	renameSrc util.FullPath,
	dest *remote_pb.RemoteStorageLocation,
	storageClass string,
) error {
	current, err := currentEntry(filerSource, dir, name)
	if err != nil {
		return err
	}
	if current == nil || current.IsDirectory {
		return nil
	}
	if isRemoteOnly(current) {
		return copyRenameInSource(filerClient, client, mountedDir, remoteStorageMountLocation, dir, current, renameSrc, dest, storageClass)
	}
	if shouldSendToRemote(current) {
		glog.V(0).Infof("leaving %s to the event that superseded the rename", remote_storage.FormatLocation(dest))
		return nil
	}
	glog.V(0).Infof("uploading the current %s in place of the superseded rename", remote_storage.FormatLocation(dest))
	remoteEntry, writeErr := retriedWriteFile(client, filerSource, dir, remoteWriteEntry(current, storageClass), dest)
	if errors.Is(writeErr, errSuperseded) {
		glog.Errorf("skipping %s: %v", remote_storage.FormatLocation(dest), writeErr)
		return nil
	}
	if errors.Is(writeErr, errNotUploadable) {
		// logged and counted by retriedWriteFile; nothing can upload it
		return nil
	}
	if writeErr != nil {
		return writeErr
	}
	return updateLocalEntry(filerClient, dir, current, remoteEntry, client, dest)
}

// copyRenameInSource gives the destination key the content of a remote-only
// entry a rename carried into the mount. The object sits at the key the
// renamed-from path maps to on its own mount's remote, or where a
// pending-rename marker under this mount points. The source object is left
// alone: the source side removes it through its own delete event. When the
// destination already holds what the stamp describes (an earlier run copied
// it), only the stamp is refreshed. With no object on either side the event
// fails and holds the offset.
func copyRenameInSource(
	filerClient filer_pb.FilerClient,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	dir string,
	current *filer_pb.Entry,
	renameSrc util.FullPath,
	dest *remote_pb.RemoteStorageLocation,
	storageClass string,
) error {
	existing, statErr := client.StatFile(dest)
	if statErr == nil && remote_storage.Describes(current.RemoteEntry, existing) {
		glog.V(0).Infof("%s already holds the renamed content", remote_storage.FormatLocation(dest))
		return updateLocalEntry(filerClient, dir, current, existing, client, dest)
	}
	if statErr != nil && !errors.Is(statErr, remote_storage.ErrRemoteObjectNotFound) {
		return statErr
	}
	srcClient, srcLoc, err := renameInSource(filerClient, client, mountedDir, remoteStorageMountLocation, current, renameSrc)
	if err != nil {
		return err
	}
	if statErr == nil {
		glog.V(0).Infof("%s holds an object the entry does not describe (size %d, want %d); replacing it from %s", remote_storage.FormatLocation(dest), existing.RemoteSize, current.RemoteEntry.RemoteSize, remote_storage.FormatLocation(srcLoc))
	}
	stat, err := srcClient.StatFile(srcLoc)
	if errors.Is(err, remote_storage.ErrRemoteObjectNotFound) {
		return fmt.Errorf("%s: content is on neither %s nor %s", util.NewFullPath(dir, current.Name), remote_storage.FormatLocation(srcLoc), remote_storage.FormatLocation(dest))
	}
	if err != nil {
		return err
	}
	reader, err := openRemoteObject(srcClient, srcLoc, stat.RemoteSize)
	if err != nil {
		return err
	}
	defer reader.Close()
	glog.V(0).Infof("copy %s -> %s", remote_storage.FormatLocation(srcLoc), remote_storage.FormatLocation(dest))
	remoteEntry, err := client.WriteFile(dest, remoteWriteEntry(current, storageClass), reader)
	if err != nil {
		return err
	}
	return updateLocalEntry(filerClient, dir, current, remoteEntry, client, dest)
}

// renameInSource locates the object holding a remote-only rename-in entry's
// content and the client that serves it. A pending-rename marker under this
// mount names a key on this remote; otherwise the renamed-from path is
// resolved through the filer's mount mappings to its own mount's remote
// location, served by this client when the source shares this storage.
func renameInSource(
	filerClient filer_pb.FilerClient,
	client remote_storage.RemoteStorageClient,
	mountedDir string,
	remoteStorageMountLocation *remote_pb.RemoteStorageLocation,
	current *filer_pb.Entry,
	renameSrc util.FullPath,
) (remote_storage.RemoteStorageClient, *remote_pb.RemoteStorageLocation, error) {
	if src := util.FullPath(current.Extended[filer.ExtRemoteRenameSourceKey]); strings.HasPrefix(string(src), strings.TrimSuffix(mountedDir, "/")+"/") {
		return client, toRemoteStorageLocation(util.FullPath(mountedDir), src, remoteStorageMountLocation), nil
	}
	mappings, err := readMountMappings(filerClient)
	if err != nil {
		return nil, nil, err
	}
	srcMount, srcRemoteLoc, err := filer.FindMountedRemoteMapping(mappings, string(renameSrc))
	if err != nil {
		return nil, nil, fmt.Errorf("rename source %s: %w", renameSrc, err)
	}
	srcLoc := filer.MapFullPathToRemoteStorageLocation(util.FullPath(srcMount), srcRemoteLoc, renameSrc)
	if srcRemoteLoc.Name == remoteStorageMountLocation.Name {
		return client, srcLoc, nil
	}
	conf, err := readRemoteStorageConf(filerClient, srcRemoteLoc.Name)
	if err != nil {
		return nil, nil, fmt.Errorf("rename source %s: %w", renameSrc, err)
	}
	srcClient, err := remote_storage.GetRemoteStorage(conf)
	if err != nil {
		return nil, nil, fmt.Errorf("rename source %s: %w", renameSrc, err)
	}
	return srcClient, srcLoc, nil
}

// readMountMappings reads the filer's remote mount table, the file
// DetectMountInfo reads at startup, through the event's filer client.
func readMountMappings(filerClient filer_pb.FilerClient) (mappings *remote_pb.RemoteStorageMapping, err error) {
	var content []byte
	err = filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := lookupContext()
		defer cancel()
		var readErr error
		content, readErr = filer.ReadInsideFiler(ctx, client, filer.DirectoryEtcRemote, filer.REMOTE_STORAGE_MOUNT_FILE)
		return readErr
	})
	if err != nil && !errors.Is(err, filer_pb.ErrNotFound) {
		return nil, err
	}
	return filer.UnmarshalRemoteStorageMappings(content)
}

// readRemoteStorageConf reads a remote storage's configuration entry.
func readRemoteStorageConf(filerClient filer_pb.FilerClient, storageName string) (*remote_pb.RemoteConf, error) {
	var content []byte
	if err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var readErr error
		content, readErr = filer.ReadInsideFiler(context.Background(), client, filer.DirectoryEtcRemote, storageName+filer.REMOTE_STORAGE_CONF_SUFFIX)
		return readErr
	}); err != nil {
		return nil, err
	}
	conf := &remote_pb.RemoteConf{}
	if err := proto.Unmarshal(content, conf); err != nil {
		return nil, fmt.Errorf("unmarshal %s/%s: %w", filer.DirectoryEtcRemote, storageName+filer.REMOTE_STORAGE_CONF_SUFFIX, err)
	}
	return conf, nil
}

// isSuperseded reports whether the filer has moved past the entry an event
// described: it is deleted, it no longer references every chunk the event
// named, or it references chunks the event did not. Dropped chunks are the ones
// the filer deletes when an entry is updated, so they are gone from the volume
// servers, or about to be, and no retry of the upload can succeed. Added chunks
// mean the event was a snapshot of a write still in progress. A mount flushes
// metadata while it is still uploading chunks in parallel, so such a snapshot
// can have holes, and the stream reader stops at the first one: every retry
// sends a short body and fails the same way. Chunks are compared by file id,
// not content: a rewrite stores even identical bytes under new ids and drops
// the old ones. A replay from an earlier offset (-timeAgo) re-emits such
// events. Failing one holds the sync offset before it, so every restart of the
// subscription replays it into the same failure, and progress on everything
// after it in the log is never persisted. Skipping is safe: the event that
// superseded this one follows in the log, and the delete removes the remote
// object or the later write uploads the current content. A lookup that fails
// for any other reason is returned: no upload starts on a lookup that did not
// answer, or an older snapshot in a replay overwrites a newer remote object.
func isSuperseded(filerClient filer_pb.FilerClient, dir string, entry *filer_pb.Entry) (bool, error) {
	ctx, cancel := lookupContext()
	defer cancel()
	current, _, _, err := filer_pb.GetEntry(ctx, filerClient, util.NewFullPath(dir, entry.Name))
	if errors.Is(err, filer_pb.ErrNotFound) {
		return true, nil
	}
	if err != nil {
		return false, err
	}
	if !filer.HasData(entry) && (filer.HasData(current) || isRemoteOnly(current) && !isRemoteOnly(entry)) {
		// The event described an entry without data (remote-only, or empty);
		// the filer has written to it since, or imported a remote object
		// over it. Uploading the snapshot would put an empty object where
		// that content belongs.
		return true, nil
	}
	if len(entry.Content) > 0 || len(current.Content) > 0 {
		return !bytes.Equal(entry.Content, current.Content), nil
	}
	if sizeByFiler(entry) != sizeByFiler(current) {
		return true, nil
	}
	return len(filer.DoMinusChunks(entry.GetChunks(), current.GetChunks())) > 0 ||
		len(filer.DoMinusChunks(current.GetChunks(), entry.GetChunks())) > 0, nil
}

// sizeByFiler leaves out the size that a stamp of the remote can add.
func sizeByFiler(entry *filer_pb.Entry) uint64 {
	return max(filer.TotalSize(entry.GetChunks()), entry.GetAttributes().GetFileSize())
}

// remoteUploadChunkCache is one per process, so uploads share its budget.
var remoteUploadChunkCache = chunk_cache.NewChunkCacheInMemory(8 * 8 << 20)

// remoteUploadReader streams the entry's full declared size through
// ChunkReadAt, which zero-fills any range no chunk view covers: a sparse
// file, a mid-write snapshot flushed while its chunk uploads were still
// running, and a chunkless entry all upload the bytes a read of the entry
// returns. The chunk stream reader stops at the first gap instead, handing
// the backend a short body on every retry — a hole that never fills wedges
// the event, and a backend that does not verify the length publishes a
// truncated object.
func remoteUploadReader(filerClient filer_pb.FilerClient, entry *filer_pb.Entry) (reader io.Reader, closeFn func() error, err error) {
	if len(entry.Content) > 0 {
		return bytes.NewReader(entry.Content), nil, nil
	}
	size := int64(filer.FileSize(entry))
	if size < 0 {
		return nil, nil, fmt.Errorf("%w: %d bytes", remote_storage.ErrFileTooLarge, uint64(size))
	}
	lookupFileIdFn := filer.LookupFn(filerClient)
	chunkViews, err := filer.ViewFromChunks(context.Background(), lookupFileIdFn, entry.GetChunks(), 0, math.MaxInt64)
	if err != nil {
		return nil, nil, err
	}
	readerAt := filer.NewChunkReaderAtFromClient(context.Background(),
		filer.NewReaderCache(8, remoteUploadChunkCache, lookupFileIdFn, nil),
		chunkViews, size, filer.DefaultPrefetchCount)
	return io.NewSectionReader(readerAt, 0, size), readerAt.Close, nil
}

// errSuperseded marks an upload that cannot produce the entry an event
// described: the filer moved past it (isSuperseded). The caller skips the
// event instead of failing it; the event carrying the entry's current chunks
// follows in the log and uploads them.
var errSuperseded = errors.New("superseded or incomplete since the event was logged")

// errLookupUnanswered marks an upload stopped because the filer did not
// answer the supersession lookup; the processor retries the event.
var errLookupUnanswered = errors.New("supersession lookup unanswered")

// retriedWriteFile uploads the entry, retrying transient failures. The filer is
// asked whether the entry is superseded before the first attempt and after
// every failed one, and the upload stops at once when it is. Before: a backlog
// (a restart resuming from an old offset) carries every intermediate version
// of a hot file, and uploading each one in turn is wasted bandwidth that can
// trip the remote's per-object mutation rate limit; only the version the filer
// still holds is worth sending. After: a dead chunk reads as a transient
// "RequestError" from the SDK, and waiting out the backoff on it buys nothing.
// An entry the filer still holds whose chunk the volume servers answer 404 for
// ends in errSourceGone once that has held for sourceGoneGrace: the caller
// treats the event as handled, and the path is logged with the chunk's fid.
// The same goes for a file that is too large for the remote.
func retriedWriteFile(client remote_storage.RemoteStorageClient, filerSource filer_pb.FilerClient, dir string, newEntry *filer_pb.Entry, dest *remote_pb.RemoteStorageLocation) (remoteEntry *filer_pb.RemoteEntry, err error) {
	path := string(util.NewFullPath(dir, newEntry.Name))
	if superseded, lookupErr := isSuperseded(filerSource, dir, newEntry); lookupErr != nil {
		sourceGone.forget(path)
		return nil, fmt.Errorf("%s: supersession lookup: %w", path, lookupErr)
	} else if superseded {
		sourceGone.forget(path)
		return nil, fmt.Errorf("%s %w", path, errSuperseded)
	}
	// A failed attempt is retried only once the filer has answered that the
	// entry is still the one the event described; an unanswered lookup
	// ends the loop so no further attempt uploads an unverified snapshot.
	// sourceErr is what the entry's own chunks answered, never the remote.
	afterFailure := func(attemptErr, sourceErr error) error {
		superseded, lookupErr := isSuperseded(filerSource, dir, newEntry)
		if lookupErr != nil {
			sourceGone.forget(path)
			return fmt.Errorf("%s %w: %w (after: %v)", path, errLookupUnanswered, lookupErr, attemptErr)
		}
		if superseded {
			return fmt.Errorf("%s %w: %w", path, errSuperseded, attemptErr)
		}
		if errors.Is(attemptErr, remote_storage.ErrFileTooLarge) {
			sourceGone.forget(path)
			glog.Errorf("%s is not written back to %s: %v", path, remote_storage.FormatLocation(dest), attemptErr)
			return fmt.Errorf("%s %w: %w", path, errNotUploadable, attemptErr)
		}
		if !isSourceGone(sourceErr) {
			sourceGone.forget(path)
			return attemptErr
		}
		fid := goneFid(sourceErr, newEntry)
		gone, isNew := sourceGone.observe(path, chunkSetKey(newEntry), time.Now())
		if !gone {
			return attemptErr
		}
		if isNew {
			n := sourceGoneCount.Add(1)
			glog.Errorf("source data gone: %s (fid %s): not written back to %s (%d in this process; %v)", path, fid, remote_storage.FormatLocation(dest), n, sourceErr)
		}
		return fmt.Errorf("%s (fid %s): %w", path, fid, errSourceGone)
	}
	err = util.RetryOnError("writeFile", func(err error) bool {
		return !errors.Is(err, errSuperseded) && !errors.Is(err, errLookupUnanswered) && !errors.Is(err, errNotUploadable) && util.IsTransientError(err)
	}, func() error {
		reader, closeFn, readerErr := remoteUploadReader(filerSource, newEntry)
		if readerErr != nil {
			return afterFailure(readerErr, readerErr)
		}
		if closeFn != nil {
			defer closeFn()
		}
		body, recorder := newSourceReadRecorder(reader)
		glog.V(0).Infof("create %s", remote_storage.FormatLocation(dest))
		var writeErr error
		remoteEntry, writeErr = client.WriteFile(dest, newEntry, body)
		if writeErr != nil {
			return afterFailure(writeErr, recorder.readErr())
		}
		return nil
	})
	if errors.Is(err, errNotUploadable) {
		return nil, err
	}
	if err == nil || errors.Is(err, errSuperseded) {
		sourceGone.forget(path)
	}
	if err != nil && !errors.Is(err, errSuperseded) {
		glog.Errorf("write to %s: %v", dest, err)
	}
	return
}

func collectLastSyncOffset(filerClient filer_pb.FilerClient, grpcDialOption grpc.DialOption, filerAddress pb.ServerAddress, mountedDir string, timeAgo time.Duration, resumeTsNs int64, tokenSource ...security.FilerTokenSource) (time.Time, error) {
	if resumeTsNs > 0 {
		// the previous attempt pinned where it stopped, which can sit behind
		// both the saved offset and a recomputed -timeAgo window
		glog.V(0).Infof("resuming previous attempt at %v", time.Unix(0, resumeTsNs))
		return time.Unix(0, resumeTsNs), nil
	}
	return resolveLastSyncOffset(mountedDir, timeAgo,
		func() (*filer_pb.Entry, error) {
			ctx, cancel := lookupContext()
			defer cancel()
			entry, _, _, err := filer_pb.GetEntry(ctx, filerClient, util.FullPath(mountedDir))
			return entry, err
		},
		func() (int64, error) {
			return remote_storage.GetSyncOffset(grpcDialOption, filerAddress, mountedDir, tokenSource...)
		})
}

// collectLastSyncOffsetFrom is collectLastSyncOffset with the saved offset
// already read (storedNs): the caller uses the same value for its guard.
func collectLastSyncOffsetFrom(filerClient filer_pb.FilerClient, mountedDir string, timeAgo time.Duration, resumeTsNs, storedNs int64) (time.Time, error) {
	return startPosition(mountedDir, timeAgo, resumeTsNs, storedNs, func() (*filer_pb.Entry, error) {
		ctx, cancel := lookupContext()
		defer cancel()
		entry, _, _, err := filer_pb.GetEntry(ctx, filerClient, util.FullPath(mountedDir))
		return entry, err
	})
}

// startPosition is where a follow subscribes from: the resume position when
// one is kept, otherwise resolveLastSyncOffset over the stored offset.
func startPosition(mountedDir string, timeAgo time.Duration, resumeTsNs, storedNs int64, lookupMount func() (*filer_pb.Entry, error)) (time.Time, error) {
	if resumeTsNs > 0 {
		glog.V(0).Infof("resuming previous attempt at %v", time.Unix(0, resumeTsNs))
		return time.Unix(0, resumeTsNs), nil
	}
	return resolveLastSyncOffset(mountedDir, timeAgo, lookupMount, func() (int64, error) { return storedNs, nil })
}

// resolveLastSyncOffset picks the position to subscribe from:
// 1. now minus timeAgo, or the saved offset when it is older
// 2. the saved offset for this directory
// 3. the directory's creation time
// A mount lookup that fails never resolves to now: the saved offset still
// orders the replay, and without one the error goes back to the caller's
// retry loop instead of skipping every event since the failure. Only a
// directory that does not exist yet, with no saved offset, starts now.
func resolveLastSyncOffset(mountedDir string, timeAgo time.Duration, lookupMount func() (*filer_pb.Entry, error), readOffset func() (int64, error)) (time.Time, error) {
	startedAt := time.Now()
	var lastOffsetTs time.Time
	if timeAgo == 0 {
		mountedDirEntry, err := lookupMount()
		if err != nil {
			lastOffsetTsNs, offsetErr := readOffset()
			if offsetErr == nil && lastOffsetTsNs > 0 {
				glog.V(0).Infof("get mounted directory %s: %v; resume from the saved offset %v", mountedDir, err, time.Unix(0, lastOffsetTsNs))
				return time.Unix(0, lastOffsetTsNs), nil
			}
			if offsetErr == nil && errors.Is(err, filer_pb.ErrNotFound) {
				return startedAt, nil
			}
			return time.Time{}, fmt.Errorf("get mounted directory %s: %w; no saved sync offset (%v)", mountedDir, err, offsetErr)
		}

		lastOffsetTsNs, err := readOffset()
		if err != nil {
			return time.Time{}, fmt.Errorf("read the sync offset of %s: %w", mountedDir, err)
		}
		if mountedDirEntry != nil {
			// a saved offset wins even over a newer creation time: remote.unmount
			// saves one after recreating the directory, often in the same second
			if lastOffsetTsNs > 0 {
				lastOffsetTs = time.Unix(0, lastOffsetTsNs)
				glog.V(0).Infof("resume from %v", lastOffsetTs)
			} else {
				lastOffsetTs = time.Unix(mountedDirEntry.Attributes.Crtime, 0)
			}
		} else {
			lastOffsetTs = startedAt
		}
	} else {
		lastOffsetTs = startedAt.Add(-timeAgo)
		lastOffsetTsNs, err := readOffset()
		if err != nil {
			// an unread offset must not resolve to now minus timeAgo: the
			// saved one may be older, and everything between would be skipped
			return time.Time{}, fmt.Errorf("read the sync offset of %s: %w", mountedDir, err)
		}
		if lastOffsetTsNs > 0 {
			if savedOffsetTs := time.Unix(0, lastOffsetTsNs); savedOffsetTs.Before(lastOffsetTs) {
				lastOffsetTs = savedOffsetTs
			}
		}
	}
	return lastOffsetTs, nil
}

func toRemoteStorageLocation(mountDir, sourcePath util.FullPath, remoteMountLocation *remote_pb.RemoteStorageLocation) *remote_pb.RemoteStorageLocation {
	source := string(sourcePath[len(mountDir):])
	dest := util.FullPath(remoteMountLocation.Path).Child(source)
	return &remote_pb.RemoteStorageLocation{
		Name:   remoteMountLocation.Name,
		Bucket: remoteMountLocation.Bucket,
		Path:   string(dest),
	}
}

// isMetadataOnlyUpdate reports whether an update leaves the entry at the same
// path with the same content, so the remote object needs at most its metadata
// rewritten -- provided it is already there, which liveRemoteEntry establishes.
func isMetadataOnlyUpdate(dir string, message *filer_pb.EventNotification) bool {
	if dir != message.NewParentPath || message.OldEntry.Name != message.NewEntry.Name {
		return false
	}
	return filer.IsSameData(message.OldEntry, message.NewEntry)
}

// isStampOnlyUpdate reports an update that changed the entry's RemoteEntry
// and nothing else, as a sync stamp does. CommitTsNs is the filer's, new on
// every stored update. An event's old entry can name its chunks by FileId and
// its new one by Fid (or carry both): one chunk, two spellings, so both are
// brought to one before they are compared.
func isStampOnlyUpdate(message *filer_pb.EventNotification) bool {
	if proto.Equal(message.OldEntry.GetRemoteEntry(), message.NewEntry.GetRemoteEntry()) {
		return false
	}
	oldEntry := proto.Clone(message.OldEntry).(*filer_pb.Entry)
	newEntry := proto.Clone(message.NewEntry).(*filer_pb.Entry)
	oldEntry.RemoteEntry, newEntry.RemoteEntry = nil, nil
	oldEntry.CommitTsNs, newEntry.CommitTsNs = 0, 0
	filer_pb.BeforeEntrySerialization(oldEntry.Chunks)
	filer_pb.BeforeEntrySerialization(newEntry.Chunks)
	return proto.Equal(oldEntry, newEntry)
}

// liveRemoteEntry returns the RemoteEntry showing the entry's object is on the
// remote, or nil when it never got there. The event's own is not enough: a
// chmod right after a write is logged before the sync has uploaded the write
// and stamped the entry, and treating it as unreplicated would upload twice.
// Returns filer_pb.ErrNotFound when the entry has since been deleted.
func liveRemoteEntry(filerClient filer_pb.FilerClient, dir string, entry *filer_pb.Entry) (*filer_pb.RemoteEntry, error) {
	if entry.RemoteEntry != nil {
		return entry.RemoteEntry, nil
	}
	ctx, cancel := lookupContext()
	defer cancel()
	current, _, _, err := filer_pb.GetEntry(ctx, filerClient, util.NewFullPath(dir, entry.Name))
	if err != nil {
		return nil, err
	}
	if current.IsDirectory && !filer.HoldsPrefixObject(current) {
		return nil, filer_pb.ErrNotFound
	}
	return current.RemoteEntry, nil
}

// unlessObjectDeleted is updateErr, of a metadata update on the remote, or nil when
// the filer has deleted the object since and there is nothing left to update.
func unlessObjectDeleted(filerSource filer_pb.FilerClient, message *filer_pb.EventNotification, updateErr error) error {
	current, err := currentEntry(filerSource, message.NewParentPath, message.NewEntry.Name)
	if err != nil {
		return updateErr
	}
	if current == nil || current.IsDirectory && !filer.HoldsPrefixObject(current) {
		glog.V(0).Infof("skipping update of %s, deleted since: %v", util.NewFullPath(message.NewParentPath, message.NewEntry.Name), updateErr)
		return nil
	}
	return updateErr
}

func shouldSendToRemote(entry *filer_pb.Entry) bool {
	if entry.RemoteEntry == nil {
		return true
	}
	if entry.RemoteEntry.RemoteMtime != entry.Attributes.Mtime {
		return entry.RemoteEntry.RemoteMtime < entry.Attributes.Mtime
	}
	// Equal seconds cannot tell a rewrite from the version already
	// uploaded; the sync stamp can, the same check remote.uncache uses.
	return entry.RemoteEntry.LastLocalSyncTsNs < entry.Attributes.Mtime*1e9+int64(entry.Attributes.MtimeNs)
}

// remoteWriteEntry returns the entry as remote storage should see it: the
// storage class attribute is dropped, or overridden by -storageClass. The
// event entry is left untouched so updateLocalEntry still compares the entry
// the filer stored.
func remoteWriteEntry(entry *filer_pb.Entry, storageClass string) *filer_pb.Entry {
	clone := proto.Clone(entry).(*filer_pb.Entry)
	if storageClass == "" {
		delete(clone.Extended, s3_constants.AmzStorageClass)
	} else {
		if clone.Extended == nil {
			clone.Extended = map[string][]byte{}
		}
		clone.Extended[s3_constants.AmzStorageClass] = []byte(storageClass)
	}
	return clone
}

// updateLocalEntry stamps the entry an event described with its RemoteEntry.
// The write carries IF_ENTRY_EQUAL over the event's entry: the filer deletes
// every stored chunk absent from an updated entry, so a snapshot older than
// the live entry (the file was rewritten while its upload was in flight, or
// the event is a replay) would delete the live chunks. A failed precondition
// means the filer moved past this event; the event that superseded it follows
// in the log and stamps the current entry, so the stale stamp is skipped the
// same way a superseded upload is.
//
// An entry deleted since the event was logged takes no stamp, and its
// delete's event then carries none: that delete cannot tell the object at
// dest from one written over it since, so it keeps it (StillCurrent), and the
// object outlives the entry for good. The stamp is what tells them apart, so
// the object goes here, while it is still the one remoteEntry describes. Events
// on one path are serialized, so a later write to dest waits for this one; a
// nil client is a stamp that describes no object of its own (a delete marker),
// and releases nothing. remote.unmount drops the mount before its purge
// deletes the entries, and the purge keeps the remote objects, so the object
// goes only while the live mount table still maps the entry to dest. A
// remote-only entry, or one a pending rename reads from its source, keeps
// it: its content is only on the remote, and a rename may have taken it to a
// name that still reads this object. An empty file is neither: the upload
// wrote its zero bytes, and they go like any other content.
//
// Whether the stamp lands or is refused because the entry changed while the
// upload was in flight, recentUploads remembers the object for the key's
// delete: a refused stamp leaves the object unstamped when the entry is gone
// before another upload stamps it, and a delete through a filer that has not
// seen a landed stamp yet carries the entry without it.
func updateLocalEntry(filerClient filer_pb.FilerClient, dir string, entry *filer_pb.Entry, remoteEntry *filer_pb.RemoteEntry, client remote_storage.RemoteStorageClient, dest *remote_pb.RemoteStorageLocation) error {
	remoteEntry = proto.Clone(remoteEntry).(*filer_pb.RemoteEntry)
	remoteEntry.LastLocalSyncTsNs = time.Now().UnixNano()
	expected := proto.Clone(entry).(*filer_pb.Entry)
	entry = proto.Clone(entry).(*filer_pb.Entry)
	entry.RemoteEntry = remoteEntry
	delete(entry.Extended, filer.ExtRemoteRenameSourceKey)
	err := filerClient.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := lookupContext()
		defer cancel()
		_, err := client.UpdateEntry(ctx, &filer_pb.UpdateEntryRequest{
			Directory: dir,
			Entry:     entry,
			Condition: ifEntryEqual(expected),
		})
		return err
	})
	if err == nil || isFailedPrecondition(err) {
		if err != nil {
			glog.Errorf("skipping stale stamp of %s: %v", util.NewFullPath(dir, entry.Name), err)
		}
		if client != nil && !holdsRemoteContent(expected) {
			recentUploads.remember(dest, remoteEntry, err == nil)
		} else {
			recentUploads.forget(dest)
		}
		return nil
	}
	if isEntryGone(err) {
		glog.Errorf("skipping stamp of %s: deleted since the event was logged: %v", util.NewFullPath(dir, entry.Name), err)
		if client == nil || holdsRemoteContent(expected) {
			return nil
		}
		mappings, readErr := readMountMappings(filerClient)
		if readErr != nil {
			return readErr
		}
		if mountDir, loc, _ := filer.FindMountedRemoteMapping(mappings, dir); loc == nil || !filer.IsSameRemoteLocation(toRemoteStorageLocation(util.FullPath(mountDir), util.NewFullPath(dir, entry.Name), loc), dest) {
			glog.V(0).Infof("keep %s: its mount ended before the entry was deleted", remote_storage.FormatLocation(dest))
			return nil
		}
		glog.V(0).Infof("delete %s: its entry was deleted before the upload was stamped", remote_storage.FormatLocation(dest))
		if err := deleteRemoteFileIfUnchanged(client, dest, remoteEntry); err != nil {
			return err
		}
		recentUploads.forget(dest)
		return nil
	}
	return err
}

// isEntryGone reports an UpdateEntry the filer refused because the entry no
// longer exists: a delete that followed the event superseded the stamp, and
// the delete's own event follows in the log. A filer with the typed answer
// returns codes.NotFound; an older filer returns a plain error of the form
// "not found <path>: <cause>", so the cause (the message's tail, never the
// path) is matched against filer_pb.ErrNotFound's text.
func isEntryGone(err error) bool {
	if err == nil {
		return false
	}
	if st, ok := status.FromError(err); ok && st.Code() == codes.NotFound {
		return true
	}
	return strings.HasSuffix(strings.TrimSpace(err.Error()), filer_pb.ErrNotFound.Error())
}

// ifEntryEqual builds the precondition that the stored entry still equals the
// one the event described: chunk fids, inline content, and metadata alike.
func ifEntryEqual(entry *filer_pb.Entry) *filer_pb.WriteCondition {
	return &filer_pb.WriteCondition{
		Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_ENTRY_EQUAL, ExpectedEntry: entry}},
	}
}

// isFailedPrecondition reports a write condition the filer refused, through
// any wrapping WithFilerClient added.
func isFailedPrecondition(err error) bool {
	if err == nil {
		return false
	}
	st, ok := status.FromError(err)
	return ok && st.Code() == codes.FailedPrecondition
}

// isMultipartUploadFile reports whether dir/name belongs to a multipart upload:
// a part, or a bucket's upload folder /buckets/<bucket>/.uploads and what is in
// it. An upload in progress is no object of the bucket, so nothing of it goes to
// the remote.
func isMultipartUploadFile(dir string, name string) bool {
	if isMultipartUploadDir(dir) && strings.HasSuffix(name, ".part") {
		return true
	}
	path, ok := strings.CutPrefix(string(util.NewFullPath(dir, name)), "/buckets/")
	parts := strings.SplitN(path, "/", 3)
	return ok && len(parts) > 1 && parts[1] == s3_constants.MultipartUploadsFolder
}

func isMultipartUploadDir(dir string) bool {
	return strings.HasPrefix(dir, "/buckets/") &&
		strings.Contains(dir, "/"+s3_constants.MultipartUploadsFolder+"/")
}

// isSystemPath returns true if the dir and name refer to the internal .system folder
// under /buckets (such as the bucket-owner index at /buckets/.system/owners/...)
// or any entry inside it. These paths are internal to SeaweedFS and must not
// be synced to remote storage.
func isSystemPath(dir string, name string) bool {
	fullPath := string(util.NewFullPath(dir, name))
	trimmed := strings.Trim(fullPath, "/")
	parts := strings.Split(trimmed, "/")
	if len(parts) >= 1 && parts[0] == s3_constants.SystemFolder {
		return true
	}
	if len(parts) >= 2 && parts[1] == s3_constants.SystemFolder {
		return true
	}
	return false
}

// isDeleteMarker returns true if the entry is an S3 delete marker
// (a zero-content version entry with ExtDeleteMarkerKey set to "true").
func isDeleteMarker(entry *filer_pb.Entry) bool {
	if entry == nil || entry.Extended == nil {
		return false
	}
	return string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) == "true"
}

// syncDeleteMarker propagates a delete marker to the remote storage and
// persists a local sync marker so that replaying the same event is a no-op.
// Every version uploads to the object's key, so while a version under the
// marker holds a legal hold or retention the remote object can be its only
// remote copy: it is kept, and the marker stays unstamped for
// syncKeptDeleteMarker to retry.
func syncDeleteMarker(
	client remote_storage.RemoteStorageClient,
	filerClient filer_pb.FilerClient,
	message *filer_pb.EventNotification,
	dest *remote_pb.RemoteStorageLocation,
) error {
	var locked bool
	if err := filerClient.WithFilerClient(true, func(c filer_pb.SeaweedFilerClient) error {
		ctx, cancel := lookupContext()
		defer cancel()
		var err error
		locked, err = s3_objectlock.HasObjectsWithActiveLocks(ctx, c, message.NewParentPath)
		return err
	}); err != nil {
		return err
	}
	if !locked {
		var err error
		if locked, err = nullVersionLocked(filerClient, message.NewParentPath); err != nil {
			return err
		}
	}
	if locked {
		glog.V(0).Infof("keep %s: a version under the delete marker is locked", remote_storage.FormatLocation(dest))
		return nil
	}
	glog.V(0).Infof("delete (marker) %s", remote_storage.FormatLocation(dest))
	if err := deleteRemoteFile(client, dest); err != nil {
		return err
	}
	return updateLocalEntry(filerClient, message.NewParentPath, message.NewEntry, &filer_pb.RemoteEntry{
		StorageName: dest.Name,
		RemoteMtime: message.NewEntry.Attributes.GetMtime(),
	}, nil, nil)
}

// nullVersionLocked reports whether the null version of the key that versionsDir
// belongs to holds a legal hold or retention. It is the entry at the key itself,
// and its only copy can be the remote object that every version is written to.
func nullVersionLocked(filerClient filer_pb.FilerClient, versionsDir string) (locked bool, err error) {
	dir, name := util.FullPath(strings.TrimSuffix(versionsDir, s3_constants.VersionsFolder)).DirAndName()
	err = filerClient.WithFilerClient(false, func(c filer_pb.SeaweedFilerClient) error {
		ctx, cancel := lookupContext()
		defer cancel()
		// a fetch would import the remote object as the null version
		resp, err := filer_pb.LookupEntry(ctx, c, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name, SkipRemoteFetch: true})
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		locked = s3_objectlock.EntryHasActiveLock(resp.Entry, time.Now())
		return nil
	})
	if locked {
		glog.V(0).Infof("not writing back %s: the null version is locked", versionsDir)
	}
	return locked, err
}

// retryKeptVersion wraps process: after an update or delete that releases the
// lock of a null version, it also processes the latest version of the key, which
// nullVersionLocked kept from the remote. A directory entry can hold the null
// version of "dir" and of "dir/", with their versions in "dir.versions" and
// "dir/.versions".
func retryKeptVersion(filerClient filer_pb.FilerClient, process pb.ProcessMetadataFunc) pb.ProcessMetadataFunc {
	return func(resp *filer_pb.SubscribeMetadataResponse) error {
		if err := process(resp); err != nil {
			return err
		}
		message := resp.EventNotification
		if !releasesVersionLock(message.GetOldEntry(), message.GetNewEntry()) || filer.IsMetadataOnlyDelete(message.OldEntry) {
			return nil
		}
		if message.NewEntry != nil && (message.NewParentPath != resp.Directory || message.NewEntry.Name != message.OldEntry.Name || isStampOnlyUpdate(message)) {
			return nil
		}
		key := string(util.NewFullPath(resp.Directory, message.OldEntry.Name))
		if err := processLatestVersion(filerClient, process, resp, key+s3_constants.VersionsFolder); err != nil || !message.OldEntry.IsDirectory {
			return err
		}
		return processLatestVersion(filerClient, process, resp, key+"/"+s3_constants.VersionsFolder)
	}
}

// processLatestVersion processes the latest version in versionsDir, if it is newer
// than the null version whose change resp is.
func processLatestVersion(filerClient filer_pb.FilerClient, process pb.ProcessMetadataFunc, resp *filer_pb.SubscribeMetadataResponse, versionsDir string) error {
	message := resp.EventNotification
	dir, versionsFolder := util.FullPath(versionsDir).DirAndName()
	versions, err := currentEntry(filerClient, dir, versionsFolder)
	if err != nil || versions == nil {
		return err
	}
	if message.NewEntry != nil && string(versions.Extended[s3_constants.ExtNullVersionIsLatestKey]) == "true" {
		return nil
	}
	// A kept version can be stored before the folder names it as the latest:
	// the files tell.
	ctx, cancel := lookupContext()
	defer cancel()
	latestName, err := latestVersionFileName(ctx, filerClient, util.FullPath(versionsDir))
	if err != nil || latestName == "" {
		return err
	}
	latest, err := currentEntry(filerClient, versionsDir, latestName)
	if err != nil || latest == nil || isDeleteMarker(latest) && latest.RemoteEntry != nil {
		return err
	}
	if message.NewEntry != nil && s3_constants.LatestVersionFileName(versions.Extended) == "" &&
		message.NewEntry.GetAttributes().GetMtime() > latest.GetAttributes().GetMtime() {
		return nil // the null version is the latest
	}
	return process(&filer_pb.SubscribeMetadataResponse{
		Directory:         versionsDir,
		EventNotification: &filer_pb.EventNotification{NewEntry: latest, NewParentPath: versionsDir, Signatures: message.Signatures},
		TsNs:              resp.TsNs,
		MutationTsNs:      resp.MutationTsNs,
	})
}

// syncKeptDeleteMarker retries the delete of the latest delete marker in
// versionsDir that syncDeleteMarker kept for a locked version.
func syncKeptDeleteMarker(
	client remote_storage.RemoteStorageClient,
	filerClient filer_pb.FilerClient,
	versionsDir string,
	dest *remote_pb.RemoteStorageLocation,
) error {
	dir, name := util.FullPath(versionsDir).DirAndName()
	versionsEntry, err := currentEntry(filerClient, dir, name)
	if err != nil || versionsEntry == nil {
		return err
	}
	markerName := s3_constants.LatestVersionFileName(versionsEntry.Extended)
	if string(versionsEntry.Extended[s3_constants.ExtLatestVersionIsDeleteMarker]) != "true" || markerName == "" {
		return nil
	}
	marker, err := currentEntry(filerClient, versionsDir, markerName)
	if err != nil || !isDeleteMarker(marker) || marker.RemoteEntry != nil {
		return err
	}
	return syncDeleteMarker(client, filerClient, &filer_pb.EventNotification{NewParentPath: versionsDir, NewEntry: marker}, dest)
}

// releasesVersionLock reports an update or delete of a version that carried a
// legal hold or retention and holds no active lock afterwards.
func releasesVersionLock(oldEntry, newEntry *filer_pb.Entry) bool {
	if oldEntry == nil || isDeleteMarker(oldEntry) {
		return false
	}
	hold := strings.TrimSpace(strings.ToUpper(string(oldEntry.Extended[s3_constants.ExtLegalHoldKey])))
	if hold != s3_constants.LegalHoldOn && len(oldEntry.Extended[s3_constants.ExtObjectLockModeKey]) == 0 {
		return false
	}
	return !s3_objectlock.EntryHasActiveLock(newEntry, time.Now())
}

// isVersionFile reports whether entry, in a .versions folder, is a version the
// S3 gateway stored.
func isVersionFile(entry *filer_pb.Entry) bool {
	return filer.IsVersionFile(entry.Name, entry.Extended)
}

// isVersionedPath returns true if the entry in dir is an internal
// versioning path (.versions directory or a version file inside it).
// These paths are SeaweedFS-internal and must not be synced to remote
// storage as-is, because the remote S3 endpoint may apply its own
// versioning, leading to double-versioned paths.
//
// For directories: matches only when the entry name ends with the
// VersionsFolder suffix (e.g. "file.xml.versions").
// For files: matches only when the parent directory ends with
// VersionsFolder and the entry is a stored version.
func isVersionedPath(dir string, entry *filer_pb.Entry) bool {
	if !strings.HasPrefix(dir, "/buckets/") {
		return false
	}
	if entry.IsDirectory {
		return strings.HasSuffix(entry.Name, s3_constants.VersionsFolder)
	}
	return strings.HasSuffix(dir, s3_constants.VersionsFolder) && isVersionFile(entry)
}

// rewriteVersionedSourcePath rewrites an internal versioning path to the
// original S3 object key. When a file is uploaded to a versioned bucket,
// SeaweedFS stores it internally as:
//
//	/buckets/{bucket}/{key}.versions/v_{versionId}
//
// This function strips the ".versions/v_{versionId}" suffix and returns
// the original parent directory and object name, so the remote destination
// points to the logical S3 key rather than the internal version storage path.
//
// Returns (newDir, newName, true) if the path was rewritten, or
// (dir, name, false) if the entry is not a stored version.
func rewriteVersionedSourcePath(dir string, entry *filer_pb.Entry) (string, string, bool) {
	name := entry.Name
	if !strings.HasPrefix(dir, "/buckets/") {
		return dir, name, false
	}
	if !strings.HasSuffix(dir, s3_constants.VersionsFolder) {
		return dir, name, false
	}
	if !isVersionFile(entry) {
		return dir, name, false
	}
	// dir  = "/buckets/bucket/path/to/file.xml.versions"
	// name = "v_abc123"
	// Original object: dir without ".versions" suffix → "/buckets/bucket/path/to/file.xml"
	originalObjectPath := dir[:len(dir)-len(s3_constants.VersionsFolder)]
	lastSlash := strings.LastIndex(originalObjectPath, "/")
	if lastSlash < 0 {
		return dir, name, false
	}
	newDir := originalObjectPath[:lastSlash]
	if lastSlash == 0 {
		newDir = "/"
	}
	return newDir, originalObjectPath[lastSlash+1:], true
}
