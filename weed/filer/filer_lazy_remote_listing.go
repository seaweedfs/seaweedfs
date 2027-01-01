package filer

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"os"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

const xattrRemoteListingSyncedAt = "remote.listing.synced_at"

type lazyListContextKey struct{}

// maybeLazyListFromRemote populates the local filer store with entries from the
// remote storage backend for directory p if the following conditions hold:
//   - p is under a remote mount with listing_cache_ttl_seconds > 0
//   - the cached listing has expired (based on the per-mount TTL)
//
// When listing_cache_ttl_seconds is 0 (the default), lazy listing is disabled
// for that mount.
//
// On success it updates the directory's xattrRemoteListingSyncedAt extended
// attribute so subsequent calls within the TTL window are no-ops.
//
// Errors are logged and swallowed (availability over consistency).
func (f *Filer) maybeLazyListFromRemote(ctx context.Context, p util.FullPath) {
	// Prevent recursion: CreateEntry → FindEntry → doListDirectoryEntries → here
	if ctx.Value(lazyListContextKey{}) != nil {
		return
	}
	// Also respect the lazy-fetch guard to prevent mutual recursion
	if ctx.Value(lazyFetchContextKey{}) != nil {
		return
	}

	if f.RemoteStorage == nil || f.DisableRemoteLazyFetch {
		return
	}

	// The ptrie stores mount rules with trailing "/". When p is exactly the
	// mount directory (e.g. "/buckets/mybucket"), we must also try matching
	// with a trailing "/" so the trie recognizes the mount root.
	lookupPath := p
	mountDir, remoteLoc := f.RemoteStorage.FindMountDirectory(lookupPath)
	if remoteLoc == nil {
		lookupPath = util.FullPath(string(p) + "/")
		mountDir, remoteLoc = f.RemoteStorage.FindMountDirectory(lookupPath)
		if remoteLoc == nil {
			return
		}
	}

	// Lazy listing is opt-in: disabled when TTL is 0
	if remoteLoc.ListingCacheTtlSeconds <= 0 {
		return
	}

	// Only a listing that reads the remote waits for the startup tombstone
	// replay: it can last minutes (a log piece that is gone is retried).
	if done := f.remoteTombstonesDone.Load(); done != nil {
		select {
		case <-*done:
		case <-ctx.Done():
			return
		}
	}
	cacheTTL := time.Duration(remoteLoc.ListingCacheTtlSeconds) * time.Second

	// Check staleness: read the directory entry's extended attributes.
	// Use Store.FindEntry directly — we only need the local xattr, not lazy-fetch.
	dirEntry, _ := f.Store.FindEntry(ctx, p)
	if dirEntry != nil {
		if syncedAtStr, ok := dirEntry.Extended[xattrRemoteListingSyncedAt]; ok {
			if syncedAt, err := strconv.ParseInt(string(syncedAtStr), 10, 64); err == nil {
				if time.Since(time.Unix(syncedAt, 0)) < cacheTTL {
					return
				}
			}
		}
	}

	remoteConf, found := f.RemoteStorage.FindRemoteStorageConf(lookupPath)
	if !found {
		return
	}

	key := "list:" + string(p)
	f.lazyListGroup.Do(key, func() (interface{}, error) {
		client, clientErr := f.buildRemoteStorageClient(context.WithoutCancel(ctx), remoteConf)
		if clientErr != nil {
			glog.V(1).InfofCtx(ctx, "maybeLazyListFromRemote: reject %s: %v", p, clientErr)
			return nil, nil
		}
		startTime := time.Now()
		objectLoc := MapFullPathToRemoteStorageLocation(mountDir, remoteLoc, p)

		// Decouple from the caller's cancellation/deadline while preserving
		// trace/span values for distributed tracing.
		// What it writes is decided on these reads, so none goes to a replica.
		persistCtx := context.WithValue(WithPrimaryRead(context.WithoutCancel(ctx)), lazyListContextKey{}, true)
		persistCtx = context.WithValue(persistCtx, lazyFetchContextKey{}, true)

		// Entries listed under p must stay reachable by a walk from the mount
		// directory, the same reason the lazy fetch fills in missing parents.
		f.fetchMissingRemoteParents(context.WithoutCancel(ctx), mountDir, p)

		incomplete := false // a read of the store failed, so a child may be missing
		listErr := client.ListDirectory(persistCtx, objectLoc, func(dir string, name string, isDirectory bool, remoteEntry *filer_pb.RemoteEntry) error {
			childPath := p.Child(name)

			existingEntry, findErr := f.Store.FindEntry(persistCtx, childPath)
			if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
				glog.Warningf("maybeLazyListFromRemote: find %s: %v", childPath, findErr)
				incomplete = true
				return nil // skip this entry on transient store error
			}

			// Skip entries that exist locally without a RemoteEntry (local-only uploads).
			// A directory is listed without one, and so has nothing to merge: the entry
			// can be an object of the same name, which reads as zeros without its own.
			if existingEntry != nil && (existingEntry.Remote == nil || isDirectory) {
				return nil
			}

			deletedPath := childPath
			if isDirectory {
				deletedPath += "/" // the object of the same name can be deleted by itself
			}
			if existingEntry == nil && f.isRemoteDeletionPending(persistCtx, deletedPath, mountDir) {
				return nil
			}
			if !isDirectory && (existingEntry == nil || !SameRemoteObject(existingEntry.Remote, remoteEntry)) {
				versioned, err := f.HasVersions(persistCtx, childPath)
				if err != nil {
					glog.Warningf("maybeLazyListFromRemote: find versions of %s: %v", childPath, err)
					incomplete = true
				}
				if err != nil || versioned {
					return nil
				}
			}

			if existingEntry != nil {
				var staleCopy *Entry
				if !isDirectory && remoteEntry != nil {
					if HasLocalChangeToSync(existingEntry) {
						return nil
					}
					if SameRemoteObject(existingEntry.Remote, remoteEntry) {
						listed, stored := remoteEntry.RemoteContentEncoding, existingEntry.Remote.RemoteContentEncoding
						if listed == nil || (stored != nil && *stored == *listed) {
							return nil
						}
						// the same object with a newly reported encoding: keep the cache stamp
						stamped := proto.Clone(remoteEntry).(*filer_pb.RemoteEntry)
						stamped.LastLocalSyncTsNs = existingEntry.Remote.LastLocalSyncTsNs
						remoteEntry = stamped
					} else {
						if len(existingEntry.GetChunks()) > 0 || len(existingEntry.Content) > 0 {
							if len(existingEntry.HardLinkId) > 0 {
								// the other names share this copy
								return nil
							}
							if NeedsLocalCopy(existingEntry.ToProtoEntry()) {
								return nil
							}
							// the local copy is the previous remote object
							staleCopy = existingEntry.ShallowClone()
							existingEntry.Chunks = nil
							existingEntry.Content = nil
						}
						existingEntry.Extended = maps.Clone(existingEntry.Extended)
						existingEntry.ClearContentDigest()
					}
				}
				// Merge: update remote metadata while preserving local state
				// (Extended, Uid/Gid/Mode, etc.)
				existingEntry.Remote = remoteEntry
				if !isDirectory && remoteEntry != nil {
					if remoteEntry.RemoteMtime > 0 {
						existingEntry.Attr.Mtime = time.Unix(remoteEntry.RemoteMtime, 0)
					}
					existingEntry.Attr.FileSize = uint64(remoteEntry.RemoteSize)
					existingEntry.Extended = MergeRemoteContentEncoding(remoteEntry, existingEntry.Extended)
				}
				f.stampEntryCommitTsNs(existingEntry)
				if saveErr := f.Store.UpdateEntry(persistCtx, existingEntry); saveErr != nil {
					glog.Warningf("maybeLazyListFromRemote: update %s: %v", childPath, saveErr)
					f.releaseEntryCommitTsNs(existingEntry.CommitTsNs)
				} else if staleCopy != nil {
					f.DeleteChunks(persistCtx, childPath, staleCopy.GetChunks())
					f.NotifyUpdateEvent(persistCtx, staleCopy, existingEntry, true, false, nil)
				} else {
					f.releaseEntryCommitTsNs(existingEntry.CommitTsNs)
				}
			} else {
				// New entry not yet in local store
				var entry *Entry
				if isDirectory {
					now := time.Now()
					entry = &Entry{
						FullPath: childPath,
						Attr: Attr{
							Mtime:  now,
							Crtime: now,
							Mode:   os.ModeDir | 0755,
							Uid:    OS_UID,
							Gid:    OS_GID,
						},
					}
				} else {
					mtime := time.Now()
					if remoteEntry != nil && remoteEntry.RemoteMtime > 0 {
						mtime = time.Unix(remoteEntry.RemoteMtime, 0)
					}
					entry = &Entry{
						FullPath: childPath,
						Attr: Attr{
							Mtime:  mtime,
							Crtime: mtime,
							Mode:   0644,
							Uid:    OS_UID,
							Gid:    OS_GID,
						},
						Extended: MergeRemoteContentEncoding(remoteEntry, nil),
						Remote:   remoteEntry,
					}
					if remoteEntry != nil {
						entry.Attr.FileSize = uint64(remoteEntry.RemoteSize)
					}
				}
				if saveErr := f.CreateEntry(persistCtx, entry, nil, false, false, nil, true, f.MaxFilenameLength); saveErr != nil {
					glog.Warningf("maybeLazyListFromRemote: persist %s: %v", childPath, saveErr)
				} else if f.isRemoteDeletionPending(persistCtx, deletedPath, mountDir) {
					// a delete landed between the check above and the insert
					f.retractLazyRemoteEntry(persistCtx, entry)
				}
			}
			return nil
		})
		if listErr != nil {
			glog.Warningf("maybeLazyListFromRemote: list %s: %v", p, listErr)
			return nil, nil // swallow error
		}
		if incomplete {
			return nil, nil // the next listing tries again
		}

		// Update the synced_at timestamp on the directory entry
		f.updateDirectoryListingSyncedAt(persistCtx, p, startTime)

		return nil, nil
	})
}

func (f *Filer) updateDirectoryListingSyncedAt(ctx context.Context, p util.FullPath, syncTime time.Time) {
	dirEntry, findErr := f.Store.FindEntry(ctx, p)
	if findErr != nil && !errors.Is(findErr, filer_pb.ErrNotFound) {
		glog.Warningf("maybeLazyListFromRemote: find dir %s: %v", p, findErr)
		return
	}
	if errors.Is(findErr, filer_pb.ErrNotFound) {
		// Directory doesn't exist yet, create it
		now := time.Now()
		dirEntry = &Entry{
			FullPath: p,
			Attr: Attr{
				Mtime:  now,
				Crtime: now,
				Mode:   os.ModeDir | 0755,
				Uid:    OS_UID,
				Gid:    OS_GID,
			},
		}
		if dirEntry.Extended == nil {
			dirEntry.Extended = make(map[string][]byte)
		}
		dirEntry.Extended[xattrRemoteListingSyncedAt] = []byte(fmt.Sprintf("%d", syncTime.Unix()))
		if saveErr := f.CreateEntry(ctx, dirEntry, nil, false, false, nil, false, f.MaxFilenameLength); saveErr != nil {
			glog.Warningf("maybeLazyListFromRemote: create dir synced_at for %s: %v", p, saveErr)
		}
		return
	}
	if dirEntry.Extended == nil {
		dirEntry.Extended = make(map[string][]byte)
	}
	dirEntry.Extended[xattrRemoteListingSyncedAt] = []byte(fmt.Sprintf("%d", syncTime.Unix()))
	f.stampEntryCommitTsNs(dirEntry)
	if saveErr := f.Store.UpdateEntry(ctx, dirEntry); saveErr != nil {
		glog.Warningf("maybeLazyListFromRemote: update synced_at for %s: %v", p, saveErr)
	}
	f.releaseEntryCommitTsNs(dirEntry.CommitTsNs)
}

// HasLocalChangeToSync reports a remote-backed file holding a local write,
// or a truncate, that filer.remote.sync has not uploaded yet.
func HasLocalChangeToSync(entry *Entry) bool {
	if len(entry.GetChunks()) == 0 && len(entry.Content) == 0 {
		return entry.FileSize != uint64(entry.Remote.RemoteSize)
	}
	syncedTsNs := entry.Remote.LastLocalSyncTsNs
	if syncedTsNs <= 0 {
		return true
	}
	// A cached copy has the whole-second mtime of the remote, whose clock can
	// be ahead; a local write keeps its nanoseconds.
	return syncedTsNs < entry.Mtime.UnixNano() && !entry.Mtime.Equal(time.Unix(entry.Remote.RemoteMtime, 0))
}
