package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage/yandex"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandRemoteCache{})
}

type commandRemoteCache struct {
}

func (c *commandRemoteCache) Name() string {
	return "remote.cache"
}

func (c *commandRemoteCache) Help() string {
	return `comprehensive synchronization and caching between local and remote storage

	# assume a remote storage is configured to name "cloud1"
	remote.configure -name=cloud1 -type=s3 -s3.access_key=xxx -s3.secret_key=yyy
	# mount and pull one bucket
	remote.mount -dir=/xxx -remote=cloud1/bucket

	# comprehensive sync and cache: update metadata, cache content, and remove deleted files
	remote.cache -dir=/xxx                                # sync metadata, cache content, and remove deleted files (default)
	remote.cache -dir=/xxx -cacheContent=false            # sync metadata and cleanup only, no caching
	remote.cache -dir=/xxx -deleteLocalExtra=false        # skip removal of local files missing from remote
	remote.cache -dir=/xxx -concurrent=32                 # with custom file-level concurrency
	remote.cache -dir=/xxx -chunkConcurrency=16           # parallel chunk downloads per file (0 = server default 8)
	remote.cache -dir=/xxx -downloadConcurrency=10        # S3 multipart download concurrency per chunk (0 = server default 5)
	remote.cache -dir=/xxx -include=*.pdf                 # only sync PDF files
	remote.cache -dir=/xxx -exclude=*.tmp                 # exclude temporary files
	remote.cache -dir=/xxx -dryRun=true                   # show what would be done without making changes
	remote.cache -dir=/xxx/some/file                      # only this file

	This command will:
	1. Synchronize metadata from remote storage
	2. Cache file content from remote by default
	3. Remove local files that no longer exist on remote by default (use -deleteLocalExtra=false to disable)

	Files that were written locally and are not uploaded yet stay as they are.

	This is designed to run regularly. So you can add it to some cronjob.

`
}

func (c *commandRemoteCache) HasTag(CommandTag) bool {
	return false
}

func (c *commandRemoteCache) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	remoteCacheCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)

	dir := remoteCacheCommand.String("dir", "", "a directory or a file in filer")
	cache := remoteCacheCommand.Bool("cacheContent", true, "cache file content from remote")
	deleteLocalExtra := remoteCacheCommand.Bool("deleteLocalExtra", true, "delete local files that no longer exist on remote")
	concurrency := remoteCacheCommand.Int("concurrent", 16, "concurrent file operations")
	chunkConcurrency := remoteCacheCommand.Int("chunkConcurrency", 0, "parallel chunk downloads per file (0 = server default 8)")
	downloadConcurrency := remoteCacheCommand.Int("downloadConcurrency", 0, "S3 multipart download concurrency per chunk (0 = server default 5)")
	dryRun := remoteCacheCommand.Bool("dryRun", false, "show what would be done without making changes")
	fileFiler := newFileFilter(remoteCacheCommand)

	if err = remoteCacheCommand.Parse(args); err != nil {
		return err
	}

	if *dir == "" {
		return fmt.Errorf("need to specify -dir option")
	}
	if *chunkConcurrency < 0 || *chunkConcurrency > math.MaxInt32 {
		return fmt.Errorf("chunkConcurrency must be between 0 and %d", math.MaxInt32)
	}
	if *downloadConcurrency < 0 || *downloadConcurrency > math.MaxInt32 {
		return fmt.Errorf("downloadConcurrency must be between 0 and %d", math.MaxInt32)
	}

	mappings, localMountedDir, remoteStorageMountedLocation, remoteStorageConf, detectErr := detectMountInfo(commandEnv, writer, *dir)
	if detectErr != nil {
		jsonPrintln(writer, mappings)
		return detectErr
	}

	// perform comprehensive sync
	return c.doComprehensiveSync(commandEnv, writer, util.FullPath(localMountedDir), remoteStorageMountedLocation, util.FullPath(*dir), remoteStorageConf, *cache, *deleteLocalExtra, *concurrency, int32(*chunkConcurrency), int32(*downloadConcurrency), *dryRun, fileFiler)
}

func (c *commandRemoteCache) doComprehensiveSync(commandEnv *CommandEnv, writer io.Writer, localMountedDir util.FullPath, remoteMountedLocation *remote_pb.RemoteStorageLocation, dirToSync util.FullPath, remoteConf *remote_pb.RemoteConf, shouldCache bool, deleteLocalExtra bool, concurrency int, chunkConcurrency int32, downloadConcurrency int32, dryRun bool, fileFilter *FileFilter) error {

	// visit remote storage
	remoteStorage, err := remote_storage.GetRemoteStorage(remoteConf)
	if err != nil {
		return err
	}

	// dirToSync can be a file, which the filer imports if only the remote has it
	fileToSync := util.NormalizePath(string(dirToSync))
	fileEntry, err := lookupLocalEntry(commandEnv, fileToSync, dryRun)
	if err != nil {
		return fmt.Errorf("failed to lookup %s: %w", fileToSync, err)
	}

	remote := filer.MapFullPathToRemoteStorageLocation(localMountedDir, remoteMountedLocation, dirToSync)
	remote.Path = strings.TrimSuffix(remote.Path, "/")

	// Step 1: Collect all local files, then all remote files. In the other order, a
	// file that is written and uploaded in between looks gone from the remote, or
	// has an older version there.
	localFiles := make(map[string]*filer_pb.Entry)
	remoteFiles := make(map[string]*filer_pb.RemoteEntry)
	isFile := isRemoteBackedFile(fileEntry)
	var statErr error
	if isFile {
		localFiles[string(fileToSync)] = fileEntry
		remoteEntry, err := remoteStorage.StatFile(remote)
		if err != nil {
			return fmt.Errorf("failed to stat %s on the remote: %w", fileToSync, err)
		}
		remoteFiles[string(fileToSync)] = remoteEntry
	} else if fileEntry == nil && remote.Path != "" {
		// a dry run, or a filer with -remoteLazyFetch=false, imports nothing on lookup;
		// the root of a bucket is a directory
		remoteEntry, err := remoteStorage.StatFile(remote)
		if err == nil && remoteEntry != nil {
			remoteFiles[string(fileToSync)] = remoteEntry
			isFile = true
		} else if err != nil && !errors.Is(err, remote_storage.ErrRemoteObjectNotFound) && !errors.Is(err, yandex.ErrDirectory) {
			statErr = err // a remote may deny the stat and still allow the listing
		}
	}
	if !isFile && (fileEntry == nil || fileEntry.IsDirectory) {
		// a path below the root that the filer does not know has nothing to list, and
		// listing it makes a -listingCacheTTL mount create a directory there
		if fileEntry != nil || remote.Path == "" {
			err = recursivelyTraverseDirectory(commandEnv, dirToSync, func(dir util.FullPath, entry *filer_pb.Entry) bool {
				if isRemoteBackedFile(entry) { // only consider files that are part of remote mount
					fullPath := string(dir.Child(entry.Name))
					localFiles[fullPath] = entry
				}
				return true
			})
			if err != nil {
				return fmt.Errorf("failed to traverse local directory: %w", err)
			}
		}

		listed := false
		// Traverse lists by key prefix: without the slash, /dir also finds /dir2/file
		remote.Path += "/"
		err = remoteStorage.Traverse(remote, func(remoteDir, name string, isDirectory bool, remoteEntry *filer_pb.RemoteEntry) error {
			listed = true
			if name == "" {
				return nil // the marker object of a directory
			}
			localDir := filer.MapRemoteStorageLocationPathToFullPath(localMountedDir, remoteMountedLocation, remoteDir)
			fullPath := string(localDir.Child(name))
			remoteFiles[fullPath] = remoteEntry
			return nil
		})
		if err != nil {
			return fmt.Errorf("failed to traverse remote storage: %w", err)
		}
		if !listed && statErr != nil {
			return fmt.Errorf("failed to stat %s on the remote: %w", fileToSync, statErr)
		}
	}

	fmt.Fprintf(writer, "Found %d files/directories in remote storage\n", len(remoteFiles))
	fmt.Fprintf(writer, "Found %d files/directories in local storage\n", len(localFiles))

	// Step 2: Determine actions needed
	var filesToDelete []string
	var filesToUpdate []string
	var filesToCache []string

	// Find files to delete (exist locally but not remotely) - only if deleteLocalExtra is enabled
	if deleteLocalExtra {
		for localPath, localEntry := range localFiles {
			if _, exists := remoteFiles[localPath]; !exists && !hasLocalChange(localEntry) {
				filesToDelete = append(filesToDelete, localPath)
			}
		}
	}

	// Find files to update/cache (exist remotely)
	for remotePath, remoteEntry := range remoteFiles {
		localEntry, exists := localFiles[remotePath]
		if exists && (hasLocalChange(localEntry) || filer.NeedsLocalCopy(localEntry)) {
			continue
		}
		if !exists ||
			!remote_storage.SameETag(localEntry.RemoteEntry.RemoteETag, remoteEntry.RemoteETag) ||
			localEntry.RemoteEntry.RemoteMtime < remoteEntry.RemoteMtime ||
			(remoteEntry.RemoteContentEncoding != nil &&
				localEntry.RemoteEntry.GetRemoteContentEncoding() != remoteEntry.GetRemoteContentEncoding()) {
			filesToUpdate = append(filesToUpdate, remotePath)
			crtime := remoteEntry.RemoteMtime
			if exists {
				crtime = localEntry.GetAttributes().GetCrtime()
			}
			// the entry as the update leaves it: no content cached
			localEntry = &filer_pb.Entry{
				Name: util.FullPath(remotePath).Name(),
				Attributes: &filer_pb.FuseAttributes{
					FileSize: uint64(remoteEntry.RemoteSize),
					Mtime:    remoteEntry.RemoteMtime,
					Crtime:   crtime,
				},
				RemoteEntry: remoteEntry,
			}
		}
		if shouldCache && shouldCacheToLocal(localEntry) && fileFilter.matches(localEntry) {
			filesToCache = append(filesToCache, remotePath)
		}
	}

	fmt.Fprintf(writer, "Actions needed: %d files to delete, %d files to update, %d files to cache\n",
		len(filesToDelete), len(filesToUpdate), len(filesToCache))

	if dryRun {
		fmt.Fprintf(writer, "DRY RUN - showing what would be done:\n")
		for _, path := range filesToDelete {
			fmt.Fprintf(writer, "DELETE: %s\n", path)
		}
		skipped := make(map[string]bool)
		for _, path := range filesToUpdate {
			// Listing the versions can write to the filer: go by what their folder says.
			folder, err := lookupLocalEntry(commandEnv, util.FullPath(path+s3_constants.VersionsFolder), true)
			if err != nil {
				return fmt.Errorf("failed to find versions of %s: %w", path, err)
			}
			if len(folder.GetExtended()[s3_constants.ExtLatestVersionFileNameKey]) > 0 || string(folder.GetExtended()[s3_constants.ExtNullVersionIsLatestKey]) == "true" {
				skipped[path] = true
				fmt.Fprintf(writer, "SKIP (has versions): %s\n", path)
				continue
			}
			fmt.Fprintf(writer, "UPDATE: %s\n", path)
		}
		for _, path := range filesToCache {
			if !skipped[path] {
				fmt.Fprintf(writer, "CACHE: %s\n", path)
			}
		}
		return nil
	}

	// Step 3: Execute actions
	return commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ctx := context.Background()

		// Delete files that no longer exist on remote (only if deleteLocalExtra is enabled)
		if deleteLocalExtra {
			for _, pathToDelete := range filesToDelete {
				fmt.Fprintf(writer, "Deleting %s... ", pathToDelete)

				dir, _ := util.FullPath(pathToDelete).DirAndName()
				kept, err := deleteLocalEntry(ctx, client, io.Discard, util.FullPath(dir), localFiles[pathToDelete])
				if err != nil {
					fmt.Fprintf(writer, "failed: %v\n", err)
					return err
				}
				if kept {
					fmt.Fprintf(writer, "skipped (changed since it was listed)\n")
					continue
				}
				fmt.Fprintf(writer, "done\n")
			}
		}

		// Update metadata for files that exist on remote. A file that fails does
		// not stop the others, but it fails the run.
		notUpdated := make(map[string]bool)
		var firstErr error
		failed := func(path, what string, err error) {
			fmt.Fprintf(writer, "failed to %s: %v\n", what, err)
			if firstErr == nil {
				firstErr = fmt.Errorf("failed to %s %s: %w", what, path, err)
			}
		}
		for _, pathToUpdate := range filesToUpdate {
			notUpdated[pathToUpdate] = true
			remoteEntry := remoteFiles[pathToUpdate]
			localDir, name := util.FullPath(pathToUpdate).DirAndName()

			fmt.Fprintf(writer, "Updating metadata for %s... ", pathToUpdate)

			if listedEntry, listed := localFiles[pathToUpdate]; listed {
				// What replaced the listed entry since can be newer than remoteEntry
				stale, updateErr := doSaveRemoteEntry(client, string(localDir), listedEntry, remoteEntry)
				if stale {
					fmt.Fprintf(writer, "skipped (changed since it was listed)\n")
					continue
				}
				if updateErr != nil {
					failed(pathToUpdate, "update", updateErr)
					continue
				}
				delete(notUpdated, pathToUpdate)
				fmt.Fprintf(writer, "done\n")
				continue
			}

			// Check if file exists locally
			lookupResp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
				Directory: string(localDir),
				Name:      name,
			})

			if lookupErr != nil && !errors.Is(lookupErr, filer_pb.ErrNotFound) {
				failed(pathToUpdate, "lookup", lookupErr)
				continue
			}

			isDirectory := remoteEntry.RemoteSize == 0 && remoteEntry.RemoteMtime == 0
			if lookupErr != nil {
				if versioned, err := filer.HasVersions(ctx, client, util.FullPath(pathToUpdate)); err != nil {
					failed(pathToUpdate, "find versions of", err)
					continue
				} else if versioned {
					fmt.Fprintf(writer, "skipped (has versions)\n")
					continue
				}
				// Create new entry
				createErr := filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
					Directory: string(localDir),
					Entry: &filer_pb.Entry{
						Name:        name,
						IsDirectory: isDirectory,
						Attributes: &filer_pb.FuseAttributes{
							FileSize: uint64(remoteEntry.RemoteSize),
							Mtime:    remoteEntry.RemoteMtime,
							Crtime:   remoteEntry.RemoteMtime,
							FileMode: remoteEntryFileMode(isDirectory),
						},
						Extended:    filer.MergeRemoteContentEncoding(remoteEntry, nil),
						RemoteEntry: remoteEntry,
					},
					OExcl: true,
				})
				if errors.Is(createErr, filer_pb.ErrEntryAlreadyExists) {
					fmt.Fprintf(writer, "skipped (created since it was looked up)\n")
					continue
				}
				if createErr != nil {
					failed(pathToUpdate, "create", createErr)
					continue
				}
			} else {
				existingEntry := lookupResp.Entry
				if !isRemoteBackedFile(existingEntry) {
					// This is a local file or a directory, skip to avoid overwriting
					fmt.Fprintf(writer, "skipped (local file)\n")
					continue
				}

				if !remote_storage.Describes(existingEntry.RemoteEntry, remoteEntry) {
					// Not what the lookup imports, but uploaded since the listing
					fmt.Fprintf(writer, "skipped (created since the listing)\n")
					continue
				}
			}
			delete(notUpdated, pathToUpdate)
			fmt.Fprintf(writer, "done\n")
		}

		// Cache file content if requested
		if shouldCache && len(filesToCache) > 0 {
			fmt.Fprintf(writer, "Caching file content...\n")

			var wg sync.WaitGroup
			limitedConcurrentExecutor := util.NewLimitedConcurrentExecutor(concurrency)
			var executionErr error
			var execErrMu sync.Mutex

			for _, pathToCache := range filesToCache {
				if notUpdated[pathToCache] {
					continue
				}
				wg.Add(1)
				pathToCacheCopy := pathToCache // Capture for closure
				limitedConcurrentExecutor.Execute(func() {
					defer wg.Done()

					dir, name := util.FullPath(pathToCacheCopy).DirAndName()

					fmt.Fprintf(writer, "Caching %s... ", pathToCacheCopy)

					if _, err := filer.CacheRemoteObjectToLocalCluster(commandEnv, util.FullPath(dir), &filer_pb.Entry{Name: name}, chunkConcurrency, downloadConcurrency); err != nil {
						fmt.Fprintf(writer, "failed: %v\n", err)
						execErrMu.Lock()
						if executionErr == nil {
							executionErr = err
						}
						execErrMu.Unlock()
						return
					}
					fmt.Fprintf(writer, "done\n")
				})
			}

			wg.Wait()
			if executionErr != nil {
				return executionErr
			}
		}

		return firstErr
	})
}

// lookupLocalEntry returns the entry at path, or nil if there is none.
func lookupLocalEntry(commandEnv *CommandEnv, path util.FullPath, skipRemoteFetch bool) (entry *filer_pb.Entry, err error) {
	dir, name := path.DirAndName()
	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
			Directory:       dir,
			Name:            name,
			SkipRemoteFetch: skipRemoteFetch,
		})
		entry = resp.GetEntry()
		return err
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	return entry, err
}

func recursivelyTraverseDirectory(filerClient filer_pb.FilerClient, dirPath util.FullPath, visitEntry func(dir util.FullPath, entry *filer_pb.Entry) bool) (err error) {

	err = filer_pb.ReadDirAllEntries(context.Background(), filerClient, dirPath, "", func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory {
			if !visitEntry(dirPath, entry) {
				return nil
			}
			subDir := dirPath.Child(entry.Name)
			if err := recursivelyTraverseDirectory(filerClient, subDir, visitEntry); err != nil {
				return err
			}
		} else {
			if !visitEntry(dirPath, entry) {
				return nil
			}
		}
		return nil
	})
	return
}

// isRemoteBackedFile tells a file that mirrors a remote object from a local one
// and from a directory: remote.meta.sync marks its directories as remote-backed
// too, but a remote listing reports files only.
func isRemoteBackedFile(entry *filer_pb.Entry) bool {
	return entry.GetRemoteEntry() != nil && !entry.IsDirectory
}

func shouldCacheToLocal(entry *filer_pb.Entry) bool {
	if entry.IsDirectory {
		return false
	}
	if entry.RemoteEntry == nil {
		return false
	}
	if entry.RemoteEntry.LastLocalSyncTsNs == 0 && entry.RemoteEntry.RemoteSize > 0 {
		return true
	}
	return false
}

func mayHaveCachedToLocal(entry *filer_pb.Entry) bool {
	if entry.IsDirectory {
		return false
	}
	if entry.RemoteEntry == nil {
		return false // should not uncache an entry that is not in remote
	}
	if entry.RemoteEntry.LastLocalSyncTsNs > 0 {
		return true
	}
	return false
}
