package shell

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"os"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/remote_storage"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

type MetadataCacheStrategy string

const (
	MetadataCacheEager MetadataCacheStrategy = "eager"
	MetadataCacheLazy  MetadataCacheStrategy = "lazy"
)

func init() {
	Commands = append(Commands, &commandRemoteMount{})
}

type commandRemoteMount struct {
}

func (c *commandRemoteMount) Name() string {
	return "remote.mount"
}

func (c *commandRemoteMount) Help() string {
	return `mount remote storage and optionally pull its metadata

	# assume a remote storage is configured to name "cloud1"
	remote.configure -name=cloud1 -type=s3 -s3.access_key=xxx -s3.secret_key=yyy

	# mount and pull one bucket (full upfront metadata sync)
	remote.mount -dir=/xxx -remote=cloud1/bucket
	# mount without upfront sync; metadata is fetched lazily on access
	remote.mount -dir=/xxx -remote=cloud1/bucket -metadataStrategy=lazy
	# mount and pull one directory in the bucket
	remote.mount -dir=/xxx -remote=cloud1/bucket/dir1
	# mount with on-demand directory listing cached for 5 minutes
	remote.mount -dir=/xxx -remote=cloud1/bucket -listingCacheTTL=300
	# mount as a streaming source: reads go to the remote instead of waiting for the local cache
	remote.mount -dir=/xxx -remote=cloud1/bucket -cacheWait=0

	# after mount, start a separate process to write updates to remote storage
	weed filer.remote.sync -filer=<filerHost>:<filerPort> -dir=/xxx

`
}

func (c *commandRemoteMount) HasTag(CommandTag) bool {
	return false
}

func (c *commandRemoteMount) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	remoteMountCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)

	dir := remoteMountCommand.String("dir", "", "a directory in filer")
	nonEmpty := remoteMountCommand.Bool("nonempty", false, "allows the mounting over a non-empty directory")
	metadataStrategy := remoteMountCommand.String("metadataStrategy", string(MetadataCacheEager), "lazy: skip upfront metadata pull; eager: full metadata pull (default)")
	remote := remoteMountCommand.String("remote", "", "a directory in remote storage, ex. <storageName>/<bucket>/path/to/dir")
	listingCacheTTL := remoteMountCommand.Int("listingCacheTTL", 0, "seconds to cache remote directory listings (0 = disabled)")
	cacheWait := remoteMountCommand.Duration("cacheWait", -1, "how long a read of an uncached object waits for the local cache, ex. 0 or 500ms (default: by object size)")

	if err = remoteMountCommand.Parse(args); err != nil {
		return err
	}

	if *dir == "" {
		_, err = listExistingRemoteStorageMounts(commandEnv, writer)
		return err
	}

	// find configuration for remote storage
	remoteConf, err := filer.ReadRemoteStorageConf(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress(), remote_storage.ParseLocationName(*remote), commandEnv.option.FilerTokenSource)
	if err != nil {
		return fmt.Errorf("find configuration for %s: %v", *remote, err)
	}

	remoteStorageLocation, err := remote_storage.ParseRemoteLocation(remoteConf.Type, *remote)
	if err != nil {
		return err
	}
	remoteStorageLocation.ListingCacheTtlSeconds = int32(*listingCacheTTL)
	if *cacheWait >= 0 {
		waitMs := cacheWait.Milliseconds()
		if waitMs > math.MaxInt32 {
			return fmt.Errorf("cacheWait %v is too long", *cacheWait)
		}
		// truncating to 0 would read as "never wait" instead of the asked-for wait
		if waitMs == 0 && *cacheWait > 0 {
			return fmt.Errorf("cacheWait %v is shorter than 1ms", *cacheWait)
		}
		remoteStorageLocation.CacheWaitMs = proto.Int32(int32(waitMs))
	}

	strategy := MetadataCacheStrategy(strings.ToLower(*metadataStrategy))
	if strategy != MetadataCacheLazy && strategy != MetadataCacheEager {
		return fmt.Errorf("metadataStrategy must be %s or %s, got %q", MetadataCacheLazy, MetadataCacheEager, *metadataStrategy)
	}
	remoteStorageLocation.LazyMetadata = strategy == MetadataCacheLazy

	if err = ensureMountDirectory(commandEnv, *dir, *nonEmpty, remoteConf); err != nil {
		return fmt.Errorf("mount setup: %w", err)
	}

	if strategy == MetadataCacheEager {
		if err = pullMetadata(commandEnv, writer, util.FullPath(*dir), remoteStorageLocation, util.FullPath(*dir), remoteConf, false, false); err != nil {
			return fmt.Errorf("cache metadata: %w", err)
		}
	}

	// store a mount configuration in filer
	if err = insertMountMapping(commandEnv, *dir, remoteStorageLocation); err != nil {
		return fmt.Errorf("save mount mapping: %w", err)
	}

	saveMountSyncOffset(commandEnv, writer, *dir)

	return nil
}

// aheadOfClock covers the half a second by which a filer may stamp changes ahead
// of its clock, to keep up with its peers.
const aheadOfClock = time.Second

// insertMountMapping mounts dir as of now by the clock of the filer, which
// stamps the changes in dir too: filer.remote.sync deletes nothing in the remote
// for one from before.
func insertMountMapping(commandEnv *CommandEnv, dir string, location *remote_pb.RemoteStorageLocation) error {
	if err := commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		pong, err := client.Ping(context.Background(), &filer_pb.PingRequest{})
		location.MountedAtNs = pong.GetStartTimeNs() + int64(aheadOfClock)
		return err
	}); err != nil {
		return fmt.Errorf("ask the filer for its time: %w", err)
	}
	return filer.InsertMountMapping(commandEnv, dir, location)
}

// saveMountSyncOffset saves the directory's creation time as its sync
// offset, where filer.remote.sync starts a mount without one, so -allMounts
// need not wait for it. An offset already saved, by remote.unmount for a
// remount, is kept. A failure only warns: the mount is saved, and
// filer.remote.sync starts it from the same creation time after its wait.
func saveMountSyncOffset(commandEnv *CommandEnv, writer io.Writer, dir string) {
	err := saveMountSyncOffsetWith(func() (int64, error) {
		return remote_storage.GetSyncOffset(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress(), dir, commandEnv.option.FilerTokenSource)
	}, func() (int64, error) {
		entry, _, _, err := filer_pb.GetEntry(context.Background(), commandEnv, util.FullPath(dir))
		if err != nil {
			return 0, err
		}
		return entry.GetAttributes().GetCrtime(), nil
	}, func(ts int64) error {
		return remote_storage.SetSyncOffset(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress(), dir, ts, commandEnv.option.FilerTokenSource)
	}, dir)
	if err != nil {
		fmt.Fprintf(writer, "warning: mounted %s, but %v\n", dir, err)
	}
}

func saveMountSyncOffsetWith(read func() (int64, error), crtime func() (int64, error), write func(ts int64) error, dir string) error {
	saved, err := read()
	if err != nil {
		return fmt.Errorf("read remote.sync offset for %s: %v", dir, err)
	}
	if saved > 0 {
		return nil
	}
	created, err := crtime()
	if err != nil {
		return fmt.Errorf("look up %s: %v", dir, err)
	}
	if created <= 0 {
		return nil
	}
	if err = write(time.Unix(created, 0).UnixNano()); err != nil {
		return fmt.Errorf("save remote.sync offset for %s: %v", dir, err)
	}
	return nil
}

func listExistingRemoteStorageMounts(commandEnv *CommandEnv, writer io.Writer) (mappings *remote_pb.RemoteStorageMapping, err error) {

	// read current mapping
	mappings, err = filer.ReadMountMappings(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress(), commandEnv.option.FilerTokenSource)
	if err != nil {
		return mappings, err
	}

	jsonPrintln(writer, mappings)

	return

}

func jsonPrintln(writer io.Writer, message proto.Message) error {
	return filer.ProtoToText(writer, message)
}

func ensureMountDirectory(commandEnv *CommandEnv, dir string, nonEmpty bool, remoteConf *remote_pb.RemoteConf) error {
	return commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		parent, name := util.FullPath(dir).DirAndName()
		_, lookupErr := filer_pb.LookupEntry(context.Background(), client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: parent,
			Name:      name,
		})
		if lookupErr != nil {
			if errors.Is(lookupErr, filer_pb.ErrNotFound) {
				createErr := filer_pb.CreateEntry(context.Background(), client, &filer_pb.CreateEntryRequest{
					Directory: parent,
					Entry: &filer_pb.Entry{
						Name:        name,
						IsDirectory: true,
						Attributes: &filer_pb.FuseAttributes{
							Mtime:    time.Now().Unix(),
							Crtime:   time.Now().Unix(),
							FileMode: uint32(0755 | os.ModeDir),
						},
						RemoteEntry: &filer_pb.RemoteEntry{
							StorageName: remoteConf.Name,
						},
					},
				})
				return createErr
			}
			return lookupErr
		}

		mountToDirIsEmpty := true
		listErr := filer_pb.SeaweedList(context.Background(), client, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
			mountToDirIsEmpty = false
			return nil
		}, "", false, 1)

		if listErr != nil {
			return fmt.Errorf("list %s: %v", dir, listErr)
		}

		if !mountToDirIsEmpty {
			if !nonEmpty {
				return fmt.Errorf("dir %s is not empty", dir)
			}
		}

		return nil
	})
}

// if an entry has synchronized metadata but has not synchronized content
//
//	entry.Attributes.FileSize == entry.RemoteEntry.RemoteSize
//	entry.Attributes.Mtime    == entry.RemoteEntry.RemoteMtime
//	entry.RemoteEntry.LastLocalSyncTsNs == 0
//
// if an entry has synchronized metadata but has synchronized content before
//
//	entry.Attributes.FileSize == entry.RemoteEntry.RemoteSize
//	entry.Attributes.Mtime    == entry.RemoteEntry.RemoteMtime
//	entry.RemoteEntry.LastLocalSyncTsNs > 0
//
// if an entry has synchronized metadata but has new updates
//
//	entry.Attributes.Mtime * 1,000,000,000    > entry.RemoteEntry.LastLocalSyncTsNs
//
// The entry is written only while the filer still holds existingEntry; stale
// reports that it changed since it was read, or that the remote has a version of
// it instead, and nothing was written.
func doSaveRemoteEntry(client filer_pb.SeaweedFilerClient, localDir string, existingEntry *filer_pb.Entry, remoteEntry *filer_pb.RemoteEntry) (stale bool, err error) {
	if versioned, err := filer.HasVersions(context.Background(), client, util.NewFullPath(localDir, existingEntry.Name)); versioned || err != nil {
		return versioned, err
	}
	readEntry := proto.Clone(existingEntry).(*filer_pb.Entry)
	existingEntry.RemoteEntry = remoteEntry
	existingEntry.Attributes.FileSize = uint64(remoteEntry.RemoteSize)
	existingEntry.Attributes.Mtime, existingEntry.Attributes.MtimeNs = remoteEntry.RemoteMtime, 0
	existingEntry.Attributes.Md5 = nil
	existingEntry.Attributes.TtlSec = 0 // Remote entries should not have TTL
	existingEntry.Extended = filer.MergeRemoteContentEncoding(remoteEntry, existingEntry.Extended)
	existingEntry.Chunks = nil
	existingEntry.Content = nil
	return updateEntryIfUnchanged(context.Background(), client, localDir, existingEntry, readEntry)
}
