package command

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/pb"

	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/super_block"
	"github.com/seaweedfs/seaweedfs/weed/util"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/storage"
)

var (
	s BackupOptions
)

type BackupOptions struct {
	master      *string
	server      *string // deprecated, for backward compatibility
	collection  *string
	dir         *string
	volumeId    *int
	ttl         *string
	replication *string
}

func init() {
	cmdBackup.Run = runBackup // break init cycle
	s.master = cmdBackup.Flag.String("master", "localhost:9333", "SeaweedFS master location")
	s.server = cmdBackup.Flag.String("server", "", "SeaweedFS master location (deprecated, use -master instead)")
	s.collection = cmdBackup.Flag.String("collection", "", "collection name, default is the same with origin")
	s.dir = cmdBackup.Flag.String("dir", ".", "directory to store volume data files")
	s.volumeId = cmdBackup.Flag.Int("volumeId", -1, "a volume id. The volume .dat and .idx files should already exist in the dir.")
	s.ttl = cmdBackup.Flag.String("ttl", "", `backup volume's time to live, format: 
				3m: 3 minutes
				4h: 4 hours
				5d: 5 days
				6w: 6 weeks
				7M: 7 months
				8y: 8 years
				default is the same with origin`)
	s.replication = cmdBackup.Flag.String("replication", "", "backup volume's replication, default is the same with origin")
}

var cmdBackup = &Command{
	UsageLine: "backup -dir=. -volumeId=234 -master=localhost:9333",
	Short:     "incrementally backup a volume to local folder",
	Long: `Incrementally backup volume data.

	It is expected that you use this inside a script, to loop through
	all possible volume ids that needs to be backup to local folder.

	The volume id does not need to exist locally or even remotely.
	This will help to backup future new volumes.

	Usually backing up is just copying the .dat (and .idx) files.
	But it's tricky to incrementally copy the differences.

	The complexity comes when there are multiple addition, deletion and compaction.
	This tool will handle them correctly and efficiently, avoiding unnecessary data transportation.

	When the local copy has to be copied again in full, the new copy is made
	next to it and replaces it only once it is complete, so this needs free
	space for one more copy of the volume.
  `,
}

// parseTTL parses the TTL from user input or volume stats.
// Returns (ttl, error, isFatal) where isFatal=true for invalid user input.
func parseTTL(userTTL string, statsTTL string) (*needle.TTL, error, bool) {
	if userTTL != "" {
		ttl, err := needle.ReadTTL(userTTL)
		if err != nil {
			// User-provided TTL is invalid - this is fatal
			return nil, fmt.Errorf("invalid user-provided ttl %s: %w", userTTL, err), true
		}
		return ttl, nil, false
	}

	ttl, err := needle.ReadTTL(statsTTL)
	if err != nil {
		return nil, fmt.Errorf("parsing ttl %s from stats: %w", statsTTL, err), false
	}
	return ttl, nil, false
}

// parseReplication parses the replication from user input or volume stats.
// Returns (replication, error, isFatal) where isFatal=true for invalid user input.
func parseReplication(userReplication string, statsReplication string) (*super_block.ReplicaPlacement, error, bool) {
	if userReplication != "" {
		replication, err := super_block.NewReplicaPlacementFromString(userReplication)
		if err != nil {
			// User-provided replication is invalid - this is fatal
			return nil, fmt.Errorf("invalid user-provided replication %s: %w", userReplication, err), true
		}
		return replication, nil, false
	}

	replication, err := super_block.NewReplicaPlacementFromString(statsReplication)
	if err != nil {
		return nil, fmt.Errorf("parsing replication %s from stats: %w", statsReplication, err), false
	}
	return replication, nil, false
}

// backupFromLocation attempts to backup a volume from a specific volume server location.
// Returns (error, isFatal) where isFatal=true means the error is due to invalid user input
// and should not be retried with other locations.
func backupFromLocation(volumeServer pb.ServerAddress, grpcDialOption grpc.DialOption, vid needle.VolumeId) (error, bool) {
	stats, err := operation.GetVolumeSyncStatus(volumeServer, grpcDialOption, uint32(vid))
	if err != nil {
		return fmt.Errorf("getting volume status: %w", err), false
	}

	// Parse TTL
	ttl, err, isFatal := parseTTL(*s.ttl, stats.Ttl)
	if err != nil {
		return err, isFatal
	}

	// Parse replication
	replication, err, isFatal := parseReplication(*s.replication, stats.Replication)
	if err != nil {
		return err, isFatal
	}

	ver := needle.Version(stats.Version)

	// Without -collection the files are named for the volume's own collection,
	// unless an earlier run left a copy named by the id alone.
	collection := *s.collection
	if collection == "" {
		if err := storage.ReconcileCompactState(*s.dir, "", vid); err != nil {
			return fmt.Errorf("finishing an interrupted commit: %w", err), false
		}
		if !util.FileExists(storage.VolumeFileName(*s.dir, "", int(vid)) + ".dat") {
			collection = stats.Collection
			if name := collection + "_"; filepath.Base(name) != name {
				return fmt.Errorf("collection %q reported by the volume server is no part of a file name", collection), false
			}
		}
	}

	// Create or load the volume
	if err := storage.ReconcileCompactState(*s.dir, collection, vid); err != nil {
		return fmt.Errorf("finishing an interrupted commit: %w", err), false
	}
	base := storage.VolumeFileName(*s.dir, collection, int(vid))
	if err := removeRebuildDir(base+".rebuild", filepath.Base(base)); err != nil {
		glog.Warningf("clearing an interrupted rebuild: %v", err)
	}
	v, err := storage.NewVolume(*s.dir, *s.dir, collection, vid, storage.NeedleMapInMemory, replication, ttl, 0, ver, 0, 0)
	if err != nil {
		return fmt.Errorf("creating or reading volume: %w", err), false
	}

	// A quarantined or partly copied local copy is not trusted, so it is copied again in full.
	rebuild := v.UnavailableError() != nil || util.FileExists(base+".note")

	// Handle compaction if needed
	if !rebuild && v.SuperBlock.CompactionRevision < uint16(stats.CompactRevision) {
		if err = v.CompactByIndex(nil); err != nil {
			v.Close()
			return fmt.Errorf("compacting volume: %w", err), false
		}
		if err = v.CommitCompact(); err != nil {
			v.Close()
			return fmt.Errorf("committing compaction: %w", err), false
		}
		v.SuperBlock.CompactionRevision = uint16(stats.CompactRevision)
		if _, err = v.DataBackend.WriteAt(v.SuperBlock.Bytes(), 0); err != nil {
			v.Close()
			return fmt.Errorf("writing superblock: %w", err), false
		}
	}

	datSize, _, _ := v.FileStat()

	// If local volume is larger than remote, rebuild it
	if rebuild || datSize > stats.TailOffset {
		err = rebuildVolume(v, volumeServer, grpcDialOption, replication, ttl, ver, uint16(stats.CompactRevision))
	} else {
		err = v.IncrementalBackup(volumeServer, grpcDialOption)
		if err != nil && status.Code(err) == codes.FailedPrecondition {
			// The local copy is not a prefix of this replica's records; rebuild it.
			err = rebuildVolume(v, volumeServer, grpcDialOption, replication, ttl, ver, uint16(stats.CompactRevision))
		}
	}
	v.Close()
	if err != nil {
		return fmt.Errorf("incremental backup: %w", err), false
	}
	return nil, false
}

// rebuildVolume makes a full copy of the volume beside v and replaces v with
// it only once it is complete, so v stays readable if the copy fails.
func rebuildVolume(v *storage.Volume, volumeServer pb.ServerAddress, grpcDialOption grpc.DialOption, replication *super_block.ReplicaPlacement, ttl *needle.TTL, ver needle.Version, compactRevision uint16) error {
	dir := v.DataFileName() + ".rebuild"
	name := filepath.Base(v.DataFileName())
	if err := removeRebuildDir(dir, name); err != nil {
		return err
	}
	if err := os.Mkdir(dir, 0755); err != nil {
		return err
	}
	defer removeRebuildDir(dir, name)

	rebuilt, err := storage.NewVolume(dir, dir, v.Collection, v.Id, storage.NeedleMapInMemory, replication, ttl, 0, ver, 0, 0)
	if err != nil {
		return fmt.Errorf("creating volume: %w", err)
	}
	if err = rebuilt.IncrementalBackup(volumeServer, grpcDialOption); err != nil {
		rebuilt.Close()
		return err
	}
	// A rebuilt copy starts at compaction revision zero; adopt the source's
	// revision or the next run compacts it in key order and diverges again.
	rebuilt.SuperBlock.CompactionRevision = compactRevision
	if _, err = rebuilt.DataBackend.WriteAt(rebuilt.SuperBlock.Bytes(), 0); err != nil {
		rebuilt.Close()
		return fmt.Errorf("writing superblock: %w", err)
	}
	return v.ReplaceWith(rebuilt)
}

// removeRebuildDir removes dir and the files a rebuild leaves in it, and fails
// rather than remove anything else.
func removeRebuildDir(dir, name string) error {
	if fi, err := os.Lstat(dir); os.IsNotExist(err) {
		return nil
	} else if err != nil {
		return err
	} else if !fi.IsDir() {
		return fmt.Errorf("%s is not a directory", dir)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return err
	}
	for _, e := range entries {
		n := e.Name()
		if !e.Type().IsRegular() || n != name+".dat" && n != name+".idx" && n != name+".vif" && !strings.HasPrefix(n, name+".vif.tmp.") {
			return fmt.Errorf("%s holds %s, which a rebuild does not make", dir, n)
		}
	}
	for _, e := range entries {
		if err := os.Remove(filepath.Join(dir, e.Name())); err != nil && !os.IsNotExist(err) {
			return err
		}
	}
	return os.Remove(dir)
}

func runBackup(cmd *Command, args []string) bool {

	*s.dir = util.ResolvePath(*s.dir)
	util.LoadSecurityConfiguration()
	grpcDialOption := security.LoadClientTLS(util.GetViper(), "grpc.client")

	// Backward compatibility: if -server is provided, use it
	masterServer := *s.master
	if *s.server != "" {
		masterServer = *s.server
	}

	if *s.volumeId == -1 {
		return false
	}
	vid := needle.VolumeId(*s.volumeId)

	// find volume location, replication, ttl info
	lookup, err := operation.LookupVolumeId(func(_ context.Context) pb.ServerAddress { return pb.ServerAddress(masterServer) }, grpcDialOption, vid.String())
	if err != nil {
		fmt.Printf("Error looking up volume %d: %v\n", vid, err)
		SetCommandExitStatus(1)
		return true
	}
	if len(lookup.Locations) == 0 {
		fmt.Printf("Error: volume %d has no locations available\n", vid)
		return true
	}

	// Try each available location until one succeeds
	var lastErr error
	for i, location := range lookup.Locations {
		volumeServer := location.ServerAddress()
		fmt.Printf("Attempting to backup volume %d from location %d/%d: %s\n", vid, i+1, len(lookup.Locations), volumeServer)

		err, isFatal := backupFromLocation(volumeServer, grpcDialOption, vid)
		if err != nil {
			fmt.Printf("Error backing up volume %d from %s: %v\n", vid, volumeServer, err)
			lastErr = err
			// Check if this is a fatal user-input error
			if isFatal {
				SetCommandExitStatus(1)
				return true
			}
			continue
		}

		// Success!
		fmt.Printf("Successfully backed up volume %d from %s\n", vid, volumeServer)
		return true
	}

	// All locations failed
	fmt.Printf("Failed to backup volume %d after trying all %d locations. Last error: %v\n", vid, len(lookup.Locations), lastErr)
	SetCommandExitStatus(1)

	return true
}
