package shell

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/wildcard"
	"golang.org/x/sync/errgroup"
)

func init() {
	Commands = append(Commands, &commandVolumeFsck{})
}

const (
	readbufferSize                 = 16
	jwtFilerTokenExpirationSeconds = 300
	// mtime is only second resolution, so a directory touched this recently is
	// left for the next run rather than compared against a timestamp a
	// concurrent write could share
	directoryQuietPeriod = 5 * time.Second
)

type commandVolumeFsck struct {
	env                       *CommandEnv
	writer                    io.Writer
	bucketsPath               string
	filerEnvs                 []*CommandEnv // one per filer group, to look for orphans
	otherFilerEnvs            []*CommandEnv // the other filers, which can have metadata logs of their own
	collection                *string
	collectionMatcher         *wildcard.CollectionMatcher
	knownVolumeIds            map[uint32]bool
	knownCollections          map[uint32]string          // of all volumes, also those this run leaves out
	metaLogFileKeys           map[uint32]map[uint64]bool // by volume, of the filers read
	logCollections            map[string]bool            // that running filers keep metadata logs in
	formerGroups              []filer.FormerFilerGroup   // names that the groups read had before, when purging
	orphanAppendAtNs          map[string]uint64          // by fid, if there are formerGroups
	volumeIds                 map[uint32]bool
	tempFolder                string
	verbose                   *bool
	forcePurging              *bool
	purgeConcurrency          *int
	skipEcVolumes             *bool
	findMissingChunksInFiler  *bool
	verifyNeedle              *bool
	purgeOrphans              bool
	filerSigningKey           string
	unresolvedManifestEntries atomic.Int64
	pastSpanChunks            sync.Map // pastSpanChunk -> struct{}
	purgedDirsLock            sync.Mutex
	purgedDirs                map[util.FullPath]struct{}
	// filer chunks -cutoffTimeAgo left out of the missing-chunk check
	chunksNewerThanCutoff atomic.Int64
	// uncheckedChunks counts the chunks a restore was to look at and could not:
	// their volume is not known to the master, for one.
	uncheckedChunks atomic.Int64
}

func (c *commandVolumeFsck) Name() string {
	return "volume.fsck"
}

func (c *commandVolumeFsck) Help() string {
	return `check all volumes to find entries not used by the filer. It is optional and resource intensive.

	Important assumption!!!
		the system is all used by one filer.

	This command works this way:
	1. collect all file ids from all volumes, as set A
	2. collect all file ids from the filer, as set B
	3. find out the set A subtract B

	If -findMissingChunksInFiler is enabled, this works
	in a reverse way:
	1. collect all file ids from all volumes, as set A
	2. collect all file ids from the filer, as set B
	3. find out the set B subtract A

	An erasure coded volume is checked once, against its index less the needles
	that any of its shard holders has journaled as deleted. The command fails
	when one of them cannot be read.

	With -findMissingChunksInFiler -restoreMissingFromReplica, a chunk that a
	file references and a replica's index does not know is copied to it from a
	replica that has it, once -applyRestore is given. The reference tells a write
	that the replica missed from a delete that a vacuum erased, so this repairs
	what volume.check.disk -resurrectMissingNeedles has to leave alone. A chunk
	that a replica has deleted is only reported, and a read-only replica is
	written to only with -restoreToReadOnly. -restoreFromList checks the chunks
	listed in a file instead of reading the whole filer.

	-cutoffTimeAgo is used to only check chunks older than the cutoff time.
	This is important because:
		Chunks are uploaded to volume servers before metadata is committed to filer.
		A newly uploaded chunk may appear as orphan if metadata commit is still pending.
		The default 5h cutoff provides sufficient buffer for metadata commits.
	With -findMissingChunksInFiler the chunks written within the cutoff are left
	out too, and how many is reported. What a crash loses is what was written
	last, so after one, check with a short -cutoffTimeAgo.

	All filer groups store their chunks in the same volumes, so step 2 reads the
	files of every filer group, from one filer of each. A group without a running
	filer cannot be read: start its filers before -reallyDeleteFromVolume. Volumes
	that no file refers to and that belong to such a group by the name of their
	collection are not purged. The filers of a group that have a store each keep
	metadata logs of their own, which are read from every filer that is running;
	orphans in their collection, "_meta" or "<filerGroup>__meta" unless configured,
	are purged only if -collection names it. So are those in the collection with
	no name, by -collection=` + CollectionDefault + `, if a filer has put some of its logs there.
	After fs.group.rename the collections of the old name are purged of what was
	written before the rename, and the rest stays. Only the filers that ran during
	the rename know the old name: if the one read does not, start the shell with
	-filer set to one that does.
	With -findMissingChunksInFiler only the files of
	the filer group that the shell was started with are checked.

	Step 2 reads the filer from one consistent snapshot when its store supports
	that (the SQL stores, etcd and TiKV do). Other stores are walked directory by
	directory, and then the metadata log tells what changed in the meantime. So a
	file renamed while the filer is being read is still counted either way, and
	its chunks are not mistaken for orphans. If the log cannot tell, as with
	filers of an older version, -reallyDeleteFromVolume fails, and a run without
	it prints a warning.

	With -findMissingChunksInFiler, -volumeId may name a volume the master no
	longer lists, to find the filer entries that still reference it. A volume is
	also unlisted while its server is offline, so purging these entries with
	-reallyDeleteFilerEntries needs -confirmMissingVolumeDeletion as well; pass
	it only after checking that every expected volume server is online. A purge
	removes the whole filer entry, including its chunks on other volumes.
	A -collection filter cannot be checked against an unlisted volume. With a
	filter, a purge only reports references to unlisted volumes, and it refuses
	to run when -volumeId names one.

`
}

func (c *commandVolumeFsck) HasTag(tag CommandTag) bool {
	return tag == ResourceHeavy
}

func (c *commandVolumeFsck) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	fsckCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	c.verbose = fsckCommand.Bool("v", false, "verbose mode")
	c.skipEcVolumes = fsckCommand.Bool("skipEcVolumes", false, "skip erasure coded volumes")
	c.findMissingChunksInFiler = fsckCommand.Bool("findMissingChunksInFiler", false, "see \"help volume.fsck\"")
	c.collection = fsckCommand.String("collection", "", "comma-separated collection names, wildcards, or regex patterns; empty or \"*\" matches all, \""+CollectionDefault+"\" the collection with no name")
	volumeIds := fsckCommand.String("volumeId", "", "comma separated the volume id; the filer is still read from its root, since a file under any path may reference these volumes")
	applyPurging := fsckCommand.Bool("reallyDeleteFromVolume", false, "<expert only!> after detection, delete missing data from volumes / delete missing file entries from filer.")
	c.forcePurging = fsckCommand.Bool("forcePurging", false, "delete missing data from volumes in one replica used together with applyPurging")
	purgeAbsent := fsckCommand.Bool("reallyDeleteFilerEntries", false, "<expert only!> delete missing file entries from filer if the corresponding volume is missing for any reason, please ensure all still existing/expected volumes are connected! used together with findMissingChunksInFiler")
	confirmMissingVolumeDeletion := fsckCommand.Bool("confirmMissingVolumeDeletion", false, "with -reallyDeleteFilerEntries, confirm that the -volumeId volumes the master does not list are retired")
	c.purgeConcurrency = fsckCommand.Int("purgeConcurrency", 16, "parallel filer deletes for -reallyDeleteFilerEntries")
	tempPath := fsckCommand.String("tempPath", path.Join(os.TempDir()), "path for temporary idx files")
	cutoffTimeAgo := fsckCommand.Duration("cutoffTimeAgo", 5*time.Hour, "only include entries on volume servers before this cutoff time to check orphan chunks")
	modifyTimeAgo := fsckCommand.Duration("modifyTimeAgo", 0, "only include entries after this modify time to check orphan chunks")
	c.verifyNeedle = fsckCommand.Bool("verifyNeedles", false, "check needles status from volume server")
	restoreMissing := fsckCommand.Bool("restoreMissingFromReplica", false, "with -findMissingChunksInFiler, find the chunks that one replica lacks and another has; needs no lock without -applyRestore")
	applyRestore := fsckCommand.Bool("applyRestore", false, "with -restoreMissingFromReplica, copy these chunks to the replicas that lack them")
	restoreToReadOnly := fsckCommand.Bool("restoreToReadOnly", false, "with -restoreMissingFromReplica -applyRestore, copy to read-only replicas as well: they are writable while the chunks of their volume are copied. Should the command be stopped meanwhile, volume.mark -readonly puts the mark back")
	restoreFromList := fsckCommand.String("restoreFromList", "", "with -restoreMissingFromReplica, a file with a \"<fid> <path>\" per line: check only these chunks, those that the file at the path still references")

	if err = fsckCommand.Parse(args); err != nil {
		return err
	}
	if !*restoreMissing && (*applyRestore || *restoreToReadOnly || *restoreFromList != "") {
		return errors.New("-applyRestore, -restoreToReadOnly and -restoreFromList need -restoreMissingFromReplica")
	}
	if *restoreMissing && (!*c.findMissingChunksInFiler || *applyPurging || *purgeAbsent) {
		return errors.New("-restoreMissingFromReplica needs -findMissingChunksInFiler, and neither -reallyDeleteFromVolume nor -reallyDeleteFilerEntries")
	}
	var listedChunks []listedChunk
	if *restoreFromList != "" {
		if *volumeIds != "" {
			return errors.New("-restoreFromList names the volumes itself, without -volumeId")
		}
		if listedChunks, err = readChunkListFile(util.ResolvePath(*restoreFromList)); err != nil {
			return err
		}
	}

	// The command struct is a singleton registered in init(), so any state
	// not bound to a flag persists across shell invocations. Reset the
	// unresolved-manifest counter so a previous failed run can't permanently
	// suppress -reallyDeleteFromVolume in this session.
	c.unresolvedManifestEntries.Store(0)
	c.chunksNewerThanCutoff.Store(0)
	c.uncheckedChunks.Store(0)
	c.pastSpanChunks.Clear()
	c.purgedDirs = make(map[util.FullPath]struct{})
	c.purgeOrphans = *applyPurging

	// Looking for chunks to restore only reads.
	if !*restoreMissing || *applyRestore {
		if err = commandEnv.confirmIsLocked(args); err != nil {
			return
		}
	}
	c.volumeIds = make(map[uint32]bool)
	for _, chunk := range listedChunks {
		c.volumeIds[uint32(chunk.fid.VolumeId)] = true
	}
	if *volumeIds != "" {
		for _, volumeIdStr := range strings.Split(*volumeIds, ",") {
			volumeIdStr = strings.TrimSpace(volumeIdStr)
			if volumeIdInt, err := strconv.ParseUint(volumeIdStr, 10, 32); err == nil {
				c.volumeIds[uint32(volumeIdInt)] = true
			} else {
				return fmt.Errorf("parse volumeId string %s to int: %v", volumeIdStr, err)
			}
		}
	}
	c.env = commandEnv
	c.filerEnvs, c.otherFilerEnvs = nil, nil
	c.writer = &lockedWriter{w: writer}

	if c.collectionMatcher, err = wildcard.CompileCollectionMatcher(*c.collection); err != nil {
		return fmt.Errorf("invalid collection pattern %q: %w", *c.collection, err)
	}
	if err = printCollectionsWithoutVolumes(commandEnv, c.writer, *c.collection); err != nil {
		return err
	}

	// create a temp folder
	c.tempFolder, err = os.MkdirTemp(util.ResolvePath(*tempPath), "sw_fsck")
	if err != nil {
		return fmt.Errorf("failed to create temp folder: %w", err)
	}
	if *c.verbose {
		fmt.Fprintf(c.writer, "working directory: %s\n", c.tempFolder)
	}
	defer os.RemoveAll(c.tempFolder)

	c.filerSigningKey = util.GetViper().GetString("jwt.filer_signing.key")

	// collect all volume id locations
	dataNodeVolumeIdToVInfo, err := c.collectVolumeIds()
	if err != nil {
		return fmt.Errorf("failed to collect all volume locations: %w", err)
	}

	// Every volume the master knows about, before any filtering: a filer
	// entry pointing at a volume that was filtered out of this run is
	// excluded, not missing — it must never be reported or purged.
	c.knownVolumeIds = make(map[uint32]bool)
	for _, vidMap := range dataNodeVolumeIdToVInfo {
		for vid := range vidMap {
			c.knownVolumeIds[vid] = true
		}
	}

	if len(c.volumeIds) > 0 {
		missing, err := validateSelectedVolumeIDs(c.volumeIds, c.knownVolumeIds, *c.findMissingChunksInFiler)
		if err != nil {
			return err
		}
		if len(missing) > 0 {
			if *purgeAbsent {
				if err := validateMissingVolumeCollectionFilter(missing, c.collectionMatcher); err != nil {
					return err
				}
			}
			if err := validateMissingVolumePurgeConfirmation(missing, *purgeAbsent, *confirmMissingVolumeDeletion); err != nil {
				return err
			}
			fmt.Fprintf(c.writer, "WARNING: volume(s) not found on master (deleted or temporarily unavailable); scanning filer references for selected volume(s): %v\n", missing)
		}
	}
	if *c.findMissingChunksInFiler && *purgeAbsent && c.collectionMatcher != nil {
		fmt.Fprintln(c.writer, "WARNING: collection cannot be verified for volumes absent from master; Filer entries referencing those volumes will be reported but not purged.")
	}

	var collectCutoffFromAtNs int64 = 0
	if cutoffTimeAgo.Seconds() != 0 {
		collectCutoffFromAtNs = time.Now().Add(-*cutoffTimeAgo).UnixNano()
	}
	var collectModifyFromAtNs int64 = 0
	if modifyTimeAgo.Seconds() != 0 {
		collectModifyFromAtNs = time.Now().Add(-*modifyTimeAgo).UnixNano()
	}
	// collect each volume file ids
	eg, _ := errgroup.WithContext(context.Background())
	for _dataNodeId, _volumeIdToVInfo := range dataNodeVolumeIdToVInfo {
		dataNodeId, volumeIdToVInfo := _dataNodeId, _volumeIdToVInfo
		eg.Go(func() error {
			for volumeId, vinfo := range volumeIdToVInfo {
				if *c.skipEcVolumes && vinfo.isEcVolume {
					delete(volumeIdToVInfo, volumeId)
					continue
				}
				if len(c.volumeIds) > 0 {
					if _, ok := c.volumeIds[volumeId]; !ok {
						delete(volumeIdToVInfo, volumeId)
						continue
					}
				}
				if !c.collectionMatcher.Matches(vinfo.collection) {
					delete(volumeIdToVInfo, volumeId)
					continue
				}
				if err := c.collectOneVolumeFileIds(dataNodeId, volumeId, vinfo); err != nil {
					return fmt.Errorf("failed to collect file ids from volume %d on %s: %v", volumeId, vinfo.server, err)
				}
			}
			if *c.verbose {
				fmt.Fprintf(c.writer, "dn %+v filtered %d volumes and locations.\n", dataNodeId, len(dataNodeVolumeIdToVInfo[dataNodeId]))
			}
			return nil
		})
	}
	err = eg.Wait()
	if err != nil {
		fmt.Fprintf(c.writer, "got error: %v", err)
		return err
	}

	if *c.findMissingChunksInFiler {
		c.bucketsPath, err = readFilerBucketsPath(commandEnv)
		if err != nil {
			return fmt.Errorf("read filer buckets path: %w", err)
		}
		// collect all filer file ids and paths

		var queuePurge func(purgeItem)
		var finishPurge func()
		if *applyPurging || *purgeAbsent {
			queuePurge, finishPurge = startPurgeWorkers(*c.purgeConcurrency, c.httpDelete)
		}
		err = func() error {
			if len(listedChunks) > 0 {
				if err := c.collectListedFileIds(listedChunks, dataNodeVolumeIdToVInfo); err != nil {
					return fmt.Errorf("collectListedFileIds: %w", err)
				}
			} else if err := c.collectFilerFileIdAndPaths(dataNodeVolumeIdToVInfo, *purgeAbsent, queuePurge, collectModifyFromAtNs, collectCutoffFromAtNs); err != nil {
				return fmt.Errorf("collectFilerFileIdAndPaths: %w", err)
			}
			if *restoreMissing {
				return c.restoreMissingChunks(dataNodeVolumeIdToVInfo, *applyRestore, *restoreToReadOnly)
			}
			for dataNodeId, volumeIdToVInfo := range dataNodeVolumeIdToVInfo {
				// for each volume, check filer file ids
				if err := c.findFilerChunksMissingInVolumeServers(volumeIdToVInfo, dataNodeId, queuePurge); err != nil {
					return fmt.Errorf("findFilerChunksMissingInVolumeServers: %w", err)
				}
			}
			return nil
		}()
		if finishPurge != nil {
			finishPurge()
		}
		if err != nil {
			return err
		}
		c.reportChunksNewerThanCutoff(*cutoffTimeAgo)
		c.purgeEmptyDirectories()
	} else {
		// collect all filer file ids
		if c.filerEnvs, err = commandEnv.filerGroupEnvs(context.Background()); err != nil {
			return err
		}
		if c.otherFilerEnvs, c.logCollections, err = commandEnv.otherFilerEnvs(context.Background(), c.filerEnvs); err != nil {
			return err
		}
		c.formerGroups, c.orphanAppendAtNs = nil, make(map[string]uint64)
		if *applyPurging {
			if c.formerGroups, err = formerFilerGroups(context.Background(), c.filerEnvs); err != nil {
				return err
			}
		}
		if len(c.filerEnvs) > 1 {
			for _, env := range c.filerEnvs {
				fmt.Fprintf(c.writer, "reading filer group %q from filer %s\n", env.FilerGroup(), env.FilerAddress())
			}
		}
		if err = c.collectFilerFileIdAndPaths(dataNodeVolumeIdToVInfo, false, nil, 0, 0); err != nil {
			return fmt.Errorf("failed to collect file ids from filer: %w", err)
		}
		// If any entry's manifest could not be resolved, our in-use fid set
		// is missing the sub-chunks behind it. Purging orphans now would
		// delete live data referenced only via the unresolved manifest, so
		// disable -reallyDeleteFromVolume for this run and tell the operator
		// to fix the broken entries first.
		applyPurgingEffective := *applyPurging
		if unresolved := c.unresolvedManifestEntries.Load(); unresolved > 0 && applyPurgingEffective {
			fmt.Fprintf(c.writer, "WARNING: %d entry(ies) had unresolvable chunk manifests; refusing to apply -reallyDeleteFromVolume to avoid deleting live sub-chunks. Fix the entries listed above (e.g. delete or repair them) and re-run.\n",
				unresolved)
			applyPurgingEffective = false
		}
		// volume file ids subtract filer file ids
		if err = c.findExtraChunksInVolumeServers(dataNodeVolumeIdToVInfo, applyPurgingEffective, uint64(collectModifyFromAtNs), uint64(collectCutoffFromAtNs)); err != nil {
			return fmt.Errorf("findExtraChunksInVolumeServers: %w", err)
		}
	}

	return nil
}

// reportChunksNewerThanCutoff says how many filer chunks the missing-chunk
// check left out for being written within the cutoff. Finding nothing missing
// says nothing about those, and they are the ones a crash takes.
func (c *commandVolumeFsck) reportChunksNewerThanCutoff(cutoffTimeAgo time.Duration) {
	if skipped := c.chunksNewerThanCutoff.Load(); skipped > 0 {
		fmt.Fprintf(c.writer, "%d chunks written in the last %v were not checked; a shorter -cutoffTimeAgo checks them too\n", skipped, cutoffTimeAgo)
	}
}

func (c *commandVolumeFsck) collectFilerFileIdAndPaths(dataNodeVolumeIdToVInfo map[string]map[uint32]VInfo, purgeAbsent bool, queuePurge func(purgeItem), collectModifyFromAtNs int64, cutoffFromAtNs int64) (err error) {
	if *c.verbose {
		fmt.Fprintf(c.writer, "checking each file from filer path /...\n")
	}

	c.metaLogFileKeys = make(map[uint32]map[uint64]bool)
	files := make(map[uint32]*os.File)
	writers := make(map[uint32]*bufio.Writer)
	defer func() {
		for vid, f := range files {
			if flushErr := writers[vid].Flush(); flushErr != nil && err == nil {
				err = fmt.Errorf("failed to write file %s: %w", f.Name(), flushErr)
			}
			if closeErr := f.Close(); closeErr != nil && err == nil {
				err = fmt.Errorf("failed to close file %s: %w", f.Name(), closeErr)
			}
		}
	}()
	for _, volumeIdToServer := range dataNodeVolumeIdToVInfo {
		for vid := range volumeIdToServer {
			if _, ok := files[vid]; ok {
				continue
			}
			dst, openErr := os.OpenFile(getFilerFileIdFile(c.tempFolder, vid), os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
			if openErr != nil {
				return fmt.Errorf("failed to create file %s: %v", getFilerFileIdFile(c.tempFolder, vid), openErr)
			}
			files[vid] = dst
			writers[vid] = bufio.NewWriterSize(dst, 64*1024)
		}
	}

	// checked reports whether the missing-chunk check looks at a chunk on this
	// volume: a volume of this run, or one the master does not list unless
	// -volumeId leaves it out.
	checked := func(vid uint32) bool {
		if _, ok := writers[vid]; ok {
			return true
		}
		if len(c.volumeIds) > 0 {
			if _, ok := c.volumeIds[vid]; !ok {
				return false
			}
		}
		return !c.knownVolumeIds[vid]
	}

	envs := c.filerEnvs
	if len(envs) == 0 {
		envs = []*CommandEnv{c.env}
	}
	for _, env := range envs {
		if err := c.collectFileIdsFrom(env, "/", writers, checked, purgeAbsent, queuePurge, collectModifyFromAtNs, cutoffFromAtNs); err != nil {
			return fmt.Errorf("filer group %q: %w", env.FilerGroup(), err)
		}
	}
	for _, env := range c.otherFilerEnvs {
		if err := c.collectFileIdsFrom(env, filer.SystemLogDir, writers, checked, purgeAbsent, queuePurge, collectModifyFromAtNs, cutoffFromAtNs); err != nil {
			return fmt.Errorf("metadata logs of filer %s: %w", env.FilerAddress(), err)
		}
	}
	return nil
}

// collectFileIdsFrom adds the chunks that the files of one filer under a path
// refer to to the writers of their volumes.
func (c *commandVolumeFsck) collectFileIdsFrom(env *CommandEnv, path string, writers map[uint32]*bufio.Writer, checked func(vid uint32) bool, purgeAbsent bool, queuePurge func(purgeItem), collectModifyFromAtNs int64, cutoffFromAtNs int64) error {
	// What was moved meanwhile may be gone by now. Its chunks are kept then, but it
	// is not a file that misses them. The metadata logs are not moved.
	var movedNotCounted func(error) error
	if !*c.findMissingChunksInFiler && path == "/" {
		movedNotCounted = func(err error) error {
			if c.purgeOrphans {
				return err
			}
			fmt.Fprintf(c.writer, "WARNING: files that are moved while the filer is read may be listed as orphans, and -reallyDeleteFromVolume would fail: %v\n", err)
			return nil
		}
	}
	return doTraverseAndSaving(env, c.writer, path, false, false, movedNotCounted,
		func(ctx context.Context, entry *filer_pb.FullEntry, outputChan chan interface{}) (err error) {
			if *c.verbose && entry.Entry.IsDirectory {
				fmt.Fprintf(c.writer, "checking directory %s\n", util.NewFullPath(entry.Dir, entry.Entry.Name))
			}
			lookupFn := filer.LookupFn(env)
			dataChunks, manifestChunks, resolveErr := filer.ResolveChunkManifest(ctx, lookupFn, entry.Entry.GetChunks(), 0, math.MaxInt64, nil, false)
			if resolveErr != nil {
				// Cancellation/deadline isn't manifest corruption; surface it
				// so the BFS bails out cleanly without polluting the
				// unresolved-manifest counter (which would otherwise block
				// purges and mislead the operator about the failure cause).
				if errors.Is(resolveErr, context.Canceled) || errors.Is(resolveErr, context.DeadlineExceeded) {
					return resolveErr
				}
				// A single broken manifest used to abort the whole traversal,
				// leaving the operator with no way to identify orphans without
				// first fixing the broken file. Instead, record only the
				// top-level chunk fids (data chunks plus the manifest needles
				// themselves — sub-chunks behind the unreadable manifest are
				// unknown), warn, and keep going. The unresolved counter blocks
				// any purge step downstream so we never delete a sub-chunk we
				// couldn't account for.
				fmt.Fprintf(c.writer, "WARNING: ResolveChunkManifest failed for %s: %v — recording top-level chunk fids only; orphan purging will be disabled\n",
					util.NewFullPath(entry.Dir, entry.Entry.Name), resolveErr)
				c.unresolvedManifestEntries.Add(1)
				dataChunks = entry.Entry.GetChunks()
				manifestChunks = nil
			}
			// Chunks past a shortened manifest's span are referenced but never
			// read, so they neither trigger nor claim the purge. If the cut view
			// cannot be resolved, every resolved chunk counts as past the span.
			var pastSpan map[string]bool
			if queuePurge != nil && len(manifestChunks) > 0 {
				visibleData, visibleManifests, visibleErr := filer.ResolveChunkManifest(ctx, lookupFn, entry.Entry.GetChunks(), 0, math.MaxInt64, nil, true)
				if errors.Is(visibleErr, context.Canceled) || errors.Is(visibleErr, context.DeadlineExceeded) {
					return visibleErr
				}
				visible := make(map[string]bool)
				if visibleErr != nil {
					fmt.Fprintf(c.writer, "WARNING: ResolveChunkManifest failed for %s: %v — not purging for its manifest chunks\n",
						util.NewFullPath(entry.Dir, entry.Entry.Name), visibleErr)
				} else {
					for _, chunk := range slices.Concat(visibleData, visibleManifests) {
						visible[chunk.GetFileIdString()] = true
					}
				}
				pastSpan = make(map[string]bool)
				for _, chunk := range slices.Concat(dataChunks, manifestChunks) {
					if fid := chunk.GetFileIdString(); !visible[fid] {
						pastSpan[fid] = true
					}
				}
			}
			dataChunks = append(dataChunks, manifestChunks...)
			// One Filer entry can have many missing chunks; delete the path only once.
			purgePathQueued := false
			for _, chunk := range dataChunks {
				if collectModifyFromAtNs != 0 && chunk.ModifiedTsNs < collectModifyFromAtNs {
					continue
				}
				if cutoffFromAtNs != 0 && chunk.ModifiedTsNs > cutoffFromAtNs {
					if checked(chunk.Fid.VolumeId) {
						c.chunksNewerThanCutoff.Add(1)
					}
					continue
				}
				selectedVolume := len(c.volumeIds) == 0
				if len(c.volumeIds) > 0 {
					_, selectedVolume = c.volumeIds[chunk.Fid.VolumeId]
				}
				chunkPastSpan := pastSpan[chunk.GetFileIdString()]
				if chunkPastSpan {
					c.pastSpanChunks.Store(pastSpanChunk{path: util.NewFullPath(entry.Dir, entry.Entry.Name), volumeId: chunk.Fid.VolumeId, needleId: types.NeedleId(chunk.Fid.FileKey)}, struct{}{})
				}
				purgePath := purgeAbsent &&
					selectedVolume &&
					!c.knownVolumeIds[chunk.Fid.VolumeId] &&
					!purgePathQueued && c.collectionMatcher == nil &&
					!chunkPastSpan
				if purgePath {
					purgePathQueued = true
				}
				select {
				case outputChan <- &Item{
					vid:        chunk.Fid.VolumeId,
					fileKey:    chunk.Fid.FileKey,
					cookie:     chunk.Fid.Cookie,
					path:       util.NewFullPath(entry.Dir, entry.Entry.Name),
					hardLinkId: entry.Entry.GetHardLinkId(),
					purgePath:  purgePath,
				}:
				case <-ctx.Done():
					return ctx.Err()
				}
			}
			return nil
		},
		func(outputChan chan interface{}) error {
			buffer := make([]byte, readbufferSize)
			for item := range outputChan {
				i := item.(*Item)
				if strings.HasPrefix(string(i.path), filer.SystemLogDir+"/") {
					keys := c.metaLogFileKeys[i.vid]
					if keys == nil {
						keys = make(map[uint64]bool)
						c.metaLogFileKeys[i.vid] = keys
					}
					if keys[i.fileKey] && !*c.findMissingChunksInFiler {
						continue // also listed by another filer with the same store
					}
					keys[i.fileKey] = true
				}
				if w, ok := writers[i.vid]; ok {
					if err := i.writeTo(w, buffer); err != nil {
						return err
					}
				} else if *c.findMissingChunksInFiler {
					// check if the volume matches the filter
					if len(c.volumeIds) > 0 {
						if _, ok := c.volumeIds[i.vid]; !ok {
							continue
						}
					}
					// A volume the master knows but this run filtered out is not a
					// missing volume: its files are healthy and stay untouched.
					if c.knownVolumeIds[i.vid] {
						continue
					}
					fmt.Fprintf(c.writer, "%d,%x%08x %s volume not found\n", i.vid, i.fileKey, i.cookie, i.path)
					c.uncheckedChunks.Add(1)
					if purgeAbsent && i.purgePath {
						fmt.Fprintf(c.writer, "deleting path %s after volume not found\n", i.path)
						queuePurge(purgeItem{path: i.path, hardLinkId: i.hardLinkId})
					}
				}
			}
			return nil
		})
}

func (c *commandVolumeFsck) findFilerChunksMissingInVolumeServers(volumeIdToVInfo map[uint32]VInfo, dataNodeId string, queuePurge func(purgeItem)) error {

	for volumeId, vinfo := range volumeIdToVInfo {
		checkErr := c.oneVolumeFileIdsCheckOneVolume(dataNodeId, volumeId, queuePurge)
		if checkErr != nil {
			return fmt.Errorf("failed to collect file ids from volume %d on %s: %v", volumeId, vinfo.server, checkErr)
		}
	}
	return nil
}

func (c *commandVolumeFsck) findExtraChunksInVolumeServers(dataNodeVolumeIdToVInfo map[string]map[uint32]VInfo, applyPurging bool, modifyFrom, cutoffFrom uint64) error {

	var totalInUseCount, totalOrphanChunkCount, totalOrphanDataSize uint64
	// map[volumeId]map[fid]replicaCount — counts how many replicas reported
	// this fid as orphan. A fid is safe to purge without -forcePurging only
	// when replicaCount == volumeReplicaCounts[volumeId] (i.e. every replica
	// agrees it's orphan). The previous bool-based tracking treated "seen on
	// any 2 replicas" as "seen on all replicas", which was wrong for
	// 3+-replica volumes.
	volumeIdOrphanFileIds := make(map[uint32]map[string]int)
	volumeReplicaCounts := make(map[uint32]int)
	isEcVolumeReplicas := make(map[uint32]bool)
	// Track which specific replicas were read-only so we only flip those
	// back on exit. The old `isReadOnlyReplicas[volumeId] = bool` leaked
	// read-only state across replicas: if one replica was RO and another RW,
	// the deferred cleanup would mark the originally-RW replica RO too.
	readOnlyServerReplicas := make(map[uint32][]VInfo)
	volumeCollections := make(map[uint32]string)
	collectionInUse := make(map[string]uint64)
	// Phase 1: collect orphan fids from every replica of every volume.
	// The purge step runs in Phase 2, AFTER every replica has contributed.
	// Running purge inside this loop (as the original code did) meant the
	// first replica's orphans were deleted before later replicas could
	// participate in the intersection — so the "only purge fids seen on
	// all replicas" safety net only worked by accident, and purge also
	// fired multiple times per volume (once per data-node iteration).
	for dataNodeId, volumeIdToVInfo := range dataNodeVolumeIdToVInfo {
		for volumeId, vinfo := range volumeIdToVInfo {
			inUseCount, orphanFileIds, orphanDataSize, checkErr := c.oneVolumeFileIdsSubtractFilerFileIds(dataNodeId, volumeId, &vinfo, modifyFrom, cutoffFrom)
			if checkErr != nil {
				return fmt.Errorf("failed to collect file ids from volume %d on %s: %v", volumeId, vinfo.server, checkErr)
			}
			if _, found := volumeIdOrphanFileIds[volumeId]; !found {
				volumeIdOrphanFileIds[volumeId] = make(map[string]int)
			}
			volumeReplicaCounts[volumeId]++
			volumeCollections[volumeId] = vinfo.collection
			collectionInUse[vinfo.collection] += inUseCount
			for _, fid := range orphanFileIds {
				volumeIdOrphanFileIds[volumeId][fid]++
			}

			totalInUseCount += inUseCount
			totalOrphanChunkCount += uint64(len(orphanFileIds))
			totalOrphanDataSize += orphanDataSize

			if *c.verbose {
				for _, fid := range orphanFileIds {
					fmt.Fprintf(c.writer, "%s:%s\n", vinfo.collection, fid)
				}
			}
			isEcVolumeReplicas[volumeId] = vinfo.isEcVolume
			if vinfo.isReadOnly {
				readOnlyServerReplicas[volumeId] = append(readOnlyServerReplicas[volumeId], vinfo)
			}
		}
	}

	// Phase 2: purge. At most one call to purgeFileIdsForOneVolume per
	// volume — that helper already fans out to all replica locations via
	// MasterClient.GetLocations, so iterating per replica here (as the old
	// code did) would issue N*N delete RPCs for N replicas.
	if applyPurging {
		var skippedVolumeIds []uint32
		filerGroups := make(map[string]bool)
		for _, env := range c.filerEnvs {
			filerGroups[env.FilerGroup()] = true
		}
		metaLogs, loggedGroups := metaLogCollections(c.logCollections, c.metaLogFileKeys, c.knownCollections)
		// All groups keep the files outside of buckets in the collection with no
		// name, so its orphans are only known with every group running.
		groupMissing := !filerGroups[""]
		for _, collection := range c.knownCollections {
			if _, unread, unsure := unreadFilerGroup(collection, collectionInUse[collection] > 0, filerGroups, loggedGroups); unread || unsure {
				groupMissing = true
			}
		}
		for volumeId, orphanReplicaFileIds := range volumeIdOrphanFileIds {
			if len(orphanReplicaFileIds) == 0 {
				continue
			}
			if isEcVolumeReplicas[volumeId] {
				fmt.Fprintf(c.writer, "skip purging for Erasure Coded volume %d.\n", volumeId)
				continue
			}
			collection := volumeCollections[volumeId]
			named, inUse := c.collectionMatcher.Names(collection), collectionInUse[collection] > 0
			reason := whyNotPurge(collection, named, inUse, groupMissing, metaLogs, filerGroups, loggedGroups)
			if reason != "" {
				if renamed := renamedFilerGroups(collection, inUse, filerGroups, loggedGroups, c.formerGroups); len(renamed) > 0 {
					read := maps.Clone(filerGroups)
					for _, filerGroup := range renamed {
						read[filerGroup] = true
					}
					if reason = whyNotPurge(collection, named, inUse, groupMissing, metaLogs, read, loggedGroups); reason == "" {
						c.keepOrphansSinceRename(volumeId, orphanReplicaFileIds, renamed)
					}
				}
			}
			if reason != "" {
				fmt.Fprintf(c.writer, "skip purging volume %d: %s\n", volumeId, reason)
				skippedVolumeIds = append(skippedVolumeIds, volumeId)
				continue
			}
			// Call out to a closure per volume so the deferred "mark
			// readonly again" fires between volumes instead of piling up
			// until findExtraChunksInVolumeServers returns. Per-volume
			// failures (e.g. a replica stuck read-only) don't halt the
			// rest of the run; the volume is remembered and its deletes
			// are skipped.
			if err := c.purgeOneVolume(volumeId, orphanReplicaFileIds, volumeReplicaCounts[volumeId], readOnlyServerReplicas[volumeId]); err != nil {
				fmt.Fprintf(c.writer, "skip purging volume %d: %v\n", volumeId, err)
				skippedVolumeIds = append(skippedVolumeIds, volumeId)
			}
		}
		if len(skippedVolumeIds) > 0 {
			sort.Slice(skippedVolumeIds, func(i, j int) bool { return skippedVolumeIds[i] < skippedVolumeIds[j] })
			fmt.Fprintf(c.writer, "skipped purge on %d volume(s): %v\n", len(skippedVolumeIds), skippedVolumeIds)
		}
	}

	if !applyPurging {
		var pct float64

		if totalCount := totalOrphanChunkCount + totalInUseCount; totalCount > 0 {
			pct = float64(totalOrphanChunkCount) * 100 / (float64(totalCount))
		}

		fmt.Fprintf(c.writer, "\nTotal\t\tentries:%d\torphan:%d\t%.2f%%\t%dB\n",
			totalOrphanChunkCount+totalInUseCount, totalOrphanChunkCount, pct, totalOrphanDataSize)

		fmt.Fprintf(c.writer, "This could be normal if some filers are not running or no filers are used.\n")
	}

	if totalOrphanChunkCount == 0 {
		fmt.Fprintf(c.writer, "no orphan data\n")
	}

	return nil
}

// whyNotPurge returns why the orphans in a collection may be files of a filer
// that was not read, or nothing if they can go. Some may go once the collection
// is named in -collection.
func whyNotPurge(collection string, named, inUse, groupMissing bool, metaLogs, read, loggedGroups map[string]bool) string {
	if metaLogs[collection] && !named {
		return fmt.Sprintf("its metadata logs may be those of a filer that is not running; with all filers running, purge them with %s", collectionFlag(collection))
	}
	filerGroup, unread, unsure := unreadFilerGroup(collection, inUse, read, loggedGroups)
	// Only a name kept for metadata logs cannot be a bucket of that group, too.
	if logGroup, isMetaLog := filer.MetaLogCollectionGroup(collection); unread && !(isMetaLog && logGroup == filerGroup) {
		advice := "use collection.delete if it is gone"
		if inUse || metaLogs[collection] {
			advice = "start one to purge it, as a running filer uses the collection, too"
		}
		return fmt.Sprintf("collection %s looks like a bucket of filer group %q, which has no filer running; %s", collection, filerGroup, advice)
	}
	if unsure && !named {
		return fmt.Sprintf("collection %s may also be a bucket of filer group %q, which has no filer running; if it is not, purge it with %s", collection, filerGroup, collectionFlag(collection))
	}
	if collection == "" && groupMissing && !named {
		return fmt.Sprintf("its files outside of buckets may be those of a filer group that is not running; with all filers running, purge them with -collection=%s", CollectionDefault)
	}
	return ""
}

// collectionFlag is the -collection to type for a collection. A name that the
// shell or the filter would take apart, or that would not compile as a regex, is
// escaped, in the quotes that keep the backslash.
func collectionFlag(collection string) string {
	if collection == "" {
		return "-collection=" + CollectionDefault
	}
	const separators = " \t\r\n,;'\""
	if matcher, err := wildcard.CompileCollectionMatcher(collection); err == nil && matcher.Names(collection) && !strings.ContainsAny(collection, separators) {
		return "-collection=" + collection
	}
	escaped := regexp.QuoteMeta(collection)
	for _, c := range separators {
		escaped = strings.ReplaceAll(escaped, string(c), fmt.Sprintf(`\x%02x`, c))
	}
	if escaped == collection { // a word with a meaning of its own, such as _default
		escaped = fmt.Sprintf(`\x%02x`, collection[0]) + collection[1:]
	}
	return "-collection='" + escaped + "'"
}

// unreadFilerGroup tells whether a collection is of a filer group that was not
// read, so that what its files refer to is not known. It is unsure about one in
// use by the groups that were read: a file of any group can be put into it, but
// its name may as well just contain an underscore. That is taken for granted
// only in a cluster without a sign of named groups. It is also unsure about one
// that would be of a group with metadata logs if its bucket had an underscore:
// S3 has no such bucket, but a folder written through a filer can be named so.
func unreadFilerGroup(collection string, inUse bool, read, loggedGroups map[string]bool) (filerGroup string, unread, unsure bool) {
	lastSplit := strings.LastIndexByte(collection, '_')
	// "g__meta" has the metadata logs of g, and the bucket "meta" of "g_".
	if _, isMetaLog := filer.MetaLogCollectionGroup(collection); isMetaLog && lastSplit > 0 {
		if group := collection[:lastSplit]; loggedGroups[group] && !read[group] {
			return group, true, false
		}
	}
	filerGroup, missing := missingFilerGroup(collection, read)
	if !missing {
		for i := lastSplit; i > 0; i = strings.LastIndexByte(collection[:i], '_') {
			if group := collection[:i]; loggedGroups[group] && !read[group] {
				return group, false, true
			}
		}
		return filerGroup, false, false
	}
	if !inUse || loggedGroups[filerGroup] {
		return filerGroup, true, false
	}
	named := len(loggedGroups) > 0
	for group := range read {
		named = named || group != ""
	}
	return filerGroup, false, named
}

// renamedFilerGroups returns the filer groups that were not read and that a
// collection may be of, if all of them are former names of groups that were.
func renamedFilerGroups(collection string, inUse bool, read, loggedGroups map[string]bool, former []filer.FormerFilerGroup) (renamed []string) {
	read = maps.Clone(read)
	for {
		filerGroup, unread, unsure := unreadFilerGroup(collection, inUse, read, loggedGroups)
		if !unread && !unsure {
			return renamed
		}
		if !slices.ContainsFunc(former, func(f filer.FormerFilerGroup) bool { return f.FilerGroup == filerGroup }) {
			return nil
		}
		read[filerGroup] = true
		renamed = append(renamed, filerGroup)
	}
}

// keepOrphansSinceRename takes out the orphans that were not written while the
// groups read had these names: another group may have the name since.
func (c *commandVolumeFsck) keepOrphansSinceRename(volumeId uint32, orphanReplicaFileIds map[string]int, renamed []string) {
	kept := 0
	for fid := range orphanReplicaFileIds {
		if slices.ContainsFunc(renamed, func(filerGroup string) bool {
			return !filer.WasNamed(c.formerGroups, filerGroup, int64(c.orphanAppendAtNs[fid]))
		}) {
			delete(orphanReplicaFileIds, fid)
			kept++
		}
	}
	if kept > 0 {
		fmt.Fprintf(c.writer, "volume %d: keep %d orphan(s) not known to be from before the rename of filer group %q\n", volumeId, kept, renamed)
	}
}

// metaLogCollections returns the collections of metadata logs: those named so by
// default, those configured, and those of the volumes with logs, as a filer uses
// another one while its own has no volume for them. The named filer groups that
// have one by its default name are returned too.
func metaLogCollections(configured map[string]bool, logFileKeys map[uint32]map[uint64]bool, volumeCollections map[uint32]string) (collections, filerGroups map[string]bool) {
	collections, filerGroups = make(map[string]bool), make(map[string]bool)
	for volumeId, collection := range volumeCollections {
		filerGroup, byDefault := filer.MetaLogCollectionGroup(collection)
		if byDefault || configured[collection] || len(logFileKeys[volumeId]) > 0 {
			collections[collection] = true
		}
		if byDefault && filerGroup != "" {
			filerGroups[filerGroup] = true
		}
	}
	return
}

// purgeOneVolume picks the orphan fids to delete for a single volume and
// fires the delete RPC. It's split out of findExtraChunksInVolumeServers so
// the defer that puts the read-only marks back fires between volumes —
// putting that defer inside the caller's for-loop would leave every processed
// volume writable until the whole fsck run finished.
func (c *commandVolumeFsck) purgeOneVolume(volumeId uint32, orphanReplicaFileIds map[string]int, replicaCount int, readOnlyReplicas []VInfo) (err error) {
	orphanFileIds := make([]string, 0, len(orphanReplicaFileIds))
	for fid, foundInReplicaCount := range orphanReplicaFileIds {
		// Default safety net: only purge fids every replica reported as
		// orphan. -forcePurging bypasses this for operators who've already
		// decided they're OK with the single-replica evidence.
		if foundInReplicaCount == replicaCount || *c.forcePurging {
			orphanFileIds = append(orphanFileIds, fid)
		}
	}
	if len(orphanFileIds) == 0 {
		return nil
	}
	if *c.verbose {
		fmt.Fprintf(c.writer, "purging process for volume %d.\n", volumeId)
	}

	for _, vinfo := range readOnlyReplicas {
		putBack, markErr := volumeServerNeedles{c.env.option.GrpcDialOption}.makeWritable(&restoreReplica{vinfo: vinfo}, volumeId)
		if putBack != nil {
			defer func() {
				if backErr := putBack(); backErr != nil {
					err = errors.Join(err, fmt.Errorf("mark %v read-only again: %w", vinfo.server, backErr))
				}
			}()
		}
		if errors.Is(markErr, errDiskSpaceLow) {
			continue // without a mark, it takes deletes
		}
		if markErr != nil {
			// Replicas flipped writable earlier roll back via the defer.
			return fmt.Errorf("mark %v writable: %v", vinfo.server, markErr)
		}
		fmt.Fprintf(c.writer, "temporarily marked %d on server %v writable for forced purge\n", volumeId, vinfo.server)
	}

	if *c.verbose {
		fmt.Fprintf(c.writer, "purging files from volume %d\n", volumeId)
	}

	if err := c.purgeFileIdsForOneVolume(volumeId, orphanFileIds); err != nil {
		return fmt.Errorf("purging volume %d: %v", volumeId, err)
	}
	return nil
}

func (c *commandVolumeFsck) collectOneVolumeFileIds(dataNodeId string, volumeId uint32, vinfo VInfo) error {

	if *c.verbose {
		fmt.Fprintf(c.writer, "collecting volume %d file ids from %s ...\n", volumeId, vinfo.server)
	}

	var content []byte
	var err error
	if vinfo.isEcVolume {
		content, err = c.copyEcIndex(volumeId, vinfo)
	} else {
		content, err = c.copyVolumeFile(vinfo.server, volumeId, vinfo, ".idx")
	}
	if err != nil {
		return err
	}

	idxFilename := getVolumeFileIdFile(c.tempFolder, dataNodeId, volumeId)
	if err = writeToFile(content, idxFilename); err != nil {
		return fmt.Errorf("failed to store the index of volume %d from %s: %v", volumeId, vinfo.server, err)
	}
	return nil

}

// copyEcIndex returns the index of an EC volume with a tombstone for every
// needle that one of its shard holders has deleted. A holder journals its own
// deletes in .ecj, and a rebuild there folds them into its own .ecx.
func (c *commandVolumeFsck) copyEcIndex(volumeId uint32, vinfo VInfo) (content []byte, err error) {
	var tombstones []byte
	for _, holder := range vinfo.ecHolders {
		// The journal first: a delete that a rebuild folds in between is then
		// in the index.
		journal, err := c.copyVolumeFile(holder, volumeId, vinfo, ".ecj")
		if err != nil {
			return nil, fmt.Errorf("delete journal on %s: %w", holder, err)
		}
		if len(journal)%types.NeedleIdSize != 0 {
			return nil, fmt.Errorf("delete journal on %s: %d bytes is not a whole number of needle ids", holder, len(journal))
		}
		for ; len(journal) > 0; journal = journal[types.NeedleIdSize:] {
			tombstones = append(tombstones, needle_map.ToBytes(types.BytesToNeedleId(journal[:types.NeedleIdSize]), types.Offset{}, types.TombstoneFileSize)...)
		}
		index, err := c.copyVolumeFile(holder, volumeId, vinfo, ".ecx")
		if err != nil {
			return nil, fmt.Errorf("index on %s: %w", holder, err)
		}
		if len(index)%types.NeedleMapEntrySize != 0 {
			return nil, fmt.Errorf("index on %s: %d bytes is not a whole number of entries", holder, len(index))
		}
		if holder == vinfo.server {
			content = index
			continue
		}
		if err = idx.WalkIndexFile(bytes.NewReader(index), 0, func(key types.NeedleId, _ types.Offset, size types.Size) error {
			if size.IsDeleted() {
				tombstones = append(tombstones, needle_map.ToBytes(key, types.Offset{}, types.TombstoneFileSize)...)
			}
			return nil
		}); err != nil {
			return nil, fmt.Errorf("index on %s: %w", holder, err)
		}
	}
	return append(content, tombstones...), nil
}

// copyVolumeFile reads one of the volume's files from server. A .ecj that does
// not exist reads as empty: nothing was deleted there.
func (c *commandVolumeFsck) copyVolumeFile(server pb.ServerAddress, volumeId uint32, vinfo VInfo, ext string) (content []byte, err error) {
	err = operation.WithVolumeServerClient(false, server, c.env.option.GrpcDialOption,
		func(volumeServerClient volume_server_pb.VolumeServerClient) error {
			copyFileClient, err := volumeServerClient.CopyFile(context.Background(), &volume_server_pb.CopyFileRequest{
				VolumeId:                 volumeId,
				Ext:                      ext,
				CompactionRevision:       math.MaxUint32,
				StopOffset:               math.MaxInt64,
				Collection:               vinfo.collection,
				IsEcVolume:               vinfo.isEcVolume,
				IgnoreSourceFileNotFound: ext == ".ecj",
			})
			if err != nil {
				return fmt.Errorf("failed to start copying volume %d%s: %v", volumeId, ext, err)
			}

			var buf bytes.Buffer
			for {
				resp, err := copyFileClient.Recv()
				if errors.Is(err, io.EOF) {
					break
				}
				if err != nil {
					return err
				}
				buf.Write(resp.FileContent)
			}
			content = buf.Bytes()
			return nil
		})
	return
}

type Item struct {
	vid        uint32
	fileKey    uint64
	cookie     uint32
	path       util.FullPath
	hardLinkId []byte
	purgePath  bool
}

// writeTo writes the item as readFilerFileIdItems reads it. buffer has
// readbufferSize bytes.
func (i *Item) writeTo(w io.Writer, buffer []byte) error {
	util.Uint64toBytes(buffer, i.fileKey)
	util.Uint32toBytes(buffer[8:], i.cookie)
	util.Uint32toBytes(buffer[12:], uint32(len(i.path)))
	if _, err := w.Write(buffer); err != nil {
		return err
	}
	if _, err := w.Write([]byte(i.path)); err != nil {
		return err
	}
	util.Uint32toBytes(buffer[:4], uint32(len(i.hardLinkId)))
	if _, err := w.Write(buffer[:4]); err != nil {
		return err
	}
	_, err := w.Write(i.hardLinkId)
	return err
}

// lockedWriter serializes concurrent writers — the traversal, the consumer,
// and the purge workers all log through c.writer at the same time.
type lockedWriter struct {
	mu sync.Mutex
	w  io.Writer
}

func (lw *lockedWriter) Write(p []byte) (int, error) {
	lw.mu.Lock()
	defer lw.mu.Unlock()
	return lw.w.Write(p)
}

func (c *commandVolumeFsck) readFilerFileIdFile(volumeId uint32, fn func(needleId types.NeedleId, itemPath util.FullPath, hardLinkId []byte)) error {
	return c.readFilerFileIdItems(volumeId, func(item *Item) {
		fn(types.NeedleId(item.fileKey), item.path, item.hardLinkId)
	})
}

// readFilerFileIdItems calls fn with each chunk of the volume that a file
// references. The item is used again for the next one.
func (c *commandVolumeFsck) readFilerFileIdItems(volumeId uint32, fn func(item *Item)) error {
	fp, err := os.Open(getFilerFileIdFile(c.tempFolder, volumeId))
	if err != nil {
		return err
	}
	defer fp.Close()

	br := bufio.NewReaderSize(fp, 64*1024)
	buffer := make([]byte, readbufferSize)
	pathBuf := make([]byte, 512)
	var readSize int
	var readErr error
	item := &Item{vid: volumeId}
	for {
		readSize, readErr = io.ReadFull(br, buffer)
		if errors.Is(readErr, io.EOF) {
			break
		}
		if readErr != nil {
			return fmt.Errorf("read fid header for volume %d: %w", volumeId, readErr)
		}
		if readSize != readbufferSize {
			return fmt.Errorf("read fid header size mismatch for volume %d: got %d want %d", volumeId, readSize, readbufferSize)
		}
		item.fileKey = util.BytesToUint64(buffer[:8])
		item.cookie = util.BytesToUint32(buffer[8:12])
		pathSize := util.BytesToUint32(buffer[12:16])
		if int(pathSize) > len(pathBuf) {
			pathBuf = make([]byte, pathSize)
		}
		n, err := io.ReadFull(br, pathBuf[:pathSize])
		if err != nil {
			return fmt.Errorf("read fid path for volume %d,%x%08x: %w", volumeId, item.fileKey, item.cookie, err)
		}
		if n != int(pathSize) {
			return fmt.Errorf("read fid path size mismatch for volume %d,%x%08x: got %d want %d", volumeId, item.fileKey, item.cookie, n, pathSize)
		}
		item.path = util.FullPath(string(pathBuf[:pathSize]))
		item.hardLinkId = nil
		if _, err := io.ReadFull(br, buffer[:4]); err != nil {
			return fmt.Errorf("read fid hard link id size for volume %d,%x%08x: %w", volumeId, item.fileKey, item.cookie, err)
		}
		if hardLinkIdSize := util.BytesToUint32(buffer[:4]); hardLinkIdSize > 0 {
			item.hardLinkId = make([]byte, int(hardLinkIdSize))
			if _, err := io.ReadFull(br, item.hardLinkId); err != nil {
				return fmt.Errorf("read fid hard link id for volume %d,%x%08x: %w", volumeId, item.fileKey, item.cookie, err)
			}
		}
		fn(item)
	}
	return nil
}

func (c *commandVolumeFsck) oneVolumeFileIdsCheckOneVolume(dataNodeId string, volumeId uint32, queuePurge func(purgeItem)) (err error) {
	if *c.verbose {
		fmt.Fprintf(c.writer, "find missing file chunks in dataNodeId %s volume %d ...\n", dataNodeId, volumeId)
	}

	db := needle_map.NewMemDb()
	defer db.Close()

	if err = db.LoadFromIdx(getVolumeFileIdFile(c.tempFolder, dataNodeId, volumeId)); err != nil {
		return
	}
	// path -> whether its purge is queued
	seenPaths := make(map[util.FullPath]bool)
	if err = c.readFilerFileIdFile(volumeId, func(needleId types.NeedleId, itemPath util.FullPath, hardLinkId []byte) {
		if _, found := db.Get(needleId); found {
			return
		}
		queued, seen := seenPaths[itemPath]
		if !seen {
			fmt.Fprintf(c.writer, "%s\n", itemPath)
		}
		_, pastSpan := c.pastSpanChunks.Load(pastSpanChunk{path: itemPath, volumeId: volumeId, needleId: needleId})
		purge := !queued && queuePurge != nil && !pastSpan
		seenPaths[itemPath] = queued || purge
		if purge {
			queuePurge(purgeItem{path: itemPath, hardLinkId: hardLinkId})
		}
	}); err != nil {
		return
	}
	return nil
}

type purgeItem struct {
	path       util.FullPath
	hardLinkId []byte
}

type pastSpanChunk struct {
	path     util.FullPath
	volumeId uint32
	needleId types.NeedleId
}

const (
	purgeBatchSize         = 64
	purgeChannelBufferSize = 4096
)

// startPurgeWorkers fans deletes across at least one worker, handing each
// one batches of the paths already queued for it, and returns a queue
// function plus a finish function that closes the channels and waits for
// in-flight deletes. Paths that share a hard link id always land on the
// same worker, so their shared hard-link counter updates stay serialized.
func startPurgeWorkers(workers int, deleteFn func([]purgeItem)) (queue func(purgeItem), finish func()) {
	if workers < 1 {
		workers = 1
	}
	chans := make([]chan purgeItem, workers)
	var wg sync.WaitGroup
	for w := range chans {
		chans[w] = make(chan purgeItem, purgeChannelBufferSize)
		wg.Add(1)
		go func(ch <-chan purgeItem) {
			defer wg.Done()
			batch := make([]purgeItem, 0, purgeBatchSize)
			for it := range ch {
				batch = append(batch, it)
			drain:
				for len(batch) < purgeBatchSize {
					select {
					case next, ok := <-ch:
						if !ok {
							break drain
						}
						batch = append(batch, next)
					default:
						break drain
					}
				}
				deleteFn(batch)
				batch = batch[:0]
			}
		}(chans[w])
	}
	return func(it purgeItem) {
			key := []byte(it.path)
			if len(it.hardLinkId) > 0 {
				key = it.hardLinkId
			}
			chans[int(uint32(util.HashToInt32(key))%uint32(workers))] <- it
		}, func() {
			for _, ch := range chans {
				close(ch)
			}
			wg.Wait()
		}
}

func (c *commandVolumeFsck) httpDelete(items []purgeItem) {
	if len(items) == 0 {
		return
	}
	deleted := make(map[util.FullPath]struct{}, len(items))
	localPurgedDirs := make(map[util.FullPath]struct{})

	for _, it := range items {
		if _, ok := deleted[it.path]; ok {
			continue
		}
		if c.doHttpDelete(it.path) {
			deleted[it.path] = struct{}{}
			dir, _ := it.path.DirAndName()
			localPurgedDirs[util.FullPath(dir)] = struct{}{}
		}
	}

	if len(localPurgedDirs) > 0 {
		c.purgedDirsLock.Lock()
		for dir := range localPurgedDirs {
			c.purgedDirs[dir] = struct{}{}
		}
		c.purgedDirsLock.Unlock()
	}
}

func (c *commandVolumeFsck) doHttpDelete(path util.FullPath) bool {
	req, err := http.NewRequest(http.MethodDelete, "", nil)
	if err != nil {
		fmt.Fprintf(c.writer, "HTTP delete request error: %v\n", err)
		return false
	}

	req.URL = &url.URL{
		Scheme: "http",
		Host:   c.env.FilerAddress().ToHttpAddress(),
		Path:   string(path),
	}

	if c.filerSigningKey != "" {
		encodedJwt := security.GenJwtForFilerServer(security.SigningKey(c.filerSigningKey), jwtFilerTokenExpirationSeconds)
		req.Header.Set("Authorization", security.BearerPrefix+string(encodedJwt))
	}

	if *c.verbose {
		fmt.Fprintf(c.writer, "full HTTP delete request to be sent: %v\n", req)
	}

	resp, err := util_http.GetGlobalHttpClient().Do(req)
	if err != nil {
		fmt.Fprintf(c.writer, "DELETE fetch error: %v\n", err)
		return false
	}
	defer resp.Body.Close()

	if *c.verbose {
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			fmt.Fprintf(c.writer, "DELETE response error: %v\n", err)
		}
		fmt.Fprintln(c.writer, "delete response Status : ", resp.Status)
		fmt.Fprintln(c.writer, "delete response Headers : ", resp.Header)
		if len(body) > 0 {
			fmt.Fprintln(c.writer, "delete response Body : ", string(body))
		}
	} else if _, err := io.Copy(io.Discard, resp.Body); err != nil {
		fmt.Fprintf(c.writer, "DELETE response error: %v\n", err)
	}

	if resp.StatusCode >= http.StatusMultipleChoices {
		fmt.Fprintf(c.writer, "DELETE %s failed: %s\n", path, resp.Status)
		return false
	}
	return true
}

// purgeEmptyDirectories removes the directories emptied by the purged entries, walking up while each parent is empty too.
func (c *commandVolumeFsck) purgeEmptyDirectories() {
	candidates := make(map[util.FullPath]struct{})
	c.purgedDirsLock.Lock()
	for dir := range c.purgedDirs {
		for d := dir; c.canPurgeDirectory(d); {
			candidates[d] = struct{}{}
			parent, _ := d.DirAndName()
			d = util.FullPath(parent)
		}
	}
	c.purgedDirsLock.Unlock()

	dirs := make([]util.FullPath, 0, len(candidates))
	for dir := range candidates {
		dirs = append(dirs, dir)
	}
	// deepest first, so a directory is only tried once its children are gone
	sort.Slice(dirs, func(i, j int) bool { return len(dirs[i]) > len(dirs[j]) })

	for _, dir := range dirs {
		entry, _, _, lookupErr := filer_pb.GetEntry(context.Background(), c.env, dir)
		if lookupErr != nil && !errors.Is(lookupErr, filer_pb.ErrNotFound) {
			fmt.Fprintf(c.writer, "lookup directory %s: %v\n", dir, lookupErr)
			continue
		}
		if entry == nil || entry.IsKeptWhenEmpty() {
			continue
		}
		// a zero mtime turns the delete's condition off, leaving nothing to hold it to
		mtime := entry.Attributes.GetMtime()
		if mtime <= 0 || mtime >= time.Now().Add(-directoryQuietPeriod).Unix() {
			continue
		}
		if err := c.deleteEmptyDirectory(dir, entry.Attributes); err != nil {
			if !errors.Is(err, filer.ErrNonEmptyFolder) {
				fmt.Fprintf(c.writer, "delete empty directory %s: %v\n", dir, err)
			}
			continue
		}
		fmt.Fprintf(c.writer, "deleted empty directory %s\n", dir)
	}
}

// deleteEmptyDirectory deletes dir unless it changed since it was looked up,
// so a directory promoted to an S3 object meanwhile survives. The delete is
// not recursive, leaving the filer to reject a directory that is not empty.
func (c *commandVolumeFsck) deleteEmptyDirectory(dir util.FullPath, attr *filer_pb.FuseAttributes) error {
	parent, name := dir.DirAndName()
	sec, ns, ok := deleteEntryCutoff(attr.GetMtime(), attr.GetMtimeNs())
	if !ok {
		return nil
	}
	return c.env.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.DeleteEntry(context.Background(), &filer_pb.DeleteEntryRequest{
			Directory:            parent,
			Name:                 name,
			IfNotModifiedAfter:   sec,
			IfNotModifiedAfterNs: ns,
		})
		if err != nil {
			return err
		}
		if resp.Error != "" {
			return filer.DeleteEntryError(resp.Error)
		}
		return nil
	})
}

func (c *commandVolumeFsck) canPurgeDirectory(dir util.FullPath) bool {
	if string(dir) == "/" {
		return false
	}
	// deleting a bucket drops its whole collection
	parent, _ := dir.DirAndName()
	return string(dir) != c.bucketsPath && parent != c.bucketsPath
}

func (c *commandVolumeFsck) oneVolumeFileIdsSubtractFilerFileIds(dataNodeId string, volumeId uint32, vinfo *VInfo, modifyFrom, cutoffFrom uint64) (inUseCount uint64, orphanFileIds []string, orphanDataSize uint64, err error) {

	volumeFileIdDb := needle_map.NewMemDb()
	defer volumeFileIdDb.Close()

	if err = volumeFileIdDb.LoadFromIdx(getVolumeFileIdFile(c.tempFolder, dataNodeId, volumeId)); err != nil {
		err = fmt.Errorf("failed to LoadFromIdx %+v", err)
		return
	}

	if err = c.readFilerFileIdFile(volumeId, func(filerNeedleId types.NeedleId, itemPath util.FullPath, _ []byte) {
		inUseCount++
		if *c.verifyNeedle && !vinfo.isEcVolume {
			if needleValue, ok := volumeFileIdDb.Get(filerNeedleId); ok && !needleValue.Size.IsDeleted() {
				if _, err := readNeedleStatus(c.env.option.GrpcDialOption, vinfo.server, volumeId, *needleValue); err != nil {
					// files may be deleted during copying filesIds
					if !strings.Contains(err.Error(), storage.ErrorDeleted.Error()) {
						fmt.Fprintf(c.writer, "failed to read %d:%s needle status of file %s: %+v\n",
							volumeId, filerNeedleId.String(), itemPath, err)
						if *c.forcePurging {
							return
						}
					}
				}
			}
		}

		if err = volumeFileIdDb.Delete(filerNeedleId); err != nil && *c.verbose {
			fmt.Fprintf(c.writer, "failed to nm.delete %s(%+v): %+v", itemPath, filerNeedleId, err)
		}
	}); err != nil {
		err = fmt.Errorf("failed to readFilerFileIdFile %+v", err)
		return
	}

	var orphanFileCount uint64
	if err = volumeFileIdDb.AscendingVisit(func(n needle_map.NeedleValue) error {
		if n.Size.IsDeleted() {
			return nil
		}
		if !vinfo.isEcVolume && (cutoffFrom > 0 || modifyFrom > 0 || len(c.formerGroups) > 0) {
			return operation.WithVolumeServerClient(false, vinfo.server, c.env.option.GrpcDialOption,
				func(volumeServerClient volume_server_pb.VolumeServerClient) error {
					resp, err := volumeServerClient.ReadNeedleMeta(context.Background(), &volume_server_pb.ReadNeedleMetaRequest{
						VolumeId: volumeId,
						NeedleId: types.NeedleIdToUint64(n.Key),
						Offset:   n.Offset.ToActualOffset(),
						Size:     int32(n.Size),
					})
					if err != nil {
						return fmt.Errorf("read needle meta with id %d from volume %d: %v", n.Key, volumeId, err)
					}
					if (modifyFrom == 0 || modifyFrom <= resp.AppendAtNs) && (cutoffFrom == 0 || resp.AppendAtNs <= cutoffFrom) {
						fid := n.Key.FileId(volumeId)
						orphanFileIds = append(orphanFileIds, fid)
						if len(c.formerGroups) > 0 {
							c.orphanAppendAtNs[fid] = max(c.orphanAppendAtNs[fid], resp.AppendAtNs)
						}
						orphanFileCount++
						orphanDataSize += uint64(n.Size)
					}
					return nil
				})
		} else {
			if vinfo.isEcVolume && (cutoffFrom > 0 || modifyFrom > 0) {
				if *c.verbose {
					fmt.Fprintf(c.writer, "skipping time-based filtering for EC volume %d (cutoffFrom=%d, modifyFrom=%d)\n", volumeId, cutoffFrom, modifyFrom)
				}
			}
			orphanFileIds = append(orphanFileIds, n.Key.FileId(volumeId))
			orphanFileCount++
			orphanDataSize += uint64(n.Size)
		}
		return nil
	}); err != nil {
		err = fmt.Errorf("failed to AscendingVisit %+v", err)
		return
	}

	if orphanFileCount > 0 {
		pct := float64(orphanFileCount*100) / (float64(orphanFileCount + inUseCount))
		fmt.Fprintf(c.writer, "dataNode:%s\tvolume:%d\tentries:%d\torphan:%d\t%.2f%%\t%dB\n",
			dataNodeId, volumeId, orphanFileCount+inUseCount, orphanFileCount, pct, orphanDataSize)
	}

	return

}

type VInfo struct {
	server     pb.ServerAddress
	collection string
	isEcVolume bool
	isReadOnly bool
	canDelete  bool // read-only, but it takes deletes
	// ecHolders are the servers holding shards of an EC volume, on the one
	// entry that stands for it.
	ecHolders []pb.ServerAddress
}

func (c *commandVolumeFsck) collectVolumeIds() (volumeIdToServer map[string]map[uint32]VInfo, err error) {

	if *c.verbose {
		fmt.Fprintf(c.writer, "collecting volume id and locations from master ...\n")
	}

	volumeIdToServer = make(map[string]map[uint32]VInfo)
	c.knownCollections = make(map[uint32]string)
	// collect topology information
	topologyInfo, _, err := collectTopologyInfo(c.env, 0)
	if err != nil {
		return
	}

	// An EC volume is listed once, under a server that holds shards of its last
	// encode. A server that was away can come back with shards of an earlier one,
	// which are not part of the volume.
	ecNodes := make(map[uint32]string)
	lastEncode := make(map[uint32]int64)
	eachDataNode(topologyInfo, func(_ DataCenterId, _ RackId, t *master_pb.DataNodeInfo) {
		for _, diskInfo := range t.DiskInfos {
			for _, ecShardInfo := range diskInfo.EcShardInfos {
				if _, found := ecNodes[ecShardInfo.Id]; !found || ecShardInfo.EncodeTsNs > lastEncode[ecShardInfo.Id] {
					ecNodes[ecShardInfo.Id] = t.GetId()
					lastEncode[ecShardInfo.Id] = ecShardInfo.EncodeTsNs
				}
			}
		}
	})
	ecHolders := make(map[uint32][]pb.ServerAddress)
	eachDataNode(topologyInfo, func(dc DataCenterId, rack RackId, t *master_pb.DataNodeInfo) {
		var volumeCount, ecShardCount int
		dataNodeId := t.GetId()
		server := pb.NewServerAddressFromDataNode(t)
		volumeIdToServer[dataNodeId] = make(map[uint32]VInfo)
		hasShards := make(map[uint32]bool)
		for _, diskInfo := range t.DiskInfos {
			for _, ecShardInfo := range diskInfo.EcShardInfos {
				ecShardCount += 1
				c.knownCollections[ecShardInfo.Id] = ecShardInfo.Collection
				hasShards[ecShardInfo.Id] = true
				// zero: the server does not tell
				if ecShardInfo.EncodeTsNs != 0 && ecShardInfo.EncodeTsNs < lastEncode[ecShardInfo.Id] {
					continue
				}
				if !slices.Contains(ecHolders[ecShardInfo.Id], server) {
					ecHolders[ecShardInfo.Id] = append(ecHolders[ecShardInfo.Id], server)
				}
				if ecNodes[ecShardInfo.Id] != dataNodeId {
					continue
				}
				volumeIdToServer[dataNodeId][ecShardInfo.Id] = VInfo{
					server:     server,
					collection: ecShardInfo.Collection,
					isEcVolume: true,
					isReadOnly: true,
				}
			}
		}
		for _, diskInfo := range t.DiskInfos {
			for _, vi := range diskInfo.VolumeInfos {
				volumeCount += 1
				c.knownCollections[vi.Id] = vi.Collection
				// Beside shards of the same id, a normal volume's index lacks the
				// needles of the shards.
				if hasShards[vi.Id] {
					continue
				}
				volumeIdToServer[dataNodeId][vi.Id] = VInfo{
					server:     server,
					collection: vi.Collection,
					isEcVolume: false,
					isReadOnly: vi.ReadOnly,
					canDelete:  vi.ReadOnlyCanDelete,
				}
			}
		}
		if *c.verbose {
			fmt.Fprintf(c.writer, "dn %+v collected %d volumes and %d ec shards.\n", dataNodeId, volumeCount, ecShardCount)
		}
	})
	for volumeId, dataNodeId := range ecNodes {
		vinfo := volumeIdToServer[dataNodeId][volumeId]
		vinfo.ecHolders = ecHolders[volumeId]
		volumeIdToServer[dataNodeId][volumeId] = vinfo
	}
	return
}

func (c *commandVolumeFsck) purgeFileIdsForOneVolume(volumeId uint32, fileIds []string) (err error) {
	fmt.Fprintf(c.writer, "purging orphan data for volume %d...\n", volumeId)
	locations, found := c.env.MasterClient.GetLocations(volumeId)
	if !found {
		return fmt.Errorf("failed to find volume %d locations", volumeId)
	}

	resultChan := make(chan []*volume_server_pb.DeleteResult, len(locations))
	var wg sync.WaitGroup
	for _, location := range locations {
		wg.Add(1)
		go func(server pb.ServerAddress, fidList []string) {
			defer wg.Done()

			deleteResults := operation.DeleteFileIdsAtOneVolumeServer(context.Background(), server, c.env.option.GrpcDialOption, fidList, false, false)
			if deleteResults != nil {
				resultChan <- deleteResults
			}

		}(location.ServerAddress(), fileIds)
	}
	wg.Wait()
	close(resultChan)

	for results := range resultChan {
		for _, result := range results {
			if result.Error != "" {
				fmt.Fprintf(c.writer, "purge error: %s\n", result.Error)
			}
		}
	}

	return
}

func getVolumeFileIdFile(tempFolder string, dataNodeid string, vid uint32) string {
	return filepath.Join(tempFolder, fmt.Sprintf("%s_%d.idx", dataNodeid, vid))
}

func getFilerFileIdFile(tempFolder string, vid uint32) string {
	return filepath.Join(tempFolder, fmt.Sprintf("%d.fid", vid))
}

func writeToFile(bytes []byte, fileName string) error {
	flags := os.O_WRONLY | os.O_CREATE | os.O_TRUNC
	dst, err := os.OpenFile(fileName, flags, 0644)
	if err != nil {
		return err
	}
	defer dst.Close()

	_, err = dst.Write(bytes)
	return err
}

// validateSelectedVolumeIDs rejects IDs the master does not list, unless the
// reverse filer scan is looking for references to exactly those volumes.
func validateSelectedVolumeIDs(requested, known map[uint32]bool, allowMissing bool) ([]uint32, error) {
	var missing []uint32
	for vid := range requested {
		if !known[vid] {
			missing = append(missing, vid)
		}
	}
	if len(missing) == 0 {
		return nil, nil
	}
	sort.Slice(missing, func(i, j int) bool { return missing[i] < missing[j] })
	if !allowMissing {
		return nil, fmt.Errorf("volume(s) not found on master: %v", missing)
	}
	return missing, nil
}

// validateMissingVolumeCollectionFilter fails closed because a deleted volume
// has no master metadata from which fsck can verify its collection.
func validateMissingVolumeCollectionFilter(missing []uint32, matcher *wildcard.CollectionMatcher) error {
	if len(missing) == 0 || matcher == nil {
		return nil
	}
	return fmt.Errorf("cannot apply -collection=%q to missing volume(s) %v: their collection is unknown", matcher.String(), missing)
}

// validateMissingVolumePurgeConfirmation requires operators to distinguish
// permanent retirement from a master that temporarily lost an offline server.
func validateMissingVolumePurgeConfirmation(missing []uint32, purgeAbsent, confirmed bool) error {
	if len(missing) == 0 || !purgeAbsent || confirmed {
		return nil
	}
	return fmt.Errorf("refusing to purge Filer entries for volume(s) absent from master: %v; verify all expected volumes are connected and pass -confirmMissingVolumeDeletion", missing)
}
