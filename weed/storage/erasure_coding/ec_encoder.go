package erasure_coding

import (
	"context"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/klauspost/reedsolomon"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/storage/backend"
	"github.com/seaweedfs/seaweedfs/weed/storage/idx"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle_map"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const (
	DataShardsCount             = 10
	ParityShardsCount           = 4
	TotalShardsCount            = DataShardsCount + ParityShardsCount
	MaxShardCount               = 32 // Maximum number of shards since ShardBits is uint32 (bits 0-31)
	MinTotalDisks               = TotalShardsCount/ParityShardsCount + 1
	ErasureCodingLargeBlockSize = 1024 * 1024 * 1024 // 1GB
	ErasureCodingSmallBlockSize = 1024 * 1024        // 1MB
)

// WriteSortedFileFromIdx generates .ecx file from existing .idx file
// all keys are sorted in ascending order
func WriteSortedFileFromIdx(baseFileName string, ext string) (e error) {

	nm, err := readNeedleMap(baseFileName)
	if nm != nil {
		defer nm.Close()
	}
	if err != nil {
		return fmt.Errorf("readNeedleMap: %w", err)
	}

	ecxFile, err := os.OpenFile(baseFileName+ext, os.O_TRUNC|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open ecx file: %w", err)
	}
	defer ecxFile.Close()

	err = nm.AscendingVisit(func(value needle_map.NeedleValue) error {
		bytes := value.ToBytes()
		_, writeErr := ecxFile.Write(bytes)
		return writeErr
	})

	if err != nil {
		return fmt.Errorf("failed to visit idx file: %w", err)
	}

	if err = ecxFile.Sync(); err != nil {
		return fmt.Errorf("failed to sync %s: %w", baseFileName+ext, err)
	}

	return nil
}

// WriteEcFiles generates .ec00 ~ .ec13 files from baseFileName.dat. Pass
// BackgroundECContext for the default ratio, or an explicit ctx for a configured
// (e.g. custom-ratio) layout. It returns the bitrot protection (per-shard block
// CRC32C) computed during the single encode pass; the caller persists it as a
// <base>.ecsum sidecar, and persists ctx.BlockSize and ctx.DatFileSize (both
// set here, from one measurement of the .dat) to the .vif so readers resolve
// the shard block layout.
func WriteEcFiles(baseFileName string, ctx *ECContext) (*volume_server_pb.EcBitrotProtection, error) {
	return WriteEcFilesContext(context.Background(), baseFileName, ctx)
}

// WriteEcFilesContext is WriteEcFiles that stops once cancelCtx is done. The
// shard files are then incomplete, and the caller must delete them.
func WriteEcFilesContext(cancelCtx context.Context, baseFileName string, ctx *ECContext) (*volume_server_pb.EcBitrotProtection, error) {
	if ctx == nil {
		ctx = NewDefaultECContext("", 0)
	} else if ctx.Total() == 0 {
		// Fill the placeholder in place rather than swapping the pointer: the
		// caller reads BlockSize and DatFileSize back off the context it
		// passed, and a replacement leaves it holding the zero values.
		ctx.DataShards, ctx.ParityShards = DataShardsCount, ParityShardsCount
	}
	// Always encode with the uniform block layout, sized for this .dat. Both
	// the block size and the .dat length it was derived from are left on ctx,
	// so the caller persists a .vif whose two fields describe one measurement
	// — a second stat could see a different size on a volume still taking
	// writes.
	fi, err := os.Stat(baseFileName + ".dat")
	if err != nil {
		return nil, fmt.Errorf("failed to stat dat file: %w", err)
	}
	ctx.DatFileSize = fi.Size()
	ctx.BlockSize = UniformBlockSize(fi.Size(), ctx.DataShards)
	return generateEcFiles(cancelCtx, baseFileName, 256*1024, ctx.BlockSize, ctx.BlockSize, ctx)
}

// ValidateBlockSize reports whether a `.vif`-recorded shard block size is one
// an encoder could have produced. 0 means the legacy two-tier layout, which is
// always valid; anything positive must be a whole number of small blocks,
// because that is what UniformBlockSize rounds to. A negative or unaligned
// value is corruption, and using it would map every read to the wrong shard
// offset.
func ValidateBlockSize(blockSize int64) error {
	if blockSize == 0 {
		return nil
	}
	if blockSize < 0 || blockSize%ErasureCodingSmallBlockSize != 0 {
		return fmt.Errorf("invalid shard block size %d: expected 0 (legacy) or a multiple of %d",
			blockSize, ErasureCodingSmallBlockSize)
	}
	return nil
}

// UniformBlockSize returns the per-shard block size of the uniform layout for
// a .dat of the given size: ceil(datFileSize/dataShards) rounded up to a whole
// small block. For every input this equals the legacy layout's padded shard
// size, so only the byte placement differs between the two layouts, never the
// shard length.
func UniformBlockSize(datFileSize int64, dataShards int) int64 {
	perShard := (datFileSize + int64(dataShards) - 1) / int64(dataShards)
	blocks := (perShard + ErasureCodingSmallBlockSize - 1) / ErasureCodingSmallBlockSize
	if blocks < 1 {
		blocks = 1
	}
	return blocks * ErasureCodingSmallBlockSize
}

// ResolveRebuildECContext answers which shard layout a rebuild of baseFileName
// will use: the caller's context when it already states one, else the volume's
// own metadata — its `.vif` in any of the directories the rebuild can read,
// then the generation-0 bitrot sidecar, and only then the build defaults.
// Exported so a caller that must agree with the rebuild (the post-rebuild
// bitrot backfill writes a manifest describing these very shards) resolves
// once and uses the same answer, instead of re-deriving it from a narrower
// search and recording a layout the rebuild did not use.
func ResolveRebuildECContext(baseFileName string, ctx *ECContext, additionalDirs []string) (*ECContext, error) {
	if ctx == nil || ctx.Total() == 0 {
		// Resolve the layout from the .vif to preserve the original configuration.
		vifPath := findVifPath(baseFileName, additionalDirs)
		volumeInfo, _, foundVif, vifErr := volume_info.MaybeLoadVolumeInfo(vifPath)
		if vifErr != nil {
			// The .vif exists but cannot be read or parsed. Fail closed rather
			// than silently falling back to the default ratio, which would
			// rebuild a custom-ratio volume with the wrong layout. Pass an
			// explicit ctx to override.
			return nil, fmt.Errorf("RebuildEcFiles %s: cannot load .vif: %w", baseFileName, vifErr)
		}
		switch {
		case foundVif && volumeInfo.EcShardConfig != nil &&
			ValidEcShardCounts(volumeInfo.EcShardConfig.DataShards, volumeInfo.EcShardConfig.ParityShards):
			if bsErr := ValidateBlockSize(volumeInfo.EcShardConfig.GetBlockSize()); bsErr != nil {
				return nil, fmt.Errorf("RebuildEcFiles %s: %s: %w", baseFileName, vifPath, bsErr)
			}
			ctx = &ECContext{
				DataShards:   int(volumeInfo.EcShardConfig.DataShards),
				ParityShards: int(volumeInfo.EcShardConfig.ParityShards),
				BlockSize:    volumeInfo.EcShardConfig.GetBlockSize(),
			}
			glog.V(0).Infof("Rebuilding EC files for %s with config from .vif: %s", baseFileName, ctx.String())
		case foundVif && volumeInfo.EcShardConfig != nil:
			// A recorded-but-impossible ratio is corruption, not a reason to
			// substitute the default one: a 12+4 volume rebuilt as 10+4
			// reconstructs from the wrong matrix and never regenerates shards
			// 14-15. Pass an explicit ctx to override.
			return nil, fmt.Errorf("RebuildEcFiles %s: %s records invalid shard counts %d+%d",
				baseFileName, vifPath, volumeInfo.EcShardConfig.DataShards, volumeInfo.EcShardConfig.ParityShards)
		default:
			// No usable .vif: the bitrot sidecar records the same config at
			// encode time and is then the surviving authority. Reading the
			// default ratio and the legacy block size instead would rebuild
			// from the wrong geometry AND make the sidecar look like it
			// disagrees, which silently skips every checksum check below.
			if sidecarPath := findBitrotSidecar(0, baseFileName, baseFileName, additionalDirs...); sidecarPath != "" {
				cfg, cfgErr := EcShardConfigFromSidecarPath(sidecarPath)
				if cfgErr != nil {
					return nil, fmt.Errorf("RebuildEcFiles %s: no usable .vif and %w", baseFileName, cfgErr)
				}
				ctx = &ECContext{
					DataShards:   int(cfg.GetDataShards()),
					ParityShards: int(cfg.GetParityShards()),
					BlockSize:    cfg.GetBlockSize(),
				}
				glog.V(0).Infof("Rebuilding EC files for %s with config from the bitrot sidecar: %s", baseFileName, ctx.String())
				break
			}
			glog.V(0).Infof("Rebuilding EC files for %s with default config", baseFileName)
			ctx = NewDefaultECContext("", 0)
		}
	}
	return ctx, nil
}

// RebuildEcFiles rebuilds missing EC shard files. Pass BackgroundECContext to
// resolve the layout from the volume's .vif (falling back to the default ratio),
// or an explicit ctx when the caller already knows the shard layout.
// additionalDirs are extra directories to search for existing shard files,
// which handles multi-disk servers where shards may be spread across disks.
// When a bitrot checksum sidecar is present for the (generation-0) volume,
// present input shards are verified against it and corrupt ones are excluded
// from Reed-Solomon and regenerated; unsafeIgnoreSidecar bypasses that guard.
func RebuildEcFiles(baseFileName string, ctx *ECContext, unsafeIgnoreSidecar bool, additionalDirs ...string) ([]uint32, error) {
	ctx, err := ResolveRebuildECContext(baseFileName, ctx, additionalDirs)
	if err != nil {
		return nil, err
	}
	return generateMissingEcFiles(baseFileName, 256*1024, ctx, unsafeIgnoreSidecar, additionalDirs)
}

func ToExt(ecIndex int) string {
	return fmt.Sprintf(".ec%02d", ecIndex)
}

func generateEcFiles(cancelCtx context.Context, baseFileName string, bufferSize int, largeBlockSize int64, smallBlockSize int64, ctx *ECContext) (*volume_server_pb.EcBitrotProtection, error) {
	file, err := os.OpenFile(baseFileName+".dat", os.O_RDONLY, 0)
	if err != nil {
		return nil, fmt.Errorf("failed to open dat file: %w", err)
	}
	defer file.Close()

	fi, err := file.Stat()
	if err != nil {
		return nil, fmt.Errorf("failed to stat dat file: %w", err)
	}

	// One rolling-CRC builder per shard; fed as each shard's bytes are written.
	builders := make([]*shardChecksumBuilder, ctx.Total())
	for i := range builders {
		builders[i] = newShardChecksumBuilder(BitrotBlockSize)
	}

	glog.V(0).Infof("encodeDatFile %s.dat size:%d with EC context %s", baseFileName, fi.Size(), ctx.String())
	err = encodeDatFile(cancelCtx, fi.Size(), baseFileName, bufferSize, largeBlockSize, file, smallBlockSize, ctx, builders)
	if err != nil {
		return nil, fmt.Errorf("encodeDatFile: %w", err)
	}
	return buildProtectionFromBuilders(ctx, builders, BitrotBlockSize), nil
}

// findShardFile looks for a shard file at baseFileName+ext, then in additionalDirs.
func findShardFile(baseFileName string, ext string, additionalDirs []string) string {
	primary := baseFileName + ext
	if util.FileExists(primary) {
		return primary
	}
	baseName := filepath.Base(baseFileName)
	for _, dir := range additionalDirs {
		candidate := filepath.Join(dir, baseName+ext)
		if util.FileExists(candidate) {
			return candidate
		}
	}
	return ""
}

// generateMissingEcFiles takes no block sizes: Reed-Solomon reconstruction is
// layout-agnostic — it rebuilds a missing shard from the same offsets of the
// survivors — so the shard layout only ever reaches it through ctx.
func generateMissingEcFiles(baseFileName string, bufferSize int, ctx *ECContext, unsafeIgnoreSidecar bool, additionalDirs []string) (generatedShardIds []uint32, err error) {

	// Pass 1: discover which shards exist and which are missing,
	// opening input files but NOT creating output files yet.
	shardHasData := make([]bool, ctx.Total())
	shardPaths := make([]string, ctx.Total()) // non-empty for present shards (also the in-place output for a reclassified-corrupt shard)
	inputFiles := make([]*os.File, ctx.Total())
	presentCount := 0
	var zeroSized []int
	for shardId := 0; shardId < ctx.Total(); shardId++ {
		ext := ctx.ToExt(shardId)
		shardPath := findShardFile(baseFileName, ext, additionalDirs)
		if shardPath == "" {
			generatedShardIds = append(generatedShardIds, uint32(shardId))
			continue
		}
		if fi, statErr := os.Stat(shardPath); statErr == nil && fi.Size() == 0 {
			// A zero-sized shard file is residue of a failed operation, not a
			// shard; feeding it to Reed-Solomon fails the whole rebuild with a
			// size mismatch. Treat it as missing and regenerate over it in
			// place, like a reclassified-corrupt shard.
			glog.Warningf("shard %d for %s is zero-sized at %s; excluding from rebuild inputs and regenerating", shardId, baseFileName, shardPath)
			shardPaths[shardId] = shardPath
			zeroSized = append(zeroSized, shardId)
			generatedShardIds = append(generatedShardIds, uint32(shardId))
			continue
		}
		shardHasData[shardId] = true
		shardPaths[shardId] = shardPath
		inputFiles[shardId], err = os.OpenFile(shardPath, os.O_RDONLY, 0)
		if err != nil {
			return nil, err
		}
		defer inputFiles[shardId].Close()
		presentCount++
	}

	// Bitrot verify-and-exclude: when a generation-0 checksum sidecar is present
	// and valid, verify each present input shard against it and reclassify
	// corrupt ones as missing so Reed-Solomon regenerates them instead of
	// silently consuming corrupt bytes. corruptOwned marks shards whose
	// (corrupt) original file must be replaced in place at its discovered path.
	corruptOwned := make([]bool, ctx.Total())
	for _, shardId := range zeroSized {
		corruptOwned[shardId] = true
	}
	prot, status := loadRebuildSidecar(baseFileName, ctx, additionalDirs)
	switch status {
	case BitrotInvalid:
		if !unsafeIgnoreSidecar {
			return nil, fmt.Errorf("bitrot sidecar for %s is malformed/unverifiable; refusing to rebuild (pass unsafeIgnoreSidecar to override)", baseFileName)
		}
		glog.Warningf("bitrot sidecar for %s is malformed/unverifiable; proceeding because unsafeIgnoreSidecar is set", baseFileName)
	case BitrotOn:
		corrupt := make([]int, 0, ctx.Total())
		for shardId := 0; shardId < ctx.Total(); shardId++ {
			if !shardHasData[shardId] {
				continue
			}
			entry := shardChecksums(prot, uint32(shardId))
			if entry == nil {
				continue
			}
			mismatched, verr := verifyShardFileBlocks(shardPaths[shardId], entry, int64(prot.BlockSize))
			if verr != nil {
				// A read error means we cannot trust this shard as a Reed-Solomon
				// input. Exclude it (treat as corrupt) rather than silently
				// feeding possibly-corrupt bytes into reconstruction.
				glog.Warningf("bitrot: failed to verify present shard %d for %s: %v; excluding it", shardId, baseFileName, verr)
				corrupt = append(corrupt, shardId)
				continue
			}
			if len(mismatched) > 0 {
				corrupt = append(corrupt, shardId)
			}
		}
		if len(corrupt) > 0 {
			// Wholesale-mismatch guard (RS-arbiter conservative form): localized
			// bitrot touches a few shards; a stale/wrong sidecar mismatches more
			// than parity_shards. In that case refuse rather than excluding good
			// shards en masse.
			if len(corrupt) > ctx.ParityShards && !unsafeIgnoreSidecar {
				return nil, fmt.Errorf("bitrot sidecar suspect for %s: %d/%d present shards mismatch (> parity %d); refusing to rebuild (pass unsafeIgnoreSidecar to override)",
					baseFileName, len(corrupt), presentCount, ctx.ParityShards)
			}
			if presentCount-len(corrupt) < ctx.DataShards && !unsafeIgnoreSidecar {
				return nil, fmt.Errorf("bitrot: only %d verified-good shards for %s, need %d data shards; sidecar may be stale (pass unsafeIgnoreSidecar to override)",
					presentCount-len(corrupt), baseFileName, ctx.DataShards)
			}
			if !unsafeIgnoreSidecar {
				for _, shardId := range corrupt {
					glog.Warningf("bitrot: present shard %d for %s fails checksum; excluding from rebuild inputs and regenerating", shardId, baseFileName)
					shardHasData[shardId] = false
					corruptOwned[shardId] = true
					generatedShardIds = append(generatedShardIds, uint32(shardId))
					presentCount--
				}
			}
		}
	}

	// Pre-check: bail out before creating any output files.
	if presentCount < ctx.DataShards {
		return nil, fmt.Errorf("not enough shards to rebuild %s: found %d shards, need at least %d (data shards), missing shards: %v",
			baseFileName, presentCount, ctx.DataShards, generatedShardIds)
	}

	glog.V(0).Infof("rebuilding %s: %d shards present, %d missing %v, config %s",
		baseFileName, presentCount, len(generatedShardIds), generatedShardIds, ctx.String())

	// Pass 2: create output files for missing shards. Each one is written to a
	// temp file beside its final path (baseFileName+ext for a genuinely-absent
	// shard, the discovered location for a reclassified-corrupt one) and renamed
	// into place only after the rebuild (and checksum) succeed, so a failed or
	// interrupted rebuild never leaves a duplicate shard id or a half-written
	// file under a shard name.
	outputFiles := make([]*os.File, ctx.Total())
	writePaths := make([]string, ctx.Total())
	finalPaths := make([]string, ctx.Total())
	for shardId := 0; shardId < ctx.Total(); shardId++ {
		if shardHasData[shardId] {
			continue
		}
		finalPath := baseFileName + ctx.ToExt(shardId)
		if corruptOwned[shardId] && shardPaths[shardId] != "" {
			finalPath = shardPaths[shardId]
		}
		writePath := finalPath + ".rebuilding"
		outputFiles[shardId], err = os.OpenFile(writePath, os.O_TRUNC|os.O_WRONLY|os.O_CREATE, 0644)
		if err != nil {
			cleanupRebuildOutputs(outputFiles, writePaths)
			return nil, err
		}
		defer outputFiles[shardId].Close()
		writePaths[shardId] = writePath
		finalPaths[shardId] = finalPath
	}

	if err = rebuildEcFiles(shardHasData, inputFiles, outputFiles, ctx); err != nil {
		cleanupRebuildOutputs(outputFiles, writePaths)
		return nil, fmt.Errorf("rebuildEcFiles: %w", err)
	}

	// Verify regenerated shards against the sidecar. Reed-Solomon is
	// deterministic, so a regenerated shard that does NOT match the sidecar
	// means the sidecar is wrong/stale (not the shard) — fail closed rather than
	// publishing bytes we cannot trust. On ANY verification failure (sync, read
	// error, or mismatch) remove every generated output so the rebuild publishes
	// nothing: a genuinely-missing shard returns to missing; a reclassified-
	// corrupt shard keeps its untouched original.
	if status == BitrotOn && !unsafeIgnoreSidecar {
		for shardId := 0; shardId < ctx.Total(); shardId++ {
			if writePaths[shardId] == "" {
				continue
			}
			entry := shardChecksums(prot, uint32(shardId))
			if entry == nil {
				continue
			}
			if err = outputFiles[shardId].Sync(); err != nil {
				cleanupRebuildOutputs(outputFiles, writePaths)
				return nil, fmt.Errorf("sync regenerated shard %d: %w", shardId, err)
			}
			mismatched, verr := verifyShardFileBlocks(writePaths[shardId], entry, int64(prot.BlockSize))
			if verr != nil {
				cleanupRebuildOutputs(outputFiles, writePaths)
				return nil, fmt.Errorf("bitrot: verify regenerated shard %d for %s: %w", shardId, baseFileName, verr)
			}
			if len(mismatched) > 0 {
				cleanupRebuildOutputs(outputFiles, writePaths)
				return nil, fmt.Errorf("bitrot: regenerated shard %d for %s does not match sidecar (%d blocks differ); sidecar likely stale — aborting (pass unsafeIgnoreSidecar to override)",
					shardId, baseFileName, len(mismatched))
			}
		}
	}

	// Atomically move every rebuilt shard into place: a genuinely-missing one
	// onto its shard name, a reclassified-corrupt one over its original.
	for shardId := 0; shardId < ctx.Total(); shardId++ {
		if writePaths[shardId] == "" {
			continue
		}
		outputFiles[shardId].Close()
		if rerr := os.Rename(writePaths[shardId], finalPaths[shardId]); rerr != nil {
			cleanupRebuildOutputs(outputFiles, writePaths)
			return nil, fmt.Errorf("publish rebuilt shard %d (%s -> %s): %w", shardId, writePaths[shardId], finalPaths[shardId], rerr)
		}
		if derr := util.FsyncDir(filepath.Dir(finalPaths[shardId])); derr != nil {
			cleanupRebuildOutputs(outputFiles, writePaths)
			return nil, fmt.Errorf("publish rebuilt shard %d: %w", shardId, derr)
		}
	}
	return
}

// cleanupRebuildOutputs removes every generated temp output on a failed
// rebuild, so no unverified bytes are published: a reclassified-corrupt
// shard's untouched original is left in place and a genuinely-missing shard
// returns to missing.
func cleanupRebuildOutputs(outputFiles []*os.File, writePaths []string) {
	for i := range writePaths {
		if writePaths[i] == "" {
			continue
		}
		if outputFiles[i] != nil {
			outputFiles[i].Close()
		}
		os.Remove(writePaths[i])
	}
}

// findVifPath locates the volume's `.vif` for a rebuild: next to the shards
// first, then in every directory the caller also handed us — the index
// directory of a split `-dir`/`-dir.idx` layout, and the sibling disks of a
// multi-disk server, where `.ecx`/`.ecj`/`.vif` may live while this disk holds
// only shards. Returns the data-base path when nothing exists, so the caller's
// "not found" handling stays on the canonical name.
func findVifPath(baseFileName string, additionalDirs []string) string {
	dataPath := baseFileName + ".vif"
	candidates := []string{dataPath}
	base := filepath.Base(baseFileName)
	for _, dir := range additionalDirs {
		if dir == "" {
			continue
		}
		candidates = append(candidates, filepath.Join(dir, base)+".vif")
	}
	for _, c := range candidates {
		if _, err := os.Stat(c); err == nil {
			return c
		}
	}
	return dataPath
}

// loadRebuildSidecar loads and validates the generation-0 checksum sidecar for a
// rebuild. RebuildEcFiles operates on the un-suffixed (generation 0) shard
// names, so only the legacy sidecar is relevant here. Returns BitrotOff when
// absent or describing a different generation/config, BitrotInvalid on a
// self-integrity/manifest failure, BitrotOn when usable.
func loadRebuildSidecar(baseFileName string, ctx *ECContext, additionalDirs []string) (*volume_server_pb.EcBitrotProtection, BitrotStatus) {
	path := findBitrotSidecar(0, baseFileName, baseFileName, additionalDirs...)
	if path == "" {
		return nil, BitrotOff
	}
	prot, err := LoadBitrotSidecar(path)
	if err != nil {
		glog.Warningf("bitrot: sidecar %s self-integrity failed: %v", path, err)
		return nil, BitrotInvalid
	}
	if prot.Generation != 0 {
		return nil, BitrotOff
	}
	if prot.EcShardConfig == nil {
		return nil, BitrotOff // records no geometry -> nothing to contradict
	}
	if int(prot.EcShardConfig.DataShards) != ctx.DataShards ||
		int(prot.EcShardConfig.ParityShards) != ctx.ParityShards ||
		prot.EcShardConfig.BlockSize != ctx.BlockSize {
		// Both records describe the same encode, so a disagreement means the
		// rebuild is about to reconstruct under a geometry the checksums do not
		// cover. Treating that as "no protection" skipped every input and
		// output check exactly when they matter most.
		glog.Warningf("bitrot: sidecar %s records layout %d+%d block %d but the rebuild uses %d+%d block %d",
			path, prot.EcShardConfig.DataShards, prot.EcShardConfig.ParityShards, prot.EcShardConfig.BlockSize,
			ctx.DataShards, ctx.ParityShards, ctx.BlockSize)
		return nil, BitrotInvalid
	}
	if err := ValidateBitrotManifest(prot, ctx.DataShards, ctx.ParityShards); err != nil {
		glog.Warningf("bitrot: sidecar %s manifest invalid: %v", path, err)
		return nil, BitrotInvalid
	}
	return prot, BitrotOn
}

// ecReadAhead is how much of each shard is read at a time. An encode reads the data shards
// from places in the .dat that are a block apart, a rebuild reads them from a file each. A
// spinning disk needs longer to get from one to the next than to read one buffer there.
const ecReadAhead = 4 << 20

func encodeData(cancelCtx context.Context, file *os.File, enc reedsolomon.Encoder, startOffset, blockSize int64, buffers [][]byte, outputs []*os.File, ctx *ECContext, builders []*shardChecksumBuilder, cache *encodeCacheDroppers) error {

	bufferSize := int64(len(buffers[0]))
	if bufferSize == 0 {
		glog.Fatal("unexpected zero buffer size")
	}

	batchCount := blockSize / bufferSize
	if blockSize%bufferSize != 0 {
		glog.Fatalf("unexpected block size %d buffer size %d", blockSize, bufferSize)
	}

	for b := int64(0); b < batchCount; b++ {
		if err := cancelCtx.Err(); err != nil {
			return err
		}
		if done := b * bufferSize; done%ecReadAhead == 0 {
			for i := 0; i < ctx.DataShards; i++ {
				cache.dat.ReadAhead(startOffset+blockSize*int64(i)+done, min(ecReadAhead, blockSize-done))
			}
		}
		err := encodeDataOneBatch(file, enc, startOffset+b*bufferSize, blockSize, buffers, outputs, ctx, builders, cache)
		if err != nil {
			return err
		}
	}

	return nil
}

func openEcFiles(baseFileName string, forRead bool, ctx *ECContext) (files []*os.File, err error) {
	for i := 0; i < ctx.Total(); i++ {
		fname := baseFileName + ctx.ToExt(i)
		openOption := os.O_TRUNC | os.O_CREATE | os.O_WRONLY
		if forRead {
			openOption = os.O_RDONLY
		}
		f, err := os.OpenFile(fname, openOption, 0644)
		if err != nil {
			return files, fmt.Errorf("failed to open file %s: %v", fname, err)
		}
		files = append(files, f)
	}
	return
}

func closeEcFiles(files []*os.File) {
	for _, f := range files {
		if f != nil {
			f.Close()
		}
	}
}

func encodeDataOneBatch(file *os.File, enc reedsolomon.Encoder, startOffset, blockSize int64, buffers [][]byte, outputs []*os.File, ctx *ECContext, builders []*shardChecksumBuilder, cache *encodeCacheDroppers) error {

	// read data into buffers
	for i := 0; i < ctx.DataShards; i++ {
		n, err := file.ReadAt(buffers[i], startOffset+blockSize*int64(i))
		cache.dat.Done(startOffset+blockSize*int64(i), int64(n))
		if err != nil {
			if err != io.EOF {
				return err
			}
		}
		if n < len(buffers[i]) {
			for t := len(buffers[i]) - 1; t >= n; t-- {
				buffers[i][t] = 0
			}
		}
	}

	err := enc.Encode(buffers)
	if err != nil {
		return err
	}

	for i := 0; i < ctx.Total(); i++ {
		_, err := outputs[i].Write(buffers[i])
		if err != nil {
			return err
		}
		cache.shards[i].Wrote(int64(len(buffers[i])))
		// Accumulate this shard's block CRC over exactly the bytes written.
		if builders != nil && builders[i] != nil {
			builders[i].write(buffers[i])
		}
	}

	return nil
}

// encodeCacheDroppers keeps an encode or rebuild pass out of the page cache:
// the source is read once and the shards it writes are not read back.
type encodeCacheDroppers struct {
	dat    *backend.ReadCacheDropper
	inputs []*backend.ReadCacheDropper
	shards []*backend.WriteCacheDropper
}

func newEncodeCacheDroppers(dat *os.File, outputs []*os.File) *encodeCacheDroppers {
	c := &encodeCacheDroppers{
		// The data shards read the row in parallel stripes, not one stream.
		dat:    backend.NewReadCacheDropper(dat, backend.BackgroundOpEcEncode, false),
		shards: make([]*backend.WriteCacheDropper, len(outputs)),
	}
	for i, f := range outputs {
		c.shards[i] = backend.NewWriteCacheDropper(f, backend.BackgroundOpEcEncode, 0)
	}
	return c
}

func (c *encodeCacheDroppers) close() {
	c.dat.Close()
	for _, d := range c.inputs {
		d.Close()
	}
	for _, d := range c.shards {
		d.Close()
	}
}

func encodeDatFile(cancelCtx context.Context, remainingSize int64, baseFileName string, bufferSize int, largeBlockSize int64, file *os.File, smallBlockSize int64, ctx *ECContext, builders []*shardChecksumBuilder) error {

	var processedSize int64

	enc, err := ctx.CreateEncoder()
	if err != nil {
		return fmt.Errorf("failed to create encoder: %w", err)
	}

	buffers := make([][]byte, ctx.Total())
	for i := range buffers {
		buffers[i] = make([]byte, bufferSize)
	}

	outputs, err := openEcFiles(baseFileName, false, ctx)
	defer closeEcFiles(outputs)
	if err != nil {
		return fmt.Errorf("failed to open ec files %s: %v", baseFileName, err)
	}
	cache := newEncodeCacheDroppers(file, outputs)
	defer cache.close()

	// Pre-calculate row sizes to avoid redundant calculations in loops
	largeRowSize := largeBlockSize * int64(ctx.DataShards)
	smallRowSize := smallBlockSize * int64(ctx.DataShards)

	for remainingSize >= largeRowSize {
		err = encodeData(cancelCtx, file, enc, processedSize, largeBlockSize, buffers, outputs, ctx, builders, cache)
		if err != nil {
			return fmt.Errorf("failed to encode large chunk data: %w", err)
		}
		remainingSize -= largeRowSize
		processedSize += largeRowSize
	}
	for remainingSize > 0 {
		err = encodeData(cancelCtx, file, enc, processedSize, smallBlockSize, buffers, outputs, ctx, builders, cache)
		if err != nil {
			return fmt.Errorf("failed to encode small chunk data: %w", err)
		}
		remainingSize -= smallRowSize
		processedSize += smallRowSize
	}
	for i, f := range outputs {
		if err = f.Sync(); err != nil {
			return fmt.Errorf("failed to sync %s: %w", baseFileName+ctx.ToExt(i), err)
		}
	}
	return util.FsyncDir(filepath.Dir(baseFileName))
}

func rebuildEcFiles(shardHasData []bool, inputFiles []*os.File, outputFiles []*os.File, ctx *ECContext) error {

	enc, err := ctx.CreateEncoder()
	if err != nil {
		return fmt.Errorf("failed to create encoder: %w", err)
	}

	// The output shard size equals the present input shards' size (all EC
	// shards are equal length). Deriving it up front turns a short read on a
	// truncated/corrupt input into an error instead of a silent early return
	// that would publish truncated shards as restored redundancy.
	var expectedShardSize int64 = -1
	for i := 0; i < ctx.Total(); i++ {
		if !shardHasData[i] {
			continue
		}
		fi, statErr := inputFiles[i].Stat()
		if statErr != nil {
			return fmt.Errorf("stat input shard %d: %w", i, statErr)
		}
		if expectedShardSize < 0 {
			expectedShardSize = fi.Size()
		} else if fi.Size() != expectedShardSize {
			return fmt.Errorf("ec rebuild: input shard %d size %d != %d (truncated input?)", i, fi.Size(), expectedShardSize)
		}
	}
	if expectedShardSize <= 0 {
		return fmt.Errorf("ec rebuild: no input shard data (expected shard size %d)", expectedShardSize)
	}

	buffers := make([][]byte, ctx.Total())
	for i := range buffers {
		if shardHasData[i] {
			buffers[i] = make([]byte, ErasureCodingSmallBlockSize)
		}
	}

	cache := &encodeCacheDroppers{
		inputs: make([]*backend.ReadCacheDropper, ctx.Total()),
		shards: make([]*backend.WriteCacheDropper, ctx.Total()),
	}
	for i := 0; i < ctx.Total(); i++ {
		if shardHasData[i] {
			cache.inputs[i] = backend.NewReadCacheDropper(inputFiles[i], backend.BackgroundOpEcRebuild, true)
		} else {
			cache.shards[i] = backend.NewWriteCacheDropper(outputFiles[i], backend.BackgroundOpEcRebuild, 0)
		}
	}
	defer cache.close()

	for startOffset := int64(0); startOffset < expectedShardSize; {
		thisBlock := int64(ErasureCodingSmallBlockSize)
		if remaining := expectedShardSize - startOffset; remaining < thisBlock {
			thisBlock = remaining
		}

		if startOffset%ecReadAhead == 0 {
			for _, input := range cache.inputs {
				input.ReadAhead(startOffset, min(ecReadAhead, expectedShardSize-startOffset))
			}
		}

		// read the input data; a short read means a truncated input shard.
		shards := make([][]byte, ctx.Total())
		for i := 0; i < ctx.Total(); i++ {
			if !shardHasData[i] {
				continue // nil: reconstructed below
			}
			b := buffers[i][:thisBlock]
			n, readErr := inputFiles[i].ReadAt(b, startOffset)
			cache.inputs[i].Done(startOffset, int64(n))
			if readErr != nil && readErr != io.EOF {
				return fmt.Errorf("ec rebuild read shard %d at %d: %w", i, startOffset, readErr)
			}
			if int64(n) != thisBlock {
				return fmt.Errorf("ec rebuild short read shard %d at %d: got %d want %d", i, startOffset, n, thisBlock)
			}
			shards[i] = b
		}

		if err = enc.Reconstruct(shards); err != nil {
			return fmt.Errorf("reconstruct: %w", err)
		}

		for i := 0; i < ctx.Total(); i++ {
			if shardHasData[i] {
				continue
			}
			n, writeErr := outputFiles[i].WriteAt(shards[i][:thisBlock], startOffset)
			if writeErr != nil {
				return fmt.Errorf("ec rebuild write shard %d at %d: %w", i, startOffset, writeErr)
			}
			if int64(n) != thisBlock {
				return fmt.Errorf("ec rebuild short write shard %d at %d: got %d want %d", i, startOffset, n, thisBlock)
			}
			cache.shards[i].Wrote(thisBlock)
		}
		startOffset += thisBlock
	}

	// Flush every regenerated shard before it is mounted/renamed and published
	// as restored redundancy, so a crash cannot leave a peer trusting a shard
	// whose bytes never reached disk.
	for i := 0; i < ctx.Total(); i++ {
		if shardHasData[i] {
			continue
		}
		if err = outputFiles[i].Sync(); err != nil {
			return fmt.Errorf("ec rebuild sync shard %d: %w", i, err)
		}
	}

	return nil
}

func readNeedleMap(baseFileName string) (*needle_map.MemDb, error) {
	indexFile, err := os.OpenFile(baseFileName+".idx", os.O_RDONLY, 0644)
	if err != nil {
		return nil, fmt.Errorf("cannot read Volume Index %s.idx: %v", baseFileName, err)
	}
	defer indexFile.Close()

	cm := needle_map.NewMemDb()
	err = idx.WalkIndexFile(indexFile, 0, func(key types.NeedleId, offset types.Offset, size types.Size) error {
		if !offset.IsZero() && !size.IsDeleted() {
			cm.Set(key, offset, size)
		} else {
			cm.Delete(key)
		}
		return nil
	})
	return cm, err
}
