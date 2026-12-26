package shell

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
)

const (
	// filerCopyLookupTimeout bounds each gRPC call to the other filer.
	filerCopyLookupTimeout = time.Minute
	// filerCopyReadTimeout bounds reading the manifests of a copied entry,
	// and reading one needle, through the other filer.
	filerCopyReadTimeout = 10 * time.Minute
)

// copyNeedleSource is a restore source that holds a missing chunk's content
// as a copy under another file id, found through the entry's path.
type copyNeedleSource interface {
	// startPass starts a pass over the missing chunks of an entry:
	// restoreEntry finds the copy of each, then reads the copies it found.
	startPass()
	// findCopy names the copy of a missing chunk without reading it.
	findCopy(path util.FullPath, chunk *filer_pb.FileChunk) (*chunkCopy, error)
	// readCopy reads the copy, checks it holds the chunk's content, and
	// names it.
	readCopy(path util.FullPath, chunk *filer_pb.FileChunk) (*needle.Needle, *chunkCopy, error)
}

// How the copy of a missing chunk was found.
const (
	foundBySourceFid = "sourceFid"
	foundByPosition  = "path/offset/size/ETag"
)

// chunkCopy is the copy of a missing chunk in another cluster, and how it was
// found.
type chunkCopy struct {
	chunk   *filer_pb.FileChunk
	foundBy string
}

// filerCopySource restores needles from the copy filer.sync made in another
// cluster. filer.sync stores each chunk under a new file id and records the
// one it was copied from as the chunk's source file id, in both directions of
// a sync, so the copy of a lost chunk is the chunk of the copied entry on the
// other filer that was copied from it, or that it was copied from. The copied
// entry is at the same path, or at the same place under the directory that
// holds the copy of the verified one, as filer.sync maps -a.path to -b.path.
//
// If no chunk is linked that way, for example after the chunk was
// repointed, its copy is found by position: the one chunk of the copied
// entry of the same version with the chunk's offset, size and ETag. That
// ETag must name the content, so the bytes read prove the match, and an
// SSE chunk is never matched this way.
//
// Chunks are read through the other filer's chunk proxy (?proxyChunkId=), as
// filer.sync -a.filerProxy reads them: the filer is the one address of the
// other cluster this needs, and it locates the volume and signs the volume
// read itself. The volume server checks the cookie and the CRC.
//
// Every failure keeps the entry, a copy that holds other content included:
// pruning cannot be combined with this source.
type filerCopySource struct {
	filer          pb.ServerAddress
	grpcDialOption grpc.DialOption
	tokenSource    security.FilerTokenSource
	// verified looks up entries on the filer being verified
	verified func(bool, func(filer_pb.SeaweedFilerClient) error) error
	// verifiedDir is the verified directory, and copyDir the directory on
	// the other filer that holds its copy, both without a trailing slash
	verifiedDir, copyDir string
	// the current pass, and the entry read last, in which pass, and what
	// it held
	pass        int
	entryPath   util.FullPath
	entryPass   int
	entryCopies *syncedChunks
	entryErr    error
}

// fileIdParts is a file id as a map key.
type fileIdParts struct {
	volumeId uint32
	fileKey  uint64
	cookie   uint32
}

func fileIdPartsOf(fid *filer_pb.FileId) fileIdParts {
	return fileIdParts{volumeId: fid.GetVolumeId(), fileKey: fid.GetFileKey(), cookie: fid.GetCookie()}
}

// syncedChunks indexes the data chunks of an entry on the other filer by the
// file id filer.sync copied each from, and by their own file id.
type syncedChunks struct {
	// at names where the entry is in messages: "this path", or the path
	// it is copied to
	at       string
	bySource map[fileIdParts][]*filer_pb.FileChunk
	byFileId map[fileIdParts][]*filer_pb.FileChunk
	data     []*filer_pb.FileChunk
	// versionId is the entry's S3 version id; verifiedVersionId is the one
	// of the entry being restored, looked up when a chunk is matched by its
	// position
	versionId         []byte
	verifiedVersionId []byte
	verifiedLookedUp  bool
}

// copiesOf returns the chunks copied from chunk, and the chunk it was copied
// from.
func (s *syncedChunks) copiesOf(chunk *filer_pb.FileChunk) []*filer_pb.FileChunk {
	copies := slices.Clone(s.bySource[fileIdPartsOf(chunk.Fid)])
	if source := sourceFidOf(chunk); source != nil {
		copies = append(copies, s.byFileId[fileIdPartsOf(source)]...)
	}
	return copies
}

// atPosition returns the chunks with chunk's offset, size and ETag, each file
// id once.
func (s *syncedChunks) atPosition(chunk *filer_pb.FileChunk) []*filer_pb.FileChunk {
	var found []*filer_pb.FileChunk
	seen := make(map[fileIdParts]bool)
	for _, c := range s.data {
		if c.Offset == chunk.Offset && c.Size == chunk.Size && c.ETag == chunk.ETag && !seen[fileIdPartsOf(c.Fid)] {
			seen[fileIdPartsOf(c.Fid)] = true
			found = append(found, c)
		}
	}
	return found
}

// sourceFidOf is the file id filer.sync copied the chunk from, or nil.
func sourceFidOf(chunk *filer_pb.FileChunk) *filer_pb.FileId {
	if chunk.GetSourceFid() != nil {
		return chunk.GetSourceFid()
	}
	if chunk.GetSourceFileId() != "" {
		if fid, err := filer_pb.ToFileIdObject(chunk.GetSourceFileId()); err == nil {
			return fid
		}
	}
	return nil
}

// openFilerCopySource checks that the filer answers, is not the filer being
// verified, and holds copyDir, the directory with the copy of the verified
// path, by default the same path.
func openFilerCopySource(commandEnv *CommandEnv, address pb.ServerAddress, path, copyDir string) (*filerCopySource, error) {
	if copyDir == "" {
		copyDir = path
	}
	if !strings.HasPrefix(copyDir, "/") {
		return nil, fmt.Errorf("the directory of the copy %q is not an absolute path", copyDir)
	}
	s := &filerCopySource{
		filer:          address,
		grpcDialOption: commandEnv.option.GrpcDialOption,
		tokenSource:    commandEnv.option.FilerTokenSource,
		verified:       commandEnv.WithFilerClient,
		verifiedDir:    strings.TrimRight(path, "/"),
		copyDir:        strings.TrimRight(copyDir, "/"),
	}
	other, err := filerConfiguration(s.WithFilerClient)
	if err != nil {
		return nil, fmt.Errorf("filer %s: %w", address, err)
	}
	own, err := filerConfiguration(commandEnv.WithFilerClient)
	if err != nil {
		return nil, fmt.Errorf("filer %s: %w", commandEnv.FilerAddress(), err)
	}
	if other.GetSignature() == own.GetSignature() {
		return nil, fmt.Errorf("filer %s has the signature of the filer being verified", address)
	}
	if s.copyDir != "" {
		if _, err := s.lookupEntry(util.FullPath(s.copyDir)); errors.Is(err, filer_pb.ErrNotFound) {
			return nil, fmt.Errorf("filer %s has no %s: the copy must be at the same path, or under the directory -restoreFromFilerPath names", address, s.copyDir)
		} else if err != nil {
			return nil, fmt.Errorf("filer %s: %w", address, err)
		}
	}
	return s, nil
}

// copyPath is the path of the copy of the entry at path: filer.sync puts it
// at the same place under its target directory as the entry is under its
// source directory.
func (s *filerCopySource) copyPath(path util.FullPath) (util.FullPath, error) {
	if s.copyDir == s.verifiedDir {
		return path, nil
	}
	relative, found := strings.CutPrefix(string(path), s.verifiedDir+"/")
	if !found {
		return "", restoreSourceMayHoldError{fmt.Errorf("%s is not under the verified directory %s", path, s.verifiedDir)}
	}
	return util.FullPath(s.copyDir + "/" + relative), nil
}

func filerConfiguration(withFilerClient func(bool, func(filer_pb.SeaweedFilerClient) error) error) (*filer_pb.GetFilerConfigurationResponse, error) {
	var conf *filer_pb.GetFilerConfigurationResponse
	err := withFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), filerCopyLookupTimeout)
		defer cancel()
		resp, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		conf = resp
		return err
	})
	return conf, err
}

func (s *filerCopySource) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return pb.WithGrpcFilerClient(streamingMode, 0, s.filer, s.grpcDialOption, s.tokenSource, fn)
}

// collection is left to the filer, which picks it for the entry's path like
// for any write there; the other cluster may group its volumes otherwise.
func (s *filerCopySource) collection(needle.VolumeId) string {
	return ""
}

// readCopy reads the needle of the copy of a missing chunk, checks it, and
// returns it with the copy.
func (s *filerCopySource) readCopy(path util.FullPath, chunk *filer_pb.FileChunk) (*needle.Needle, *chunkCopy, error) {
	copied, err := s.findCopy(path, chunk)
	if err != nil {
		return nil, nil, err
	}
	n, err := s.readStoredNeedle(copied.chunk.GetFileIdString())
	if err != nil && s.entryPass != s.pass {
		// the entry was read in an earlier pass, and its copy may have moved
		s.entryPath = ""
		if again, againErr := s.findCopy(path, chunk); againErr == nil && again.chunk.GetFileIdString() != copied.chunk.GetFileIdString() {
			copied = again
			n, err = s.readStoredNeedle(copied.chunk.GetFileIdString())
		}
	}
	if err != nil {
		return nil, nil, fmt.Errorf("copy %s: %w", copied.chunk.GetFileIdString(), err)
	}
	if err := checkCopiedContent(chunk, n); err != nil {
		return nil, nil, copyDiffersError(copied.chunk, err)
	}
	return n, copied, nil
}

// copyDiffersError keeps the entry: a copy that disagrees with the chunk does
// not show the content lost, it may as well be the copy that is wrong.
func copyDiffersError(copied *filer_pb.FileChunk, err error) error {
	return restoreSourceMayHoldError{fmt.Errorf("copy %s differs, entry kept, check: %w", copied.GetFileIdString(), err)}
}

// checkCopiedContent compares the needle of a copy with the chunk. An
// MD5-sized ETag must name its content, which may be longer than the chunk,
// as a truncate leaves it; without such an ETag it must be the chunk's size,
// as filer.sync checks what it copies. Readers go by the needle's encoding,
// not by the chunk's compressed flag, which filer.sync carries over while the
// other cluster's uploader decides anew how to store the needle, so only a
// gzipped needle is decompressed.
func checkCopiedContent(chunk *filer_pb.FileChunk, n *needle.Needle) error {
	data := n.Data
	if n.IsCompressed() {
		decompressed, err := util.DecompressData(data)
		if err != nil {
			return fmt.Errorf("decompress: %w", err)
		}
		data = decompressed
	}
	hasDigest := chunk.SseType == filer_pb.SSEType_NONE && etagDigest(chunk.ETag) != nil
	switch {
	case uint64(len(data)) < chunk.Size:
		return fmt.Errorf("needle holds %d bytes, chunk needs %d", len(data), chunk.Size)
	case hasDigest && !chunkETagMatches(chunk.ETag, data):
		return fmt.Errorf("content does not match chunk etag %s", chunk.ETag)
	case uint64(len(data)) > chunk.Size && !hasDigest:
		return fmt.Errorf("needle holds %d bytes, chunk %d, and no etag tells a truncate from other content", len(data), chunk.Size)
	}
	return nil
}

func (s *filerCopySource) startPass() {
	s.pass++
}

// findCopy finds the copy of a missing chunk: by source file id, or else by
// its position in the entry.
func (s *filerCopySource) findCopy(path util.FullPath, chunk *filer_pb.FileChunk) (*chunkCopy, error) {
	if chunk.IsChunkManifest {
		return nil, restoreSourceMayHoldError{errors.New("chunk manifest, its copy is rewritten to the other cluster's file ids")}
	}
	if len(chunk.CipherKey) > 0 {
		return nil, restoreSourceMayHoldError{errors.New("encrypted chunk, skipped")}
	}
	copied, err := s.syncedEntry(path, chunk)
	if err != nil {
		return nil, err
	}
	candidates := copied.copiesOf(chunk)
	if len(candidates) == 0 {
		return s.findByPosition(path, copied, chunk)
	}
	var differs []string
	for _, candidate := range candidates {
		err := copyDiffers(chunk, candidate)
		if err == nil {
			return &chunkCopy{chunk: candidate, foundBy: foundBySourceFid}, nil
		}
		if len(candidates) == 1 {
			return nil, copyDiffersError(candidate, err)
		}
		differs = append(differs, fmt.Sprintf("copy %s: %v", candidate.GetFileIdString(), err))
	}
	return nil, restoreSourceMayHoldError{fmt.Errorf("%d copies differ, entry kept, check: %s", len(differs), strings.Join(differs, "; "))}
}

// findByPosition finds the copy of a chunk no source file id links: the one
// chunk of the copied entry with the chunk's offset, size and ETag, in an
// entry of the same version. The path names a version of a versioned object
// (.versions/v_<version id>), and the version ids must match as well. The
// ETag must name the content, which is checked when the copy is read, so
// the match is proven then. A chunk the ETag tells nothing of, an SSE chunk,
// whose stored bytes are encrypted and cannot be checked against it, and a
// chunk that several chunks match are not restored.
func (s *filerCopySource) findByPosition(path util.FullPath, copied *syncedChunks, chunk *filer_pb.FileChunk) (*chunkCopy, error) {
	noCopy := func(format string, args ...any) error {
		return restoreSourceMayHoldError{fmt.Errorf("the entry at %s on %s holds no copy of it by sourceFid, and %s", copied.at, s.filer, fmt.Sprintf(format, args...))}
	}
	if chunk.SseType != filer_pb.SSEType_NONE {
		return nil, restoreSourceMayHoldError{errors.New("SSE chunk, copy cannot be proven by position")}
	}
	if etagDigest(chunk.ETag) == nil {
		return nil, noCopy("the chunk has no ETag that names its content, to find one by path, offset, size and ETag")
	}
	found := copied.atPosition(chunk)
	switch {
	case len(found) == 0:
		return nil, noCopy("no chunk of its offset, size and ETag")
	case len(found) > 1:
		return nil, noCopy("%d chunks of its offset, size and ETag: ambiguous", len(found))
	}
	versionId, err := s.verifiedVersionId(path, copied)
	if err != nil {
		return nil, err
	}
	if !bytes.Equal(copied.versionId, versionId) {
		return nil, noCopy("is another version: version id %q, want %q", copied.versionId, versionId)
	}
	if err := copyDiffers(chunk, found[0]); err != nil {
		return nil, copyDiffersError(found[0], err)
	}
	return &chunkCopy{chunk: found[0], foundBy: foundByPosition}, nil
}

// verifiedVersionId is the S3 version id of the entry being restored, looked
// up once for each read of its copy.
func (s *filerCopySource) verifiedVersionId(path util.FullPath, copied *syncedChunks) ([]byte, error) {
	if !copied.verifiedLookedUp {
		entry, err := lookupEntryOn(s.verified, path)
		if err != nil {
			return nil, restoreSourceMayHoldError{fmt.Errorf("look up the entry being restored: %w", err)}
		}
		copied.verifiedVersionId, copied.verifiedLookedUp = entry.GetExtended()[s3_constants.ExtVersionIdKey], true
	}
	return copied.verifiedVersionId, nil
}

// copyDiffers names a field filer.sync copies as it is, but the copy holds
// otherwise. The size is not compared: a truncate on either side shortens it
// and keeps the needle, which the content check covers.
func copyDiffers(chunk, copied *filer_pb.FileChunk) error {
	switch {
	case copied.ETag != chunk.ETag:
		return fmt.Errorf("etag %q, want %q", copied.ETag, chunk.ETag)
	case copied.IsCompressed != chunk.IsCompressed:
		return fmt.Errorf("compressed %v, want %v", copied.IsCompressed, chunk.IsCompressed)
	case !bytes.Equal(copied.CipherKey, chunk.CipherKey):
		return errors.New("another cipher key")
	case copied.SseType != chunk.SseType || !bytes.Equal(copied.SseMetadata, chunk.SseMetadata):
		return errors.New("other SSE metadata")
	}
	return nil
}

// syncedEntry returns the copied entry of the entry at path. The entry read
// last answers for the chunks it holds copies of by source file id. For
// another chunk it is read again, as filer.sync may have copied it since, but
// once per pass at most: an entry the other filer lacks, or holds without
// such copies, costs a lookup per pass, not one per chunk. Passes are
// counted, as the same path can be repaired more than once in a row.
func (s *filerCopySource) syncedEntry(path util.FullPath, chunk *filer_pb.FileChunk) (*syncedChunks, error) {
	if path == s.entryPath && s.entryErr == nil && len(s.entryCopies.copiesOf(chunk)) > 0 {
		return s.entryCopies, nil
	}
	if path != s.entryPath || s.pass != s.entryPass {
		s.entryPath, s.entryPass = path, s.pass
		s.entryCopies, s.entryErr = s.readSyncedChunks(path)
	}
	return s.entryCopies, s.entryErr
}

// readSyncedChunks reads the copied entry of the entry at path on the other
// filer and indexes its data chunks, its manifests resolved through the
// filer's chunk proxy.
func (s *filerCopySource) readSyncedChunks(path util.FullPath) (*syncedChunks, error) {
	copyPath, err := s.copyPath(path)
	if err != nil {
		return nil, err
	}
	at := "this path"
	if copyPath != path {
		at = string(copyPath)
	}
	entry, err := s.lookupEntry(copyPath)
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, restoreSourceMayHoldError{fmt.Errorf("no entry at %s on %s", at, s.filer)}
	}
	if err != nil {
		return nil, restoreSourceMayHoldError{fmt.Errorf("look up the copy on %s: %w", s.filer, err)}
	}
	ctx, cancel := context.WithTimeout(context.Background(), filerCopyReadTimeout)
	defer cancel()
	dataChunks, _, err := filer.ResolveChunkManifest(ctx, s.proxyUrls, entry.GetChunks(), 0, math.MaxInt64, nil, false)
	if err != nil {
		return nil, restoreSourceMayHoldError{fmt.Errorf("resolve the manifests of the copy on %s: %w", s.filer, err)}
	}
	chunks := &syncedChunks{
		at:        at,
		bySource:  make(map[fileIdParts][]*filer_pb.FileChunk),
		byFileId:  make(map[fileIdParts][]*filer_pb.FileChunk),
		versionId: entry.GetExtended()[s3_constants.ExtVersionIdKey],
	}
	for _, chunk := range dataChunks {
		if chunk.Fid == nil {
			continue
		}
		chunks.data = append(chunks.data, chunk)
		chunks.byFileId[fileIdPartsOf(chunk.Fid)] = append(chunks.byFileId[fileIdPartsOf(chunk.Fid)], chunk)
		if source := sourceFidOf(chunk); source != nil {
			chunks.bySource[fileIdPartsOf(source)] = append(chunks.bySource[fileIdPartsOf(source)], chunk)
		}
	}
	return chunks, nil
}

// proxyUrls locates a chunk at the other filer's chunk proxy; its reads are
// signed with the filer read key.
func (s *filerCopySource) proxyUrls(_ context.Context, fileId string) ([]string, error) {
	return []string{util_http.ProxyChunkUrl(s.filer.ToHttpAddress(), fileId)}, nil
}

func (s *filerCopySource) lookupEntry(path util.FullPath) (*filer_pb.Entry, error) {
	return lookupEntryOn(s.WithFilerClient, path)
}

func lookupEntryOn(withFilerClient func(bool, func(filer_pb.SeaweedFilerClient) error) error, path util.FullPath) (*filer_pb.Entry, error) {
	dir, name := path.DirAndName()
	var entry *filer_pb.Entry
	err := withFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		ctx, cancel := context.WithTimeout(context.Background(), filerCopyLookupTimeout)
		defer cancel()
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	return entry, err
}

// readNeedle is not used: the copy of a chunk is found by the entry's path.
func (s *filerCopySource) readNeedle(needle.VolumeId, types.NeedleId, types.Cookie) (*needle.Needle, error) {
	return nil, restoreSourceMayHoldError{errors.New("copy source reads by path")}
}

// readStoredNeedle reads a needle in its stored form: a gzipped needle stays
// gzipped. A failed read is tried once more, as the filer picks one of the
// volume's locations per request. A failure cannot tell a lost needle from
// an unreachable one, so it keeps the entry.
func (s *filerCopySource) readStoredNeedle(fileId string) (*needle.Needle, error) {
	n, err := s.fetchStoredNeedle(fileId)
	if err != nil {
		n, err = s.fetchStoredNeedle(fileId)
	}
	if err != nil {
		return nil, restoreSourceMayHoldError{err}
	}
	return n, nil
}

// fetchStoredNeedle asks the filer's chunk proxy for the stored bytes: gzip is
// accepted, so a gzipped needle passes through, marked by the response, and
// cm=false keeps a volume-level chunk manifest from being expanded.
func (s *filerCopySource) fetchStoredNeedle(fileId string) (*needle.Needle, error) {
	ctx, cancel := context.WithTimeout(context.Background(), filerCopyReadTimeout)
	defer cancel()
	url := util_http.ProxyChunkUrl(s.filer.ToHttpAddress(), fileId) + "&cm=false"
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Accept-Encoding", "gzip")
	if jwt := util_http.JwtForFilerServer(false); jwt != "" {
		req.Header.Set("Authorization", security.BearerPrefix+jwt)
	}
	resp, err := util_http.GetGlobalHttpClient().Do(req)
	if err != nil {
		return nil, err
	}
	defer util_http.CloseResponse(resp)
	if resp.StatusCode != http.StatusOK {
		return nil, errors.New(resp.Status)
	}
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	n := &needle.Needle{Data: data, Mime: []byte(resp.Header.Get("Content-Type"))}
	if resp.Header.Get("Content-Encoding") == "gzip" {
		n.SetIsCompressed()
	}
	return n, nil
}
