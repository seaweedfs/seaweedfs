package iceberg

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/url"
	"path"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/replication/repl_util"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// filerFileEntry holds a non-directory entry with its full directory path.
type filerFileEntry struct {
	Dir   string
	Entry *filer_pb.Entry
}

var initGlobalHTTPClientOnce sync.Once

type singleFilerClient struct {
	client filer_pb.SeaweedFilerClient
}

func (c singleFilerClient) WithFilerClient(_ bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	return fn(c.client)
}

func (c singleFilerClient) AdjustedUrl(location *filer_pb.Location) string {
	if location == nil {
		return ""
	}
	if location.PublicUrl != "" {
		return location.PublicUrl
	}
	return location.Url
}

func (c singleFilerClient) GetDataCenter() string {
	return ""
}

// listFilerEntries lists all entries in a directory.
func listFilerEntries(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, prefix string) ([]*filer_pb.Entry, error) {
	var entries []*filer_pb.Entry
	var lastFileName string
	limit := uint32(10000)

	for {
		resp, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{
			Directory:          dir,
			Prefix:             prefix,
			StartFromFileName:  lastFileName,
			InclusiveStartFrom: lastFileName == "",
			Limit:              limit,
		})
		if err != nil {
			// Treat not-found as empty directory; propagate other errors.
			if status.Code(err) == codes.NotFound {
				return entries, nil
			}
			return entries, fmt.Errorf("list entries in %s: %w", dir, err)
		}

		count := 0
		for {
			entry, recvErr := resp.Recv()
			if recvErr != nil {
				if recvErr == io.EOF {
					break
				}
				return entries, fmt.Errorf("recv entry in %s: %w", dir, recvErr)
			}
			if entry.Entry != nil {
				entries = append(entries, entry.Entry)
				lastFileName = entry.Entry.Name
				count++
			}
		}

		if count < int(limit) {
			break
		}
	}

	return entries, nil
}

// walkFilerEntries recursively lists all non-directory entries under dir.
func walkFilerEntries(ctx context.Context, client filer_pb.SeaweedFilerClient, dir string) ([]filerFileEntry, error) {
	entries, err := listFilerEntries(ctx, client, dir, "")
	if err != nil {
		return nil, err
	}

	var result []filerFileEntry
	for _, entry := range entries {
		if entry.IsDirectory {
			subDir := path.Join(dir, entry.Name)
			subEntries, err := walkFilerEntries(ctx, client, subDir)
			if err != nil {
				glog.V(2).Infof("iceberg maintenance: cannot walk %s: %v", subDir, err)
				continue
			}
			result = append(result, subEntries...)
		} else {
			result = append(result, filerFileEntry{Dir: dir, Entry: entry})
		}
	}
	return result, nil
}

// loadCurrentMetadata loads and parses the current Iceberg metadata from the table entry's xattr.
func loadCurrentMetadata(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, tablePath string) (*tableState, error) {
	dir := path.Join(s3tables.TablesPath, bucketName, path.Dir(tablePath))
	name := path.Base(tablePath)

	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
		Directory: dir,
		Name:      name,
	})
	if err != nil {
		return nil, fmt.Errorf("lookup table entry %s/%s: %w", dir, name, err)
	}
	if resp == nil || resp.Entry == nil {
		return nil, fmt.Errorf("table entry not found: %s/%s", dir, name)
	}

	metadataBytes, ok := resp.Entry.Extended[s3tables.ExtendedKeyMetadata]
	if !ok || len(metadataBytes) == 0 {
		return nil, fmt.Errorf("no metadata xattr on table entry %s/%s", dir, name)
	}

	state, err := parseTableMetadataEnvelope(metadataBytes, bucketName, tablePath)
	if err != nil {
		return nil, err
	}
	if err := state.loadMetadata(ctx, client, bucketName); err != nil {
		return nil, err
	}
	// Refuse to rewrite an entry that only looks like an Iceberg table. Every
	// operation here rewrites or deletes files under the table location, and a
	// foreign format's files are unreferenced by Iceberg metadata by definition.
	if !isIcebergTableEntry(resp.Entry.Extended, state.Metadata) {
		return nil, fmt.Errorf("entry %s/%s is not an iceberg table", dir, name)
	}
	return state, nil
}

// metadataFileMaxBytes bounds the chunked read a location-only record may
// trigger: the location comes from the catalog record and can name any file
// of the table, not only ones a commit wrote. Inline content is exempt —
// the REST load path accepts it unbounded and the lookup already holds it in
// memory, so refusing it would only strand a table that loads fine.
var metadataFileMaxBytes int64 = 64 << 20

// loadMetadata fills in Metadata for a record that keeps no inline copy: a
// commit that outgrew the request-size limit stores only the metadata file's
// location, so the bytes come from the file it points to.
func (s *tableState) loadMetadata(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName string) error {
	if s.Metadata != nil {
		return nil
	}
	entry, fullPath, err := lookupResolvedEntry(ctx, client, bucketName, s.DataPath, s.MetadataLocation)
	if err != nil {
		return fmt.Errorf("load metadata file %s: %w", s.MetadataLocation, err)
	}
	// Bound what the location would pull before it is pulled: a remote
	// entry's object is downloaded whole by the cache call, a chunked
	// file's read is bounded by FileSize.
	if size := metadataEntrySize(entry); size > metadataFileMaxBytes {
		return fmt.Errorf("metadata file %s too large: %d bytes", s.MetadataLocation, size)
	}
	entry, err = cacheRemoteOnlyEntry(ctx, client, fullPath, entry, metadataFileMaxBytes)
	if err != nil {
		return fmt.Errorf("load metadata file %s: %w", s.MetadataLocation, err)
	}
	// The cache call returns the entry the filer then held; a replacement
	// written during the download keeps the name but not the checked size.
	if size := metadataEntrySize(entry); size > metadataFileMaxBytes {
		return fmt.Errorf("metadata file %s too large: %d bytes", s.MetadataLocation, size)
	}
	content, err := readEntryContent(ctx, client, entry, s.MetadataLocation)
	if err != nil {
		return fmt.Errorf("load metadata file %s: %w", s.MetadataLocation, err)
	}
	if content, err = repl_util.DecryptContent(ctx, singleFilerClient{client: client}, content, entry); err != nil {
		return fmt.Errorf("decrypt metadata file %s: %w", s.MetadataLocation, err)
	}
	meta, err := s3tables.ParseTableMetadata(content)
	if err != nil {
		return fmt.Errorf("parse iceberg metadata at %s: %w", s.MetadataLocation, err)
	}
	s.Metadata = meta
	return nil
}

// metadataEntrySize is the bytes an entry's content would pull into memory:
// a remote object's size or a chunked file's FileSize. Inline content is
// exempt — the REST load path accepts it unbounded and the lookup already
// holds it.
func metadataEntrySize(entry *filer_pb.Entry) int64 {
	if len(entry.Content) > 0 {
		return 0
	}
	if isRemoteOnly(entry) {
		return entry.GetRemoteEntry().GetRemoteSize()
	}
	if len(entry.Chunks) > 0 {
		return int64(filer.FileSize(entry))
	}
	return 0
}

func isFilerNotFound(err error) bool {
	return errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound
}

// errOutsideTable is the answer for a reference to a file that is not below
// the table's directory.
var errOutsideTable = errors.New("outside the table's directory")

// lookupResolvedEntry returns the entry and filer path holding an
// Iceberg-style reference under the verbatim-first rule. Only files below
// dataPath are looked up, whichever spelling names them: the references are
// the table writer's, the read is the worker's.
func lookupResolvedEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath, icebergPath string) (*filer_pb.Entry, string, error) {
	fullPath, err := icebergFilerPath(bucketName, dataPath, icebergPath)
	if err != nil {
		return nil, "", err
	}
	if belowTable(bucketName, dataPath, fullPath) {
		resp, lookupErr := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: path.Dir(fullPath),
			Name:      path.Base(fullPath),
		})
		if lookupErr == nil {
			return resp.Entry, fullPath, nil
		}
		if !isFilerNotFound(lookupErr) {
			return nil, "", lookupErr
		}
		err = lookupErr
	} else {
		err = fmt.Errorf("%s: %w", icebergPath, errOutsideTable)
	}
	if decoded, decErr := url.PathUnescape(icebergPath); decErr == nil && decoded != icebergPath {
		return lookupResolvedEntry(ctx, client, bucketName, dataPath, decoded)
	}
	return nil, "", err
}

func belowTable(bucketName, dataPath, filerPath string) bool {
	return strings.HasPrefix(filerPath, path.Join(s3tables.TablesPath, bucketName, dataPath)+"/")
}

// outsideTable reports whether lookupResolvedEntry would refuse every spelling
// of a reference.
func outsideTable(bucketName, dataPath, icebergPath string) bool {
	spellings := map[string]struct{}{}
	addFilerPathSpellings(spellings, bucketName, dataPath, icebergPath)
	for filerPath := range spellings {
		if belowTable(bucketName, dataPath, filerPath) {
			return false
		}
	}
	return true
}

// addFilerPathSpellings records every filer path lookupResolvedEntry can
// return for a reference: each successive decoding of the reference, with the
// rest of the path left verbatim. An extra spelling only keeps a file; a
// missing one can drop a referenced file.
func addFilerPathSpellings(set map[string]struct{}, bucketName, dataPath, icebergPath string) {
	for spelling := icebergPath; ; {
		filerPath, err := icebergFilerPath(bucketName, dataPath, spelling)
		if err != nil {
			return
		}
		set[filerPath] = struct{}{}
		decoded, err := url.PathUnescape(spelling)
		if err != nil || decoded == spelling {
			return
		}
		spelling = decoded
	}
}

// lookupFileByIcebergPath returns the filer entry holding an Iceberg-style
// path, ready to read. dataPath is the bucket-relative directory the table's
// files live in. A file of a remote-mounted bucket that is not cached locally
// is cached first, as the S3 gateway does on a read.
func lookupFileByIcebergPath(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath, icebergPath string) (*filer_pb.Entry, error) {
	entry, fullPath, err := lookupResolvedEntry(ctx, client, bucketName, dataPath, icebergPath)
	if err != nil {
		return nil, err
	}
	return cacheRemoteOnlyEntry(ctx, client, fullPath, entry, 0)
}

// cacheRemoteOnlyEntry downloads a remote-only entry's object to the local
// cluster and returns the cached entry. maxSize bounds what the filer will
// download: the entry it resolves at cache time can differ from the one
// checked here, and the download would run to its full remote size. One
// retry covers a cache call racing an uncache of the same entry; an entry
// still remote-only after caching is an error.
func cacheRemoteOnlyEntry(ctx context.Context, client filer_pb.SeaweedFilerClient, fullPath string, entry *filer_pb.Entry, maxSize int64) (*filer_pb.Entry, error) {
	if !isRemoteOnly(entry) {
		return entry, nil
	}
	dir, name := path.Dir(fullPath), path.Base(fullPath)
	var err error
	for attempt := 0; attempt < 2 && isRemoteOnly(entry); attempt++ {
		var resp *filer_pb.CacheRemoteObjectToLocalClusterResponse
		resp, err = client.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{
			Directory: dir,
			Name:      name,
			MaxSize:   maxSize,
		})
		switch {
		case err != nil:
		case resp == nil || resp.Entry == nil:
			err = errors.New("no entry returned")
		default:
			entry = resp.Entry
		}
	}
	if err != nil {
		return nil, fmt.Errorf("cache remote file %s: %w", fullPath, err)
	}
	if isRemoteOnly(entry) {
		return nil, fmt.Errorf("cache remote file %s: still remote-only after caching", fullPath)
	}
	return entry, nil
}

// isRemoteOnly reports whether an entry of a remote-mounted bucket holds no
// bytes locally: no chunks and no inline content, only its RemoteEntry.
func isRemoteOnly(entry *filer_pb.Entry) bool {
	return entry.IsInRemoteOnly() && len(entry.Content) == 0
}

// loadFileByIcebergPath loads a file from the filer given an Iceberg-style path.
func loadFileByIcebergPath(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath, icebergPath string) ([]byte, error) {
	entry, err := lookupFileByIcebergPath(ctx, client, bucketName, dataPath, icebergPath)
	if err != nil {
		return nil, err
	}
	return readEntryContent(ctx, client, entry, icebergPath)
}

// readEntryContent returns an entry's bytes: its inline content, or a chunked
// file read through the volume servers.
func readEntryContent(ctx context.Context, client filer_pb.SeaweedFilerClient, entry *filer_pb.Entry, name string) ([]byte, error) {
	if len(entry.Content) > 0 {
		return entry.Content, nil
	}
	if len(entry.Chunks) == 0 {
		// Everything read here is Iceberg metadata, a manifest or a data
		// file, none of which can be empty.
		return nil, fmt.Errorf("file %s is empty (%d bytes in its attributes, no content or chunks)", name, entry.GetAttributes().GetFileSize())
	}

	initGlobalHTTPClientOnce.Do(util_http.InitGlobalHttpClient)
	reader := filer.NewFileReader(singleFilerClient{client: client}, entry)
	if closer, ok := reader.(io.Closer); ok {
		defer closer.Close()
	}
	data, err := io.ReadAll(reader)
	if err != nil {
		return nil, fmt.Errorf("read chunked file %s: %w", name, err)
	}
	return data, nil
}

// copyEntryContent writes a chunked file's bytes to out and returns how many.
func copyEntryContent(ctx context.Context, out io.Writer, client filer_pb.SeaweedFilerClient, entry *filer_pb.Entry) (int64, error) {
	initGlobalHTTPClientOnce.Do(util_http.InitGlobalHttpClient)
	reader := filer.NewFileReader(singleFilerClient{client: client}, entry)
	if closer, ok := reader.(io.Closer); ok {
		defer closer.Close()
	}
	n, err := io.Copy(out, readerWithContext{ctx, reader})
	if err != nil {
		return n, err
	}
	if want := int64(filer.FileSize(entry)); n != want {
		return n, fmt.Errorf("read %d bytes of %d", n, want)
	}
	return n, nil
}

// readerWithContext ends a long read once its context is done.
type readerWithContext struct {
	ctx context.Context
	io.Reader
}

func (r readerWithContext) Read(p []byte) (int, error) {
	if err := r.ctx.Err(); err != nil {
		return 0, err
	}
	return r.Reader.Read(p)
}

// parquetSchemaByIcebergPath reads a file's parquet schema from its footer,
// so the file's body is never fetched: a chunked file's ReadAt pulls only the
// chunks the footer spans.
func parquetSchemaByIcebergPath(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath, icebergPath string) (schema *parquet.Schema, err error) {
	err = withParquetFooter(ctx, client, bucketName, dataPath, icebergPath, func(f *parquet.File) error {
		schema = f.Schema()
		return nil
	})
	return schema, err
}

// withParquetFooter hands use a file opened by its footer; its body can be
// read only while use runs.
func withParquetFooter(ctx context.Context, client filer_pb.SeaweedFilerClient, bucketName, dataPath, icebergPath string, use func(*parquet.File) error) error {
	entry, err := lookupFileByIcebergPath(ctx, client, bucketName, dataPath, icebergPath)
	if err != nil {
		return err
	}

	var readerAt io.ReaderAt
	size := int64(entry.GetAttributes().GetFileSize())
	if len(entry.Content) > 0 || len(entry.Chunks) == 0 {
		readerAt = bytes.NewReader(entry.Content)
		size = int64(len(entry.Content))
	} else {
		initGlobalHTTPClientOnce.Do(util_http.InitGlobalHttpClient)
		reader := filer.NewChunkStreamReader(singleFilerClient{client: client}, entry.Chunks)
		defer reader.Close()
		readerAt = reader
		if size <= 0 {
			if size, err = reader.Seek(0, io.SeekEnd); err != nil {
				return fmt.Errorf("size of %s: %w", icebergPath, err)
			}
		}
	}

	f, err := parquet.OpenFile(readerAt, size)
	if err != nil {
		return fmt.Errorf("open parquet file %s: %w", icebergPath, err)
	}
	return use(f)
}

// newParquetReader opens data as a parquet file. parquet.NewReader panics on
// a file it cannot open (wrong magic, a truncated footer, zero bytes);
// parquet.OpenFile returns the same failures as errors, and NewReader on the
// opened file does not open it again.
func newParquetReader(data []byte, name string) (*parquet.Reader, error) {
	f, err := parquet.OpenFile(bytes.NewReader(data), int64(len(data)))
	if err != nil {
		return nil, fmt.Errorf("open parquet file %s: %w", name, err)
	}
	return parquet.NewReader(f), nil
}

// normalizeIcebergPath converts an Iceberg path (an S3 URL, an absolute filer
// path, or a path relative to the table root) into a path relative to the
// bucket root, e.g. "ns/table/metadata/snap-1.avro". Absolute references are
// resolved from the bucket root rather than from dataPath: an Iceberg table
// records where its files actually are, and a client writing through the REST
// catalog may place them outside the catalog path. The bucket-relative form is
// the canonical key for comparing references that mix both spellings.
func normalizeIcebergPath(icebergPath, bucketName, dataPath string) (string, error) {
	p := icebergPath
	absolute := false
	if idx := strings.Index(p, "://"); idx >= 0 {
		p = p[idx+3:]
		absolute = true
	} else if strings.HasPrefix(p, "/") {
		absolute = true
	}
	p = strings.TrimPrefix(p, "/")

	if absolute {
		rest, ok := cutPathPrefix(p, bucketName)
		if !ok {
			// Filer-style references carry the /buckets prefix ahead of the bucket.
			if withoutTablesPath, hasTablesPath := cutPathPrefix(p, strings.TrimPrefix(s3tables.TablesPath, "/")); hasTablesPath {
				rest, ok = cutPathPrefix(withoutTablesPath, bucketName)
			}
		}
		if !ok {
			return "", fmt.Errorf("iceberg path %q is outside bucket %q", icebergPath, bucketName)
		}
		p = rest
	} else {
		if clean := path.Clean(p); clean == ".." || strings.HasPrefix(clean, "../") {
			return "", fmt.Errorf("invalid iceberg path %q", icebergPath)
		}
		p = path.Join(dataPath, p)
	}

	p = path.Clean(p)
	if p == "." || p == ".." || strings.HasPrefix(p, "../") {
		return "", fmt.Errorf("invalid iceberg path %q", icebergPath)
	}
	return p, nil
}

// cutPathPrefix removes a leading path prefix at a path boundary.
func cutPathPrefix(p, segment string) (string, bool) {
	if segment == "" {
		return p, false
	}
	rest, ok := strings.CutPrefix(p, segment+"/")
	return rest, ok
}

// icebergFilerPath resolves an Iceberg path to the filer path holding the file.
func icebergFilerPath(bucketName, dataPath, icebergPath string) (string, error) {
	relPath, err := normalizeIcebergPath(icebergPath, bucketName, dataPath)
	if err != nil {
		return "", err
	}
	return path.Join(s3tables.TablesPath, bucketName, relPath), nil
}

// absoluteIcebergPath is the inverse of normalizeIcebergPath: it builds the
// absolute s3:// URI for a bucket-relative path. The Iceberg spec requires
// absolute locations in metadata — strict readers (Spark/Trino via S3FileIO)
// reject paths with no scheme.
func absoluteIcebergPath(bucketName string, elem ...string) string {
	return "s3://" + path.Join(append([]string{bucketName}, elem...)...)
}

const (
	// inlineContentLimit is the most saveFilerFile keeps in Entry.Content.
	// Manifests and metadata JSON are small and stay inline; a compacted data
	// file runs to hundreds of MB, and inlining that stores the parquet bytes
	// verbatim in the filer store and ships them again through the metadata
	// change log as one oversized event.
	inlineContentLimit = 256 * 1024
	// filerFileChunkSize is the upload chunk size for anything over the limit.
	filerFileChunkSize = 8 * 1024 * 1024
)

// saveOptions say how saveFilerFile writes.
type saveOptions struct {
	// durable fsyncs the volume upload, whatever the path's storage rule
	// says, and the filer entry before either replies.
	durable bool
	// requireNoTtl fails the write when the path resolves to a TTL.
	requireNoTtl bool
}

// saveFilerFile saves a file to the filer, inline when it is small and as
// volume chunks when it is not, under the bucket's default Object Lock retention.
func saveFilerFile(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, fileName string, content []byte) error {
	return saveFilerFileWith(ctx, client, dir, fileName, content, saveOptions{})
}

func saveFilerFileWith(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, fileName string, content []byte, opts saveOptions) error {
	entry := &filer_pb.Entry{
		Name: fileName,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    time.Now().Unix(),
			Crtime:   time.Now().Unix(),
			FileMode: uint32(0644),
			FileSize: uint64(len(content)),
		},
	}
	if err := s3tables.ApplyDefaultRetention(ctx, client, dir, entry); err != nil {
		return fmt.Errorf("create entry %s/%s: %w", dir, fileName, err)
	}
	if len(content) <= inlineContentLimit {
		entry.Content = content
	} else {
		chunks, err := uploadFilerChunks(ctx, client, path.Join(dir, fileName), content, opts)
		if err != nil {
			return fmt.Errorf("upload %s/%s: %w", dir, fileName, err)
		}
		entry.Chunks = chunks
	}

	resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
		Directory:    dir,
		Entry:        entry,
		Fsync:        opts.durable,
		RequireNoTtl: opts.requireNoTtl,
	})
	if err != nil {
		return fmt.Errorf("create entry %s/%s: %w", dir, fileName, err)
	}
	if resp.Error != "" || resp.ErrorCode != filer_pb.FilerError_OK {
		return fmt.Errorf("create entry %s/%s: %w", dir, fileName, filerResponseError(resp.ErrorCode, resp.Error))
	}
	return nil
}

// filerResponseError is the error a filer response carries, wrapping the
// sentinel of its code.
func filerResponseError(code filer_pb.FilerError, msg string) error {
	if sentinel := filer_pb.FilerErrorToSentinel(code); sentinel != nil {
		return fmt.Errorf("%w%s", sentinel, strings.TrimPrefix(": "+msg, ": "+sentinel.Error()))
	}
	return errors.New(msg)
}

// uploadFilerChunks writes content to volume servers, assigning through the
// filer so the entry's storage rules apply.
func uploadFilerChunks(ctx context.Context, client filer_pb.SeaweedFilerClient, fullPath string, content []byte, opts saveOptions) ([]*filer_pb.FileChunk, error) {
	assignFn := func(ctx context.Context, count int, expectedDataSize uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
		resp, err := client.AssignVolume(ctx, &filer_pb.AssignVolumeRequest{
			Count:            int32(count),
			Path:             fullPath,
			ExpectedDataSize: expectedDataSize,
			RequireNoTtl:     opts.requireNoTtl,
		})
		if err != nil {
			return nil, nil, err
		}
		if err := filer_pb.AssignVolumeResponseError(resp); err != nil {
			return nil, nil, err
		}
		if resp.Location == nil || resp.FileId == "" {
			return nil, nil, fmt.Errorf("assign volume returned no location")
		}
		return nil, &operation.AssignResult{
			Fid:       resp.FileId,
			Url:       resp.Location.Url,
			PublicUrl: resp.Location.PublicUrl,
			Count:     uint64(count),
			Auth:      security.EncodedJwt(resp.Auth),
			Fsync:     resp.Fsync || opts.durable,
		}, nil
	}

	conf, err := client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
	if err != nil {
		return nil, fmt.Errorf("read filer configuration: %w", err)
	}
	if err := util.CheckDigest(conf.Digest); err != nil {
		return nil, fmt.Errorf("filer digest: %w", err)
	}

	initGlobalHTTPClientOnce.Do(util_http.InitGlobalHttpClient)
	result, err := operation.UploadReaderInChunks(ctx, util.NewBytesReader(content), &operation.ChunkedUploadOption{
		ChunkSize:  filerFileChunkSize,
		AssignFunc: assignFn,
		Digest:     conf.Digest,
		Cipher:     conf.Cipher,
	})
	if err != nil {
		// Chunks uploaded before the failure are orphaned: nothing references
		// them, so name them for fsck rather than losing them silently.
		if result != nil {
			for _, chunk := range result.FileChunks {
				glog.Warningf("iceberg: orphan chunk %s from failed upload of %s", chunk.GetFileIdString(), fullPath)
			}
		}
		return nil, err
	}
	return result.FileChunks, nil
}

// deleteFilerFile deletes a file from the filer.
func deleteFilerFile(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, fileName string) error {
	return filer_pb.DoRemove(ctx, client, dir, fileName, true, false, true, false, nil)
}

// renameClaim is the claim a rename holds on the table it moves.
const renameClaim = "rename"

// requireUnclaimedRecord refuses a write to a record that a create, delete or
// rename has claimed, unless the claim is except. The operation finishes, or
// lifts its claim, only while the record is as it claimed it.
func requireUnclaimedRecord(entry *filer_pb.Entry, except string) error {
	claim, claimed := entry.Extended[s3tables.ExtendedKeyDeleting]
	if !claimed || (except != "" && string(claim) == except) {
		return nil
	}
	return fmt.Errorf("%w: table is claimed by a %s", s3tables.ErrConcurrentUpdate, claim)
}

// updateTableMetadataXattr updates the table entry's metadata xattr with
// the new Iceberg metadata through the catalog's one mutation. The stored
// metadataVersion must still be expectedVersion; a concurrent writer fails
// it with a retryable metadata version conflict.
// newMetadataLocation is the absolute location of the new metadata file
// (e.g. "s3://bucket/ns/table/metadata/v3.metadata.json"), matching the form
// the S3 Tables catalog stores. A table entry carrying fence, when set, is
// refused, and so is one gaining it before the update lands. One that an
// operation has claimed is a conflict too.
func updateTableMetadataXattr(ctx context.Context, client filer_pb.SeaweedFilerClient, tableDir string, expectedVersion int, newFullMetadata []byte, newMetadataLocation, fence string) error {
	return updateTableMetadataXattrWith(ctx, client, tableDir, expectedVersion, "", newFullMetadata, newMetadataLocation, commitOptions{fence: fence})
}

// updateTableMetadataXattrWith is updateTableMetadataXattr fenced by
// opts.fence, under the table lock opts.held, when set, also applying
// opts.catalog to the entry in the same write. A held lock the filer no
// longer honors fails it unretried.
func updateTableMetadataXattrWith(ctx context.Context, client filer_pb.SeaweedFilerClient, tableDir string, expectedVersion int, expectedToken string, newFullMetadata []byte, newMetadataLocation string, opts commitOptions) error {
	var mutateErr error
	held := opts.held
	fence := opts.fence
	err := s3tables.MutateCatalogEntry(ctx, client, tableDir, held, func(entry *filer_pb.Entry) error {
		if _, fenced := entry.Extended[fence]; fence != "" && fenced {
			mutateErr = fmt.Errorf("table %s carries %s: %w", tableDir, fence, errTopicTableMarkedLeft)
			return mutateErr
		}
		if err := requireUnclaimedRecord(entry, opts.pastClaim); err != nil {
			return err
		}
		mutateErr = setTableMetadata(entry, expectedVersion, expectedToken, newFullMetadata, newMetadataLocation)
		if mutateErr == nil && opts.catalog != nil {
			mutateErr = opts.catalog(entry)
		}
		return mutateErr
	})
	switch {
	case err == nil:
		return nil
	case mutateErr != nil && errors.Is(err, mutateErr):
		return err
	case held != nil && (errors.Is(err, filer_pb.ErrLockNotHeld) || errors.Is(err, s3tables.ErrTableLockMismatch)):
		return fmt.Errorf("%w: %w", errTableLockLost, err)
	case errors.Is(err, s3tables.ErrConcurrentUpdate), errors.Is(err, filer_pb.ErrLockNotHeld), errors.Is(err, s3tables.ErrTableLockMismatch):
		return fmt.Errorf("%w: table metadata changed during update: %v", errMetadataVersionConflict, err)
	case errors.Is(err, filer_pb.ErrNotFound):
		return fmt.Errorf("table entry not found: %w", err)
	}
	return fmt.Errorf("update table entry: %w: %w", errCommitOutcomeUnknown, err)
}

// setTableMetadata is updateTableMetadataXattr's change to the entry. An
// expectedToken, when set, must still be the record's version token: an
// update can change the metadata without changing the version.
func setTableMetadata(entry *filer_pb.Entry, expectedVersion int, expectedToken string, newFullMetadata []byte, newMetadataLocation string) error {
	existingXattr, ok := entry.Extended[s3tables.ExtendedKeyMetadata]
	if !ok {
		return fmt.Errorf("no metadata xattr on table entry")
	}

	// Parse existing xattr, update fullMetadata
	var internalMeta map[string]json.RawMessage
	if err := json.Unmarshal(existingXattr, &internalMeta); err != nil {
		return fmt.Errorf("unmarshal existing xattr: %w", err)
	}

	versionRaw, ok := internalMeta["metadataVersion"]
	if !ok {
		return fmt.Errorf("%w: metadataVersion field missing from xattr", errMetadataVersionConflict)
	}
	var storedVersion int
	if err := json.Unmarshal(versionRaw, &storedVersion); err != nil {
		return fmt.Errorf("%w: cannot parse metadataVersion: %v", errMetadataVersionConflict, err)
	}
	if storedVersion != expectedVersion {
		return fmt.Errorf("%w: expected version %d, found %d", errMetadataVersionConflict, expectedVersion, storedVersion)
	}
	if expectedToken != "" {
		var storedToken string
		if raw, ok := internalMeta["versionToken"]; ok {
			_ = json.Unmarshal(raw, &storedToken)
		}
		if storedToken != expectedToken {
			return fmt.Errorf("%w: version token changed at version %d", errMetadataVersionConflict, storedVersion)
		}
	}

	// Update the metadata.fullMetadata field
	var metadataObj map[string]json.RawMessage
	if raw, ok := internalMeta["metadata"]; ok {
		if err := json.Unmarshal(raw, &metadataObj); err != nil {
			return fmt.Errorf("unmarshal metadata object: %w", err)
		}
	} else {
		metadataObj = make(map[string]json.RawMessage)
	}
	if stored, staged := storedTableUUID(metadataObj), icebergTableUUID(newFullMetadata); stored != "" && staged != "" && !s3tables.SameTableUUID(stored, staged) {
		return fmt.Errorf("table %s is now table %s, not %s", entry.Name, stored, staged)
	}
	metadataObj["fullMetadata"] = newFullMetadata
	if len(newFullMetadata) > s3tables.MaxRequestBodySize {
		// As in a commit of the catalog, the record names the file only.
		delete(metadataObj, "fullMetadata")
		if id := icebergTableUUID(newFullMetadata); id != "" && !s3tables.SameTableUUID(storedTableUUID(metadataObj), id) {
			var iceberg s3tables.IcebergMetadata
			if raw, ok := metadataObj["iceberg"]; ok {
				if err := json.Unmarshal(raw, &iceberg); err != nil {
					return fmt.Errorf("unmarshal metadata object: %w", err)
				}
			}
			iceberg.TableUUID = id
			raw, err := json.Marshal(iceberg)
			if err != nil {
				return fmt.Errorf("marshal metadata object: %w", err)
			}
			metadataObj["iceberg"] = raw
		}
	}
	metadataJSON, err := json.Marshal(metadataObj)
	if err != nil {
		return fmt.Errorf("marshal metadata object: %w", err)
	}
	internalMeta["metadata"] = metadataJSON

	// Increment version
	newVersion := expectedVersion + 1
	versionJSON, _ := json.Marshal(newVersion)
	internalMeta["metadataVersion"] = versionJSON

	// Update modifiedAt
	modifiedAt, _ := json.Marshal(time.Now().Format(time.RFC3339Nano))
	internalMeta["modifiedAt"] = modifiedAt

	// Update metadataLocation to point to the new metadata file
	metaLocJSON, _ := json.Marshal(newMetadataLocation)
	internalMeta["metadataLocation"] = metaLocJSON

	// Regenerate versionToken for consistency with the S3 Tables catalog
	tokenJSON, _ := json.Marshal(generateIcebergVersionToken())
	internalMeta["versionToken"] = tokenJSON

	updatedXattr, err := json.Marshal(internalMeta)
	if err != nil {
		return fmt.Errorf("marshal updated xattr: %w", err)
	}
	entry.Extended[s3tables.ExtendedKeyMetadata] = updatedXattr
	entry.Extended[s3tables.ExtendedKeyMetadataVersion] = metadataVersionXattr(newVersion)
	return nil
}

// storedTableUUID is the UUID of the table a catalog record's metadata
// object describes, or "" when it records none.
func storedTableUUID(metadataObj map[string]json.RawMessage) string {
	if id := icebergTableUUID(metadataObj["fullMetadata"]); id != "" {
		return id
	}
	var iceberg struct {
		TableUUID string `json:"tableUuid"`
	}
	if raw, ok := metadataObj["iceberg"]; ok && json.Unmarshal(raw, &iceberg) == nil {
		return iceberg.TableUUID
	}
	return ""
}

func icebergTableUUID(fullMetadata []byte) string {
	var meta struct {
		TableUUID string `json:"table-uuid"`
	}
	if len(fullMetadata) == 0 || json.Unmarshal(fullMetadata, &meta) != nil {
		return ""
	}
	return meta.TableUUID
}

func metadataVersionXattr(version int) []byte {
	return []byte(strconv.Itoa(version))
}

// generateIcebergVersionToken produces a random hex token, mirroring the
// logic in s3tables.generateVersionToken (which is unexported).
func generateIcebergVersionToken() string {
	b := make([]byte, 16)
	if _, err := rand.Read(b); err != nil {
		return fmt.Sprintf("%x", time.Now().UnixNano())
	}
	return hex.EncodeToString(b)
}
