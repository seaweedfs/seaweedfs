package rowchannel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"path"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

const (
	uploadChunkSize = 8 << 20
	// chunkCleanupWait bounds the deletion of the chunks no file came to
	// hold, even for a cancelled request.
	chunkCleanupWait = 30 * time.Second
)

// placement is where a channel's files are stored: always durable and
// never expiring, in the table bucket's collection with explicit replication.
type placement struct {
	collection  string
	replication string
}

func (s *State) placement() placement {
	return placement{collection: s.Collection, replication: s.Replication}
}

// blobStore holds the bytes of batch and page files.
type blobStore interface {
	// put uploads content for the file at fullPath, fsynced on every
	// replica. A failed put deletes the chunks it uploaded; discard deletes
	// those of a put no file came to hold.
	put(ctx context.Context, fullPath string, at placement, content []byte) (chunks []*filer_pb.FileChunk, discard func(), err error)
	get(ctx context.Context, entry *filer_pb.Entry) ([]byte, error)
}

var initHTTPClientOnce sync.Once

type volumeBlobs struct {
	filer filer_pb.FilerClient
}

func (v volumeBlobs) put(ctx context.Context, fullPath string, at placement, content []byte) ([]*filer_pb.FileChunk, func(), error) {
	var conf *filer_pb.GetFilerConfigurationResponse
	if err := v.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		conf, err = client.GetFilerConfiguration(ctx, &filer_pb.GetFilerConfigurationRequest{})
		return err
	}); err != nil {
		return nil, nil, fmt.Errorf("read filer configuration: %w", err)
	}
	if err := util.CheckDigest(conf.Digest); err != nil {
		return nil, nil, fmt.Errorf("filer digest: %w", err)
	}
	// the volume and write token of each assigned file ID, to delete it
	var assignedMu sync.Mutex
	assigned := make(map[string]*operation.AssignResult)
	assign := func(ctx context.Context, count int, expectedDataSize uint64) (*operation.VolumeAssignRequest, *operation.AssignResult, error) {
		var result *operation.AssignResult
		err := v.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.AssignVolume(ctx, assignRequest(fullPath, at, count, expectedDataSize))
			if err != nil {
				return err
			}
			if resp.Error != "" {
				if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
					return fmt.Errorf("%w: %s", sentinel, resp.Error)
				}
				return errors.New(resp.Error)
			}
			if resp.Location == nil || resp.FileId == "" {
				return errors.New("assign volume returned no location")
			}
			result = &operation.AssignResult{
				Fid:       resp.FileId,
				Url:       resp.Location.Url,
				PublicUrl: resp.Location.PublicUrl,
				Count:     uint64(count),
				Auth:      security.EncodedJwt(resp.Auth),
				Fsync:     true,
			}
			assignedMu.Lock()
			assigned[result.Fid] = result
			assignedMu.Unlock()
			return nil
		})
		return nil, result, err
	}
	initHTTPClientOnce.Do(util_http.InitGlobalHttpClient)
	result, err := operation.UploadReaderInChunks(ctx, bytes.NewReader(content), &operation.ChunkedUploadOption{
		ChunkSize:   uploadChunkSize,
		Collection:  at.collection,
		Replication: at.replication,
		AssignFunc:  assign,
		Digest:      conf.Digest,
		Cipher:      conf.Cipher,
		SkipMd5Hash: true,
	})
	var chunks []*filer_pb.FileChunk
	if result != nil {
		chunks = result.FileChunks
	}
	discard := func() {
		assignedMu.Lock()
		defer assignedMu.Unlock()
		deleteChunks(ctx, fullPath, chunks, assigned)
	}
	if err != nil {
		discard()
		return nil, nil, err
	}
	return chunks, discard, nil
}

// deleteChunks deletes chunks from the volumes assigned them, each with its
// write token. One it cannot delete is left to volume.fsck.
func deleteChunks(ctx context.Context, fullPath string, chunks []*filer_pb.FileChunk, assigned map[string]*operation.AssignResult) {
	if len(chunks) == 0 {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), chunkCleanupWait)
	defer cancel()
	for _, chunk := range chunks {
		fid := chunk.GetFileIdString()
		err := errors.New("no assignment recorded")
		if a := assigned[fid]; a != nil {
			err = util_http.Delete(ctx, fmt.Sprintf("http://%s/%s", a.Url, fid), string(a.Auth))
		}
		if err != nil {
			glog.Warningf("row ingest: orphan chunk %s of %s: %v", fid, fullPath, err)
		}
	}
}

func assignRequest(fullPath string, at placement, count int, expectedDataSize uint64) *filer_pb.AssignVolumeRequest {
	return &filer_pb.AssignVolumeRequest{
		Count:            int32(count),
		Path:             fullPath,
		Collection:       at.collection,
		Replication:      at.replication,
		ExpectedDataSize: expectedDataSize,
		RequireNoTtl:     true,
	}
}

func (v volumeBlobs) get(ctx context.Context, entry *filer_pb.Entry) ([]byte, error) {
	if len(entry.Content) > 0 || len(entry.Chunks) == 0 {
		return entry.Content, nil
	}
	initHTTPClientOnce.Do(util_http.InitGlobalHttpClient)
	reader := filer.NewChunkStreamReaderFromLookup(ctx, filer.LookupFn(v.filer), entry.GetChunks())
	defer reader.Close()
	return io.ReadAll(reader)
}

// writeFile stores content at dir/name as an immutable, durable,
// non-expiring file.
func (in *Ingester) writeFile(ctx context.Context, dir, name string, at placement, content []byte, extended map[string][]byte, mime string) error {
	fullPath := path.Join(dir, name)
	chunks, discard, err := in.blobs.put(ctx, fullPath, at, content)
	if err != nil {
		return fmt.Errorf("upload %s: %w", fullPath, err)
	}
	now := time.Now().Unix()
	entry := &filer_pb.Entry{
		Name: name,
		Attributes: &filer_pb.FuseAttributes{
			Mtime:    now,
			Crtime:   now,
			FileMode: 0600,
			FileSize: uint64(len(content)),
			Mime:     mime,
		},
		Chunks:   chunks,
		Extended: extended,
	}
	// A filer client may replay the create on another filer after a
	// transport error, so a refusal settles nothing once any attempt's
	// outcome was unknown: that attempt may still link the chunks.
	var refused, unknown bool
	err = in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory:    dir,
			Entry:        entry,
			Fsync:        true,
			RequireNoTtl: true,
		})
		if err != nil {
			unknown = true
			return fmt.Errorf("create %s: %w", fullPath, err)
		}
		if resp.ErrorCode != filer_pb.FilerError_OK || resp.Error != "" {
			refused = true
			if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
				return fmt.Errorf("create %s: %w: %s", fullPath, sentinel, resp.Error)
			}
			return fmt.Errorf("create %s: %s", fullPath, resp.Error)
		}
		return nil
	})
	// After a lost reply the entry may hold the chunks, and its deletion
	// frees them.
	if refused && !unknown && !in.holdsChunks(ctx, dir, name, chunks) {
		discard()
	}
	return err
}

// holdsChunks reports whether the file at dir/name holds any of chunks, or
// whether that cannot be told.
func (in *Ingester) holdsChunks(ctx context.Context, dir, name string, chunks []*filer_pb.FileChunk) bool {
	var entry *filer_pb.Entry
	err := in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return false
	}
	if err != nil {
		return true
	}
	for _, held := range entry.GetChunks() {
		for _, chunk := range chunks {
			if held.GetFileIdString() == chunk.GetFileIdString() {
				return true
			}
		}
	}
	return false
}

// readFile returns the file at dir/name, or filer_pb.ErrNotFound.
func (in *Ingester) readFile(ctx context.Context, dir, name string) (*filer_pb.Entry, []byte, error) {
	var entry *filer_pb.Entry
	err := in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			return err
		}
		entry = resp.Entry
		return nil
	})
	if err != nil {
		return nil, nil, err
	}
	data, err := in.blobs.get(ctx, entry)
	if err != nil {
		return nil, nil, fmt.Errorf("read %s/%s: %w", dir, name, err)
	}
	if uint64(len(data)) != entry.GetAttributes().GetFileSize() {
		return nil, nil, fmt.Errorf("read %s/%s: %d of %d bytes", dir, name, len(data), entry.GetAttributes().GetFileSize())
	}
	return entry, data, nil
}

func (in *Ingester) deleteFile(ctx context.Context, dir, name string) error {
	return in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		err := filer_pb.DoRemove(ctx, client, dir, name, true, false, true, false, nil)
		if errors.Is(err, filer_pb.ErrNotFound) {
			return nil
		}
		return err
	})
}

// listFiles returns the names of the files in dir, in name order.
func (in *Ingester) listFiles(ctx context.Context, dir string) ([]*filer_pb.Entry, error) {
	var entries []*filer_pb.Entry
	err := filer_pb.ReadDirAllEntries(ctx, in.filer, util.FullPath(dir), "", func(entry *filer_pb.Entry, isLast bool) error {
		if !entry.IsDirectory {
			entries = append(entries, entry)
		}
		return nil
	})
	if errors.Is(err, filer_pb.ErrNotFound) {
		return nil, nil
	}
	return entries, err
}
