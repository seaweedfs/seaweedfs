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

const uploadChunkSize = 8 << 20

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
	// put uploads content for the file at fullPath, fsynced on every replica.
	put(ctx context.Context, fullPath string, at placement, content []byte) ([]*filer_pb.FileChunk, error)
	get(ctx context.Context, entry *filer_pb.Entry) ([]byte, error)
}

var initHTTPClientOnce sync.Once

type volumeBlobs struct {
	filer filer_pb.FilerClient
}

func (v volumeBlobs) put(ctx context.Context, fullPath string, at placement, content []byte) ([]*filer_pb.FileChunk, error) {
	var digest string
	if err := v.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var err error
		digest, err = filer_pb.ReadFilerDigest(ctx, client)
		return err
	}); err != nil {
		return nil, fmt.Errorf("read filer digest: %w", err)
	}
	if err := util.CheckDigest(digest); err != nil {
		return nil, fmt.Errorf("filer digest: %w", err)
	}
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
		Digest:      digest,
		SkipMd5Hash: true,
	})
	if err != nil {
		if result != nil {
			for _, chunk := range result.FileChunks {
				glog.Warningf("row ingest: orphan chunk %s from failed upload of %s", chunk.GetFileIdString(), fullPath)
			}
		}
		return nil, err
	}
	return result.FileChunks, nil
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
	chunks, err := in.blobs.put(ctx, fullPath, at, content)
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
	return in.filer.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CreateEntry(ctx, &filer_pb.CreateEntryRequest{
			Directory:    dir,
			Entry:        entry,
			Fsync:        true,
			RequireNoTtl: true,
		})
		if err != nil {
			return fmt.Errorf("create %s: %w", fullPath, err)
		}
		if resp.ErrorCode != filer_pb.FilerError_OK || resp.Error != "" {
			if sentinel := filer_pb.FilerErrorToSentinel(resp.ErrorCode); sentinel != nil {
				return fmt.Errorf("create %s: %w: %s", fullPath, sentinel, resp.Error)
			}
			return fmt.Errorf("create %s: %s", fullPath, resp.Error)
		}
		return nil
	})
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
