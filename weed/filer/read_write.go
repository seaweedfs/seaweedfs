package filer

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

func ReadEntry(masterClient *wdclient.MasterClient, filerClient filer_pb.SeaweedFilerClient, dir, name string, byteBuffer *bytes.Buffer) error {

	request := &filer_pb.LookupDirectoryEntryRequest{
		Directory: dir,
		Name:      name,
	}
	respLookupEntry, err := filer_pb.LookupEntry(context.Background(), filerClient, request)
	if err != nil {
		return err
	}
	if len(respLookupEntry.Entry.Content) > 0 {
		_, err = byteBuffer.Write(respLookupEntry.Entry.Content)
		return err
	}

	return StreamContent(masterClient, byteBuffer, respLookupEntry.Entry.GetChunks(), 0, int64(FileSize(respLookupEntry.Entry)))

}

// ErrDataInChunks is returned for a file whose data is held in chunks rather
// than inside the filer, as a mount, WebDAV or SFTP write leaves it.
var ErrDataInChunks = errors.New("file data is held in chunks, not inside the filer")

// ReadInsideFiler returns the content the filer holds inline for an entry.
// It refuses an entry whose data is only in chunks: read as empty, such a file
// would be dropped whole by a caller that changes what it read and saves it
// back with SaveInsideFiler.
func ReadInsideFiler(ctx context.Context, filerClient filer_pb.SeaweedFilerClient, dir, name string) (content []byte, err error) {
	request := &filer_pb.LookupDirectoryEntryRequest{
		Directory: dir,
		Name:      name,
	}
	respLookupEntry, err := filer_pb.LookupEntry(ctx, filerClient, request)
	if err != nil {
		return
	}
	if err = checkDataInsideFiler(respLookupEntry.Entry); err != nil {
		return nil, err
	}
	content = respLookupEntry.Entry.Content
	return
}

// checkDataInsideFiler refuses an entry that has chunks but no inline content.
// An entry with both is read by its content, which is what the filer loads.
func checkDataInsideFiler(entry *filer_pb.Entry) error {
	if len(entry.Content) == 0 && len(entry.GetChunks()) > 0 {
		return ErrDataInChunks
	}
	return nil
}

// SaveInsideFiler writes content into the entry's inline Content. The content
// MD5 is stamped on every write so the entry's ETag always describes what is
// actually stored: conditional writers key IF_ETAG_MATCH off it, and a hash
// left behind by an earlier write would make that condition pass against
// content that has since changed. The content replaces the file's data whole:
// chunks the entry holds are dropped and freed, so content built from a read
// must have read them: ReadEntry does, and ReadInsideFiler refuses a file
// held only in chunks.
func SaveInsideFiler(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, name string, content []byte) error {

	resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
		Directory: dir,
		Name:      name,
	})

	contentMd5 := util.Md5(content)

	if err == filer_pb.ErrNotFound {
		err = filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry: &filer_pb.Entry{
				Name:        name,
				IsDirectory: false,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    time.Now().Unix(),
					Crtime:   time.Now().Unix(),
					FileMode: uint32(0644),
					FileSize: uint64(len(content)),
					Md5:      contentMd5,
				},
				Content: content,
			},
			SkipCheckParentDirectory: false,
		})
	} else if err == nil {
		entry := resp.Entry
		if !SetInlineContent(entry, content, contentMd5) {
			return nil
		}
		err = filer_pb.UpdateEntry(ctx, client, &filer_pb.UpdateEntryRequest{
			Directory: dir,
			Entry:     entry,
		})
	}

	return err
}

// updateInsideFilerAttempts bounds how often UpdateInsideFiler starts over. Each
// time somebody else has saved a change, so this is about how many can come at once.
const updateInsideFilerAttempts = 30

// UpdateInsideFiler saves what update makes of the content the filer holds inline
// for an entry, which is empty if there is no such entry. Nothing is saved if
// update returns nil. When somebody else saved or deleted the file in between, it
// starts over from what is there now instead of overwriting it.
func UpdateInsideFiler(ctx context.Context, client filer_pb.SeaweedFilerClient, dir, name string, update func(content []byte) ([]byte, error)) error {
	for attempt := 1; ; attempt++ {
		entry := &filer_pb.Entry{Name: name}
		unchanged := &filer_pb.WriteCondition_Clause{Kind: filer_pb.WriteCondition_IF_NOT_EXISTS}
		resp, err := filer_pb.LookupEntry(ctx, client, &filer_pb.LookupDirectoryEntryRequest{
			Directory: dir,
			Name:      name,
		})
		if err == nil {
			if err := checkDataInsideFiler(resp.Entry); err != nil {
				return fmt.Errorf("read %s/%s: %w", dir, name, err)
			}
			entry = resp.Entry
			unchanged = &filer_pb.WriteCondition_Clause{
				Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
				ExpectedEntry: proto.Clone(entry).(*filer_pb.Entry),
			}
		} else if !errors.Is(err, filer_pb.ErrNotFound) {
			return fmt.Errorf("read %s/%s: %w", dir, name, err)
		}

		content, err := update(entry.Content)
		if err != nil || content == nil || !SetInlineContent(entry, content, util.Md5(content)) {
			return err
		}
		err = filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry:     entry,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{unchanged}},
		})
		if !errors.Is(err, filer_pb.ErrPreconditionFailed) && status.Code(err) != codes.FailedPrecondition {
			return err
		}
		if attempt == updateInsideFilerAttempts {
			return fmt.Errorf("gave up after %d attempts, %s/%s keeps changing: %w", attempt, dir, name, err)
		}
		// Those that came together would read and fail together again. A filer with its
		// own store may still have to receive the save that landed.
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(attempt)*time.Millisecond + rand.N(time.Duration(attempt)*10*time.Millisecond)):
		}
	}
}

// SetInlineContent makes content the whole of entry's data. The entry may have
// been written in chunks, by a mount, WebDAV or SFTP: those are dropped, for
// the filer to free on the update as on any overwrite. Left beside the
// content, they keep the file's size and are what the filer's HTTP GET, SFTP
// and S3 serve, while the filer itself and WebDAV read the content. It reports
// false, and changes nothing, when the entry holds just that content already.
func SetInlineContent(entry *filer_pb.Entry, content, contentMd5 []byte) (changed bool) {
	if bytes.Equal(entry.Content, content) && bytes.Equal(entry.GetAttributes().GetMd5(), contentMd5) && len(entry.GetChunks()) == 0 {
		return false
	}
	if entry.Attributes == nil {
		entry.Attributes = &filer_pb.FuseAttributes{Crtime: time.Now().Unix(), FileMode: uint32(0644)}
	}
	entry.ClearContentDigest()
	entry.Content = content
	entry.Chunks = nil
	entry.Attributes.Mtime = time.Now().Unix()
	entry.Attributes.FileSize = uint64(len(content))
	entry.Attributes.Md5 = contentMd5
	return true
}
