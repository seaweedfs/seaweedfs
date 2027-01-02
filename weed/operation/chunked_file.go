package operation

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"sort"
	"strings"
	"sync"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

var (
	// when the remote server does not allow range requests (Accept-Ranges was not set)
	ErrRangeRequestsNotSupported = errors.New("Range requests are not supported by the remote server")
	// ErrInvalidRange is returned by Read when trying to read past the end of the file
	ErrInvalidRange = errors.New("Invalid range")
)

type ChunkInfo struct {
	Fid    string `json:"fid"`
	Offset int64  `json:"offset"`
	Size   int64  `json:"size"`
}

type ChunkList []*ChunkInfo

type ChunkManifest struct {
	Name   string    `json:"name,omitempty"`
	Mime   string    `json:"mime,omitempty"`
	Size   int64     `json:"size,omitempty"`
	Chunks ChunkList `json:"chunks,omitempty"`
}

// seekable chunked file reader
type ChunkedFileReader struct {
	totalSize      int64
	chunkList      []*ChunkInfo
	master         pb.ServerAddress
	pos            int64
	pr             *io.PipeReader
	pw             *io.PipeWriter
	mutex          sync.Mutex
	grpcDialOption grpc.DialOption
	// ReadJwt is the token for reading a chunk, where volume servers ask for one.
	ReadJwt func(fileId string) string
}

func (s ChunkList) Len() int           { return len(s) }
func (s ChunkList) Less(i, j int) bool { return s[i].Offset < s[j].Offset }
func (s ChunkList) Swap(i, j int)      { s[i], s[j] = s[j], s[i] }

func LoadChunkManifest(buffer []byte, isCompressed bool) (*ChunkManifest, error) {
	if isCompressed {
		var err error
		if buffer, err = util.DecompressData(buffer); err != nil {
			glog.V(0).Infof("fail to decompress chunk manifest: %v", err)
			if errors.Is(err, util.ErrOverSizeLimit) {
				return nil, err
			}
		}
	}
	cm := ChunkManifest{}
	if e := json.Unmarshal(buffer, &cm); e != nil {
		return nil, e
	}
	sort.Sort(cm.Chunks)
	return &cm, nil
}

func (cm *ChunkManifest) Marshal() ([]byte, error) {
	return json.Marshal(cm)
}

func (cm *ChunkManifest) DeleteChunks(masterFn GetMasterFn, usePublicUrl bool, grpcDialOption grpc.DialOption) error {
	var fileIds []string
	for _, ci := range cm.Chunks {
		fileIds = append(fileIds, ci.Fid)
	}
	results := DeleteFileIds(masterFn, usePublicUrl, grpcDialOption, fileIds)

	// Check for any errors in results
	for _, result := range results {
		if result.Error != "" {
			glog.V(0).Infof("delete file %+v: %v", result.FileId, result.Error)
			return fmt.Errorf("chunk delete %v: %v", result.FileId, result.Error)
		}
	}

	return nil
}

func readChunkNeedle(fileUrl string, w io.Writer, offset int64, size int64, jwt string) (written int64, e error) {
	req, err := http.NewRequest(http.MethodGet, fileUrl, nil)
	if err != nil {
		return written, err
	}
	if offset > 0 {
		req.Header.Set("Range", fmt.Sprintf("bytes=%d-", offset))
	}
	if jwt != "" {
		req.Header.Set("Authorization", security.BearerPrefix+jwt)
	}

	resp, err := util_http.Do(req)
	if err != nil {
		return written, err
	}
	defer util_http.CloseResponse(resp)

	switch resp.StatusCode {
	case http.StatusRequestedRangeNotSatisfiable:
		return written, ErrInvalidRange
	case http.StatusOK:
		if offset > 0 {
			return written, ErrRangeRequestsNotSupported
		}
	case http.StatusPartialContent:
		break
	default:
		return written, util_http.StatusError(fileUrl, resp)

	}
	written, e = io.CopyN(w, resp.Body, size)
	if e == io.EOF {
		e = fmt.Errorf("%s: %d of %d bytes: %w", fileUrl, written, size, io.ErrUnexpectedEOF)
	}
	return written, e
}

func NewChunkedFileReader(chunkList []*ChunkInfo, master pb.ServerAddress, grpcDialOption grpc.DialOption) *ChunkedFileReader {
	var totalSize int64
	for _, chunk := range chunkList {
		totalSize += chunk.Size
	}
	sort.Sort(ChunkList(chunkList))
	return &ChunkedFileReader{
		totalSize:      totalSize,
		chunkList:      chunkList,
		master:         master,
		grpcDialOption: grpcDialOption,
	}
}

func (cf *ChunkedFileReader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekStart:
	case io.SeekCurrent:
		offset += cf.pos
	case io.SeekEnd:
		offset = cf.totalSize + offset
	default:
		return cf.pos, fmt.Errorf("invalid whence %d: %w", whence, ErrInvalidRange)
	}
	if offset < 0 || offset > cf.totalSize {
		return cf.pos, ErrInvalidRange
	}
	if cf.pos != offset {
		cf.Close()
	}
	cf.pos = offset
	return cf.pos, nil
}

func (cf *ChunkedFileReader) WriteTo(w io.Writer) (n int64, err error) {
	// What an open pipe has read ahead is not part of this copy.
	cf.Close()
	n, err = cf.writeFrom(w, cf.pos)
	cf.pos += n
	return n, err
}

// writeFrom leaves cf.pos alone: it also runs behind the pipe, ahead of the
// reader and possibly past a Seek.
func (cf *ChunkedFileReader) writeFrom(w io.Writer, pos int64) (n int64, err error) {
	chunkIndex := -1
	chunkStartOffset := int64(0)
	for i, ci := range cf.chunkList {
		if pos >= ci.Offset && pos < ci.Offset+ci.Size {
			chunkIndex = i
			chunkStartOffset = pos - ci.Offset
			break
		}
	}
	if chunkIndex < 0 {
		return n, ErrInvalidRange
	}
	for ; chunkIndex < len(cf.chunkList); chunkIndex++ {
		wn, e := cf.readChunk(cf.chunkList[chunkIndex], w, chunkStartOffset)
		n += wn
		if e != nil {
			return n, e
		}
		chunkStartOffset = 0
	}
	return n, nil
}

// parseChunkFid reads the file id of a manifest's chunk. The uploader wrote it,
// so only the parsed id may go into a URL.
func parseChunkFid(fid string) (*needle.FileId, error) {
	vid, keyCookie, err := ParseFileId(fid)
	if err != nil {
		return nil, err
	}
	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		return nil, err
	}
	keyCookie, _, _ = strings.Cut(keyCookie, ".")
	n := new(needle.Needle)
	if err = n.ParsePath(keyCookie); err != nil {
		return nil, err
	}
	return needle.NewFileIdFromNeedle(volumeId, n), nil
}

// readChunk reads the chunk from the first replica that serves it. A failure
// drops the volume's cached locations, and once every cached replica has
// failed the master is asked again. A replica that already sent part of the
// chunk is not continued elsewhere: a volume server streams a needle before
// its checksum is verified, so those bytes may be the corrupt ones. A chunk
// that is a manifest is read as stored: expanding it could go on without end.
func (cf *ChunkedFileReader) readChunk(ci *ChunkInfo, w io.Writer, offset int64) (written int64, err error) {
	parsed, err := parseChunkFid(ci.Fid)
	if err != nil {
		return 0, fmt.Errorf("invalid chunk fid %q: %w", ci.Fid, err)
	}
	fid, vid := parsed.String(), parsed.VolumeId.String()
	masterFn := func(_ context.Context) pb.ServerAddress {
		return cf.master
	}
	dst := &writeErrorRecorder{Writer: w}
	tried := make(map[string]bool)
	for range 2 {
		fileUrls, jwt, lookupError := lookupFileIdUrls(masterFn, cf.grpcDialOption, fid)
		if lookupError != nil {
			if err == nil {
				err = lookupError
			}
			return 0, err
		}
		if cf.ReadJwt != nil {
			jwt = cf.ReadJwt(fid)
		}
		for _, fileUrl := range fileUrls {
			if tried[fileUrl] {
				continue
			}
			tried[fileUrl] = true
			written, err = readChunkNeedle(fileUrl+"?cm=false", dst, offset, ci.Size-offset, jwt)
			if err == nil || dst.err != nil {
				return written, err
			}
			glog.V(0).Infof("read chunk %s from %s: %v", fid, fileUrl, err)
			InvalidateVolumeIdLocationCache(vid)
			if written > 0 {
				return written, err
			}
		}
	}
	return 0, err
}

type writeErrorRecorder struct {
	io.Writer
	err error
}

func (r *writeErrorRecorder) Write(p []byte) (int, error) {
	n, err := r.Writer.Write(p)
	if err != nil {
		r.err = err
	}
	return n, err
}

func (cf *ChunkedFileReader) ReadAt(p []byte, off int64) (n int, err error) {
	if _, err = cf.Seek(off, io.SeekStart); err != nil {
		return 0, err
	}
	return cf.Read(p)
}

func (cf *ChunkedFileReader) Read(p []byte) (int, error) {
	n, err := cf.getPipeReader().Read(p)
	cf.pos += int64(n)
	return n, err
}

func (cf *ChunkedFileReader) Close() (e error) {
	cf.mutex.Lock()
	defer cf.mutex.Unlock()
	return cf.closePipe()
}

func (cf *ChunkedFileReader) closePipe() (e error) {
	if cf.pr != nil {
		if err := cf.pr.Close(); err != nil {
			e = err
		}
	}
	cf.pr = nil
	if cf.pw != nil {
		if err := cf.pw.Close(); err != nil {
			e = err
		}
	}
	cf.pw = nil
	return e
}

func (cf *ChunkedFileReader) getPipeReader() io.Reader {
	cf.mutex.Lock()
	defer cf.mutex.Unlock()
	if cf.pr != nil && cf.pw != nil {
		return cf.pr
	}
	cf.closePipe()
	cf.pr, cf.pw = io.Pipe()
	go func(pw *io.PipeWriter, pos int64) {
		_, e := cf.writeFrom(pw, pos)
		pw.CloseWithError(e)
	}(cf.pw, cf.pos)
	return cf.pr
}
