package s3_sse

import (
	"context"
	"crypto/aes"
	"crypto/cipher"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"sort"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// ReaderAt reads the plaintext of an object the S3 gateway stored with
// SSE-S3, at any offset: FileSize bytes, with zeros where nothing is stored.
// Each read decrypts only the bytes it returns. AES-CTR lets it start the
// keystream at any position of a chunk, so a range costs what it reads,
// however far into the chunk it starts. It is safe for concurrent use.
type ReaderAt struct {
	size    int64
	inline  []byte             // inline ciphertext, for an object without chunks
	raw     io.ReaderAt        // stored bytes at file offsets, for a chunked object
	views   []*filer.ChunkView // the visible part of each chunk, in file order
	chunks  map[string]*filer_pb.FileChunk
	entry   *filer_pb.Entry
	km      *SSES3KeyManager
	tracked bool // a mount wrote the chunks: each must carry its own key

	mu   sync.Mutex
	keys map[string]*ctrKey // by chunk file id; entryKeyID for the object key
}

// ctrKey positions an AES-CTR keystream: byte pos of the stream that
// encrypted a chunk is keystream byte base+pos after iv.
type ctrKey struct {
	block cipher.Block
	iv    [aes.BlockSize]byte
}

// entryKeyID caches the object-level key; no chunk file id is empty.
const entryKeyID = ""

// ErrUnsupportedSSE is NewReaderAt's error for an object it cannot decrypt:
// SSE-C, whose key only the client has, and SSE-KMS (not yet).
var ErrUnsupportedSSE = errors.New("server-side encryption type is not supported here")

// NewReaderAt returns a ReaderAt for entry, an SSE-S3 object.
//
// chunks are the entry's chunks with manifests resolved
// (filer.ResolveChunkManifest). raw reads their stored bytes at file
// offsets, with zeros in holes, as filer.ChunkGroup or filer.ChunkReadAt over
// the same chunks do; it has already undone volume-level encryption
// (FileChunk.CipherKey) and compression. Reads of ReaderAt go through raw,
// so its chunk cache serves them. raw is not used for an inline object and
// may be nil then. Close closes raw if it is an io.Closer.
func NewReaderAt(entry *filer_pb.Entry, chunks []*filer_pb.FileChunk, raw io.ReaderAt, km *SSES3KeyManager) (*ReaderAt, error) {
	if t := entry.SSEType(); t != filer_pb.SSEType_SSE_S3 {
		return nil, fmt.Errorf("%w: %v", ErrUnsupportedSSE, t)
	}
	if km == nil || !km.IsConfigured() {
		return nil, errors.New("SSE-S3 key manager is not configured")
	}
	r := &ReaderAt{
		size:    int64(min(filer.FileSize(entry), math.MaxInt64)),
		entry:   entry,
		km:      km,
		tracked: len(entry.Extended[s3_constants.MountSSES3LayoutKey]) > 0,
		keys:    map[string]*ctrKey{},
	}
	if len(chunks) == 0 {
		r.inline = entry.Content
		return r, nil
	}
	if len(entry.Content) > 0 {
		return nil, errors.New("SSE-S3 object has both inline content and chunks")
	}
	if filer.HasChunkManifest(chunks) {
		return nil, errors.New("SSE-S3 object chunk manifests are not resolved")
	}
	if raw == nil {
		return nil, errors.New("SSE-S3 object has chunks but no reader for them")
	}
	r.raw = raw
	r.chunks = make(map[string]*filer_pb.FileChunk, len(chunks))
	for _, chunk := range chunks {
		switch chunk.GetSseType() {
		case filer_pb.SSEType_NONE, filer_pb.SSEType_SSE_S3:
		default:
			return nil, fmt.Errorf("%w: chunk %s of an SSE-S3 object is %v", ErrUnsupportedSSE, chunk.GetFileIdString(), chunk.GetSseType())
		}
		r.chunks[chunk.GetFileIdString()] = chunk
	}
	// No manifests are left, so nothing is looked up.
	visibles, err := filer.NonOverlappingVisibleIntervals(context.Background(), nil, chunks, 0, math.MaxInt64)
	if err != nil {
		return nil, err
	}
	for x := filer.ViewFromVisibleIntervals(visibles, 0, r.size).Front(); x != nil; x = x.Next {
		r.views = append(r.views, x.Value)
	}
	return r, nil
}

// Size is the plaintext length, the entry's FileSize.
func (r *ReaderAt) Size() int64 { return r.size }

// Close closes the raw reader, if it is an io.Closer.
func (r *ReaderAt) Close() error {
	if c, ok := r.raw.(io.Closer); ok {
		return c.Close()
	}
	return nil
}

func (r *ReaderAt) ReadAt(p []byte, off int64) (int, error) {
	if off < 0 {
		return 0, fmt.Errorf("negative offset %d", off)
	}
	if off >= r.size {
		return 0, io.EOF
	}
	n := int(min(int64(len(p)), r.size-off))
	var m int
	var err error
	if r.raw == nil {
		m, err = r.readInline(p[:n], off)
	} else {
		m, err = r.readChunks(p[:n], off)
	}
	if err != nil {
		return m, err
	}
	if n < len(p) {
		return n, io.EOF
	}
	return n, nil
}

// readInline decrypts inline content into buf, which starts at off; past the
// content, up to the size, the file reads as zeros.
func (r *ReaderAt) readInline(buf []byte, off int64) (int, error) {
	clear(buf)
	if off >= int64(len(r.inline)) {
		return len(buf), nil
	}
	key, err := r.entryKey()
	if err != nil {
		return 0, err
	}
	stored := buf[:min(int64(len(buf)), int64(len(r.inline))-off)]
	copy(stored, r.inline[off:])
	key.xorAt(stored, off)
	return len(buf), nil
}

// readChunks reads the stored bytes at off into buf and decrypts them. The
// bytes are never handed out still encrypted: a key that fails clears them.
func (r *ReaderAt) readChunks(buf []byte, off int64) (int, error) {
	m, err := r.raw.ReadAt(buf, off)
	if err == io.EOF {
		err = nil
		if m < len(buf) {
			// the size says there is more
			err = io.ErrUnexpectedEOF
		}
	}
	if decErr := r.decryptChunks(buf[:m], off); decErr != nil {
		clear(buf)
		return 0, decErr
	}
	return m, err
}

// decryptChunks decrypts buf, the stored bytes at off, in place: each part a
// chunk stores with that chunk's keystream, holes left as the zeros raw read.
func (r *ReaderAt) decryptChunks(buf []byte, off int64) error {
	end := off + int64(len(buf))
	i := sort.Search(len(r.views), func(i int) bool {
		v := r.views[i]
		return v.ViewOffset+int64(v.ViewSize) > off
	})
	for ; i < len(r.views) && r.views[i].ViewOffset < end; i++ {
		v := r.views[i]
		start, stop := max(off, v.ViewOffset), min(end, v.ViewOffset+int64(v.ViewSize))
		key, base, err := r.chunkKey(v.FileId)
		if err != nil {
			return err
		}
		key.xorAt(buf[start-off:stop-off], base+v.OffsetInChunk+(start-v.ViewOffset))
	}
	return nil
}

// chunkKey returns the keystream of the chunk and where the chunk starts in
// it. S3 gives each chunk it writes a key of its own, its IV the stream
// position the chunk starts at; older objects have only the object key, one
// stream over the whole object.
func (r *ReaderAt) chunkKey(fileID string) (*ctrKey, int64, error) {
	chunk, ok := r.chunks[fileID]
	if !ok {
		return nil, 0, fmt.Errorf("SSE-S3 chunk %s not found", fileID)
	}
	if chunk.GetSseType() == filer_pb.SSEType_SSE_S3 && len(chunk.GetSseMetadata()) > 0 {
		key, err := r.cachedKey(fileID, func() (*SSES3Key, []byte, error) {
			key, err := DeserializeSSES3Metadata(chunk.GetSseMetadata(), r.km)
			if err != nil {
				return nil, nil, fmt.Errorf("SSE-S3 metadata of chunk %s: %w", fileID, err)
			}
			return key, key.IV, nil
		})
		return key, 0, err
	}
	if r.tracked {
		return nil, 0, fmt.Errorf("missing SSE-S3 metadata for tracked chunk %s", fileID)
	}
	key, err := r.entryKey()
	return key, chunk.GetOffset(), err
}

// entryKey is the object-level key, which inline objects and objects
// written before per-chunk keys use.
func (r *ReaderAt) entryKey() (*ctrKey, error) {
	return r.cachedKey(entryKeyID, func() (*SSES3Key, []byte, error) {
		keyData := r.entry.GetExtended()[s3_constants.SeaweedFSSSES3Key]
		if len(keyData) == 0 {
			return nil, nil, errors.New("SSE-S3 key metadata not found in entry")
		}
		key, err := DeserializeSSES3Metadata(keyData, r.km)
		if err != nil {
			return nil, nil, fmt.Errorf("SSE-S3 metadata: %w", err)
		}
		iv, err := GetSSES3IV(r.entry, key, r.km)
		if err != nil {
			return nil, nil, err
		}
		return key, iv, nil
	})
}

func (r *ReaderAt) cachedKey(id string, load func() (*SSES3Key, []byte, error)) (*ctrKey, error) {
	r.mu.Lock()
	defer r.mu.Unlock()
	if key, ok := r.keys[id]; ok {
		return key, nil
	}
	key, iv, err := load()
	if err != nil {
		return nil, err
	}
	ctr, err := newCTRKey(key, iv)
	if err != nil {
		return nil, err
	}
	r.keys[id] = ctr
	return ctr, nil
}

// newCTRKey checks the key and IV as CreateSSES3DecryptedReader does,
// including the key commitment, before anything is decrypted with them.
func newCTRKey(key *SSES3Key, iv []byte) (*ctrKey, error) {
	if err := ValidateIV(iv, "SSE-S3 IV"); err != nil {
		return nil, err
	}
	if err := VerifyKeyCommitment(key.Key, iv, key.Algorithm, key.KeyCommitment); err != nil {
		return nil, err
	}
	block, err := aes.NewCipher(key.Key)
	if err != nil {
		return nil, fmt.Errorf("create AES cipher: %w", err)
	}
	k := &ctrKey{block: block}
	copy(k.iv[:], iv)
	return k, nil
}

// xorAt XORs buf with the keystream from byte pos on, as cipher.NewCTR(block,
// iv) produces it after pos bytes.
func (k *ctrKey) xorAt(buf []byte, pos int64) {
	if len(buf) == 0 {
		return
	}
	iv := ctrAdd(k.iv, uint64(pos)/aes.BlockSize)
	stream := cipher.NewCTR(k.block, iv[:])
	if skip := pos % aes.BlockSize; skip > 0 {
		var discard [aes.BlockSize]byte
		stream.XORKeyStream(discard[:skip], discard[:skip])
	}
	stream.XORKeyStream(buf, buf)
}

// ctrAdd adds blocks to the 128-bit big-endian counter iv, carrying across
// all 16 bytes and wrapping as cipher.NewCTR does. CalculateIVWithOffset
// carries only through the low 8 bytes, so it differs from the stream once
// a random IV's low half overflows.
func ctrAdd(iv [aes.BlockSize]byte, blocks uint64) [aes.BlockSize]byte {
	lo, carry := bits.Add64(binary.BigEndian.Uint64(iv[8:]), blocks, 0)
	hi := binary.BigEndian.Uint64(iv[:8]) + carry
	binary.BigEndian.PutUint64(iv[:8], hi)
	binary.BigEndian.PutUint64(iv[8:], lo)
	return iv
}
