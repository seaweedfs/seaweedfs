package mount

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"encoding/binary"
	"io"
	"os"
	"slices"
	"syscall"
)

const sseStagePageSize = 64 << 10

// sseStageFile holds dirty data until the conditional gateway upload succeeds.
// Only ciphertext reaches the mount's swap directory. Holes need no storage.
// The owning FileHandle serializes updates and permits parallel ReadAt calls.
type sseStageFile struct {
	dir   string
	file  *os.File
	aead  cipher.AEAD
	pages map[int64]sseStagePage
	size  int64
}

type sseStagePage struct {
	slot int64
}

func (s *sseStageFile) open() error {
	if s.file != nil {
		return nil
	}
	var key [32]byte
	rand.Read(key[:])
	block, err := aes.NewCipher(key[:])
	clear(key[:])
	if err != nil {
		return err
	}
	aead, err := cipher.NewGCMWithRandomNonce(block)
	if err != nil {
		return err
	}
	file, err := os.CreateTemp(s.dir, "sse-write-*")
	if err != nil {
		return err
	}
	if err := os.Remove(file.Name()); err != nil {
		file.Close()
		return err
	}
	s.file, s.aead, s.pages = file, aead, make(map[int64]sseStagePage)
	return nil
}

func (s *sseStageFile) close() {
	if s.file != nil {
		s.file.Close()
	}
	*s = sseStageFile{}
}

func (s *sseStageFile) recordOffset(index, slot int64) int64 {
	return (2*index + slot) * int64(sseStagePageSize+s.aead.Overhead())
}

func (s *sseStageFile) readPage(index int64, buf []byte) error {
	page, ok := s.pages[index]
	if !ok {
		clear(buf[:sseStagePageSize])
		return nil
	}
	buf = buf[:sseStagePageSize+s.aead.Overhead()]
	if _, err := s.file.ReadAt(buf, s.recordOffset(index, page.slot)); err != nil {
		if err == io.EOF {
			return io.ErrUnexpectedEOF
		}
		return err
	}
	aad := binary.LittleEndian.AppendUint64(nil, uint64(index))
	if _, err := s.aead.Open(buf[:0], nil, buf, aad); err != nil {
		return err
	}
	return nil
}

func (s *sseStageFile) ReadAt(dst []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if len(dst) == 0 {
		return 0, nil
	}
	if off >= s.size {
		return 0, io.EOF
	}
	overhead := 0
	if s.aead != nil {
		overhead = s.aead.Overhead()
	}
	buf := make([]byte, sseStagePageSize+overhead)
	n := 0
	for n < len(dst) && off < s.size {
		if err := s.readPage(off/sseStagePageSize, buf); err != nil {
			return n, err
		}
		start := int(off % sseStagePageSize)
		step := slices.Min([]int{len(dst) - n, sseStagePageSize - start, int(min(s.size-off, sseStagePageSize))})
		copy(dst[n:n+step], buf[start:start+step])
		n, off = n+step, off+int64(step)
	}
	if n != len(dst) {
		return n, io.EOF
	}
	return n, nil
}

func (s *sseStageFile) WriteAt(src []byte, off int64) (int, error) {
	if off < 0 {
		return 0, syscall.EINVAL
	}
	if len(src) == 0 {
		return 0, nil
	}
	if err := s.open(); err != nil {
		return 0, err
	}
	first := off / sseStagePageSize
	var updated []sseStagePage
	buf := make([]byte, sseStagePageSize+s.aead.Overhead())
	sealed := make([]byte, 0, len(buf))
	for n := 0; n < len(src); {
		index, start := off/sseStagePageSize, int(off%sseStagePageSize)
		step := slices.Min([]int{sseStagePageSize - start, len(src) - n})
		if step != sseStagePageSize {
			if err := s.readPage(index, buf); err != nil {
				return 0, err
			}
		}
		copy(buf[start:start+step], src[n:n+step])
		page := s.pages[index]
		page.slot ^= 1
		aad := binary.LittleEndian.AppendUint64(nil, uint64(index))
		sealed = s.aead.Seal(sealed[:0], nil, buf[:sseStagePageSize], aad)
		if _, err := s.file.WriteAt(sealed, s.recordOffset(index, page.slot)); err != nil {
			return 0, err
		}
		updated = append(updated, page)
		n, off = n+step, off+int64(step)
	}
	// Publish only after every page was written. A short write or ENOSPC
	// leaves the previous slots readable, including on a later flush.
	for i, page := range updated {
		s.pages[first+int64(i)] = page
	}
	s.size = max(s.size, off)
	return len(src), nil
}
