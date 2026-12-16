package mount

import (
	"context"
	"io"
	"sort"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/mount_write"
)

// A clean chunk is still in the gateway, even if it shares a staging page
// with a dirty one. A dirty chunk and the entire tail past the original EOF
// (including holes) are authoritative in the encrypted stage.
type sseStageRanges struct {
	reader     *SSES3Reader
	path, etag string
	remoteSize int64
	chunks     []*filer_pb.FileChunk
	dirty      []bool
	rebased    bool

	// Parallel FUSE reads share one bounded lookahead window. It is never
	// part of the upload plan. Do not hold this mutex during network I/O.
	readMu            sync.Mutex
	next, windowStart int64
	window            []byte
}

func (s *sseCSIStage) startRanges(reader *SSES3Reader, path string) {
	s.data.size = int64(s.baseSize)
	s.partial = &sseStageRanges{reader: reader, path: path, etag: s.baseETag, remoteSize: s.data.size,
		chunks: s.base.Chunks, dirty: make([]bool, len(s.base.Chunks))}
}

func (p *sseStageRanges) first(off int64) int {
	return sort.Search(len(p.chunks), func(i int) bool {
		c := p.chunks[i]
		return c.Offset+int64(c.Size) > off
	})
}

func (p *sseStageRanges) fetch(ctx context.Context, b []byte, off, chunkEnd int64) error {
	const maxWindow = 8 << 20
	end := off + int64(len(b))
	p.readMu.Lock()
	if off >= p.windowStart && end <= p.windowStart+int64(len(p.window)) {
		copy(b, p.window[off-p.windowStart:])
		if end == p.windowStart+int64(len(p.window)) {
			p.window = nil
		}
		p.next = end
		p.readMu.Unlock()
		return nil
	}
	// Wait for a second consecutive request. An isolated random read
	// should not download the remainder of a multi-MiB chunk.
	ahead := off != 0 && off == p.next && end < chunkEnd && len(b) > 0 && len(b) < maxWindow
	p.readMu.Unlock()

	length := int64(len(b))
	if ahead {
		length = min(chunkEnd-off, min(maxWindow, length*64))
	}
	ctx, cancel := sseTransferContext(ctx, uint64(length))
	defer cancel()
	body, n, err := p.reader.openRange(ctx, p.path, p.etag, "", p.remoteSize, off, length)
	if err != nil {
		return err
	}
	if body != nil {
		defer body.Close()
	}
	if n < int64(len(b)) {
		return io.ErrUnexpectedEOF
	}
	if _, err := io.ReadFull(body, b); err != nil {
		return err
	}
	// The lookahead is optional: a body cut short or stalled still serves
	// the request, after a wait sized for the optional bytes alone.
	var window []byte
	if rest := n - int64(len(b)); rest > 0 {
		window = make([]byte, n)
		copy(window, b)
		stop := time.AfterFunc(time.Second+time.Duration(rest>>20)*time.Second, cancel)
		_, err := io.ReadFull(body, window[len(b):])
		stop.Stop()
		if err != nil {
			window = nil
		}
	}
	p.readMu.Lock()
	if window != nil {
		p.windowStart, p.window = off, window
	}
	p.next = end
	p.readMu.Unlock()
	return nil
}

// A failed GET has not applied any caller bytes. Unlike a failed local
// page write, it is safe to retry without losing earlier dirty ranges.
type sseRangeReadError struct{ error }

func (e sseRangeReadError) Unwrap() error { return e.error }

// Stream each clean extent in one conditional GET. A separate GET for
// every buffer would decrypt the same chunk prefix over and over.
func (s *sseCSIStage) loadRange(ctx context.Context, off, end int64) error {
	ctx, cancel := sseTransferContext(ctx, uint64(end-off))
	defer cancel()
	p := s.partial
	body, n, err := p.reader.openRange(ctx, p.path, p.etag, "", p.remoteSize, off, end-off)
	if err != nil {
		return sseRangeReadError{err}
	}
	if body != nil {
		defer body.Close()
	}
	if n != end-off {
		return sseRangeReadError{io.ErrUnexpectedEOF}
	}
	// Fill a buffer before each write so short network reads don't force
	// repeated encryption of a partially filled staging page.
	buf := make([]byte, min(n, 1<<20))
	defer clear(buf)
	for off < end {
		b := buf[:min(int64(len(buf)), end-off)]
		if _, err := io.ReadFull(body, b); err != nil {
			return sseRangeReadError{err}
		}
		if _, err := s.data.WriteAt(b, off); err != nil {
			return err
		}
		off += int64(len(b))
	}
	return nil
}

// Caller holds the handle's entry lock. Publish dirty bits only after the
// local write succeeds, so an interrupted write cannot turn data into holes.
func (s *sseCSIStage) writeAt(ctx context.Context, data []byte, off int64) error {
	p := s.partial
	if p == nil || len(data) == 0 || off < 0 {
		_, err := s.data.WriteAt(data, off)
		return err
	}
	start, end := p.first(off), off+int64(len(data))
	i := start
	for ; i < len(p.chunks) && p.chunks[i].Offset < end; i++ {
		c := p.chunks[i]
		if !p.dirty[i] && (off > c.Offset || end < c.Offset+int64(c.Size)) {
			if err := s.loadRange(ctx, c.Offset, c.Offset+int64(c.Size)); err != nil {
				return err
			}
		}
	}
	if _, err := s.data.WriteAt(data, off); err != nil {
		return err
	}
	for j := start; j < i; j++ {
		p.dirty[j] = true
	}
	return nil
}

func (s *sseCSIStage) readAt(ctx context.Context, b []byte, off int64) (int, error) {
	n, err := s.data.ReadAt(b, off)
	p := s.partial
	if p == nil || n == 0 {
		return n, err
	}
	// The counted bytes may include placeholders of unfetched clean pages.
	if err != nil && err != io.EOF {
		return 0, err
	}
	end := off + int64(n)
	for i := p.first(off); i < len(p.chunks) && p.chunks[i].Offset < end; {
		if p.dirty[i] {
			i++
			continue
		}
		lo := max(p.chunks[i].Offset, off)
		for i < len(p.chunks) && p.chunks[i].Offset < end && !p.dirty[i] {
			i++
		}
		last := p.chunks[i-1]
		hi := min(last.Offset+int64(last.Size), end)
		if fetchErr := p.fetch(ctx, b[lo-off:hi-off], lo, last.Offset+int64(last.Size)); fetchErr != nil {
			return 0, fetchErr
		}
	}
	return n, err
}

// Before unlink, resize, or any fallback to a full upload, remove the
// dependency on the old object. Never serve an unfetched extent as zeros.
func (s *sseCSIStage) materialize(ctx context.Context) error {
	if s == nil || s.partial == nil {
		return nil
	}
	if err := s.loadPrefix(ctx, s.data.size); err != nil {
		return err
	}
	s.partial = nil
	return nil
}

// A resize candidate needs only its retained prefix. Keep the live range
// map intact until the conditional upload succeeds.
func (s *sseCSIStage) loadPrefix(ctx context.Context, end int64) error {
	p := s.partial
	for i := 0; i < len(p.chunks) && p.chunks[i].Offset < end; {
		if p.dirty[i] {
			i++
			continue
		}
		start := p.chunks[i].Offset
		for i < len(p.chunks) && !p.dirty[i] {
			i++
		}
		last := p.chunks[i-1]
		if err := s.loadRange(ctx, start, min(end, last.Offset+int64(last.Size))); err != nil {
			return err
		}
	}
	return nil
}

// Fold only the tail of a pure append. Carry a group of 64 small chunks
// into the next size class, leaving the sealed prefix untouched. Even
// one-byte appends need at most four levels before reaching 1 MiB. The
// four incomplete groups fit below the Filer's 256-small-chunk limit.
func (p *sseStageRanges) appendStart(added int64) int {
	const fanout = 64
	const maxTail = 4 << 20
	i := len(p.chunks)
	for _, limit := range [...]int64{fanout, fanout * fanout, fanout * fanout * fanout, 1 << 20} {
		if added >= limit {
			continue
		}
		j, total := i, added
		for i-j < fanout-1 && total < maxTail {
			// Stop at the first incomplete level. Otherwise even one-byte
			// appends would repeatedly rewrite the higher levels.
			if j == 0 || int64(p.chunks[j-1].Size) >= limit {
				return i
			}
			n := int64(p.chunks[j-1].Size)
			if total+n > maxTail {
				break
			}
			j--
			total += n
		}
		i, added = j, total
	}
	return i
}

// Only a pure append can expand a planned range into clean bytes.
// Do not expose those bytes to the uploader until the GET is complete.
func (s *sseCSIStage) prepareUpload(ctx context.Context, rs mount_write.Ranges) error {
	p := s.partial
	if p == nil {
		return nil
	}
	if len(rs) == 0 {
		return s.materialize(ctx)
	}
	if len(rs) == 1 && rs[0].End > p.remoteSize && rs[0].Start < p.remoteSize {
		i := p.first(rs[0].Start)
		if !p.dirty[i] {
			if err := s.loadRange(ctx, rs[0].Start, p.remoteSize); err != nil {
				return err
			}
			for ; i < len(p.chunks); i++ {
				p.dirty[i] = true
			}
		}
	}
	return nil
}

func (s *sseCSIStage) planRanges() (mount_write.Ranges, int64) {
	p := s.partial
	if p == nil || p.rebased {
		return nil, s.data.size
	}
	var rs mount_write.Ranges
	var packed int64
	add := func(start, end int64) {
		packed += end - start
		if n := len(rs); n > 0 && rs[n-1].End == start {
			rs[n-1].End = end
		} else {
			rs = append(rs, mount_write.Range{Start: start, End: end})
		}
	}
	for i, c := range p.chunks {
		if p.dirty[i] {
			add(c.Offset, c.Offset+int64(c.Size))
		}
	}
	if s.data.size > p.remoteSize {
		start := p.remoteSize
		if len(rs) == 0 {
			if i := p.appendStart(s.data.size - start); i < len(p.chunks) {
				start = p.chunks[i].Offset
			}
		}
		add(start, s.data.size)
	}
	if !rs.FitsFlat(p.chunks) || mount_write.Parse(rs.String(), packed, s.base) == nil {
		return nil, s.data.size
	}
	return rs, packed
}

// A seekable view for the SDK checksum pass and the single signed POST.
// No second plaintext file and no concatenation buffer.
type packedSSEStage struct {
	data   *sseStageFile
	ranges mount_write.Ranges
}

func (p packedSSEStage) ReadAt(b []byte, off int64) (int, error) {
	n := 0
	for _, r := range p.ranges {
		length := r.End - r.Start
		if off >= length {
			off -= length
			continue
		}
		step := min(int64(len(b)-n), length-off)
		got, err := p.data.ReadAt(b[n:n+int(step)], r.Start+off)
		n += got
		if err != nil || n == len(b) {
			return n, err
		}
		off = 0
	}
	return n, io.EOF
}
