package util

import (
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/klauspost/compress/gzip"
)

var (
	gzipReaderPool = sync.Pool{
		New: func() interface{} {
			return new(gzip.Reader)
			//return gzip.NewReader()
		},
	}

	gzipWriterPool = sync.Pool{
		New: func() interface{} {
			w, _ := gzip.NewWriterLevel(nil, gzip.BestSpeed)
			return w
		},
	}
)

func GzipStream(w io.Writer, r io.Reader) (int64, error) {
	gw, ok := gzipWriterPool.Get().(*gzip.Writer)
	if !ok {
		return 0, fmt.Errorf("gzip: new writer error")
	}
	gw.Reset(w)
	defer func() {
		gw.Close()
		gzipWriterPool.Put(gw)
	}()
	return io.Copy(gw, r)
}

// GunzipStream fails with ErrOverSizeLimit once it has written sizeLimit bytes
// and there are more.
func GunzipStream(w io.Writer, r io.Reader, sizeLimit int64) (int64, error) {
	gr, err := NewGzipReader(r, sizeLimit)
	if err != nil {
		return 0, err
	}
	defer gr.Close()
	return io.Copy(w, gr)
}

func pooledGzipReader(r io.Reader) (*gzip.Reader, error) {
	gr := gzipReaderPool.Get().(*gzip.Reader)
	if err := gr.Reset(r); err != nil {
		gzipReaderPool.Put(gr)
		return nil, err
	}
	return gr, nil
}

// NewGzipReader is gzip.NewReader with a reader that was used before, if there is
// one. Close gives it back. Whoever stored the data decides what it expands to,
// so reading more than sizeLimit bytes fails as it does with LimitSize.
func NewGzipReader(r io.Reader, sizeLimit int64) (io.ReadCloser, error) {
	gr, err := pooledGzipReader(r)
	if err != nil {
		return nil, err
	}
	return &limitedGzipReader{LimitSize(gr, sizeLimit), gr}, nil
}

type limitedGzipReader struct {
	io.Reader
	gzip *gzip.Reader
}

func (r *limitedGzipReader) Close() error {
	if r.gzip == nil {
		return nil // closed before
	}
	err := r.gzip.Close()
	gzipReaderPool.Put(r.gzip)
	r.Reader, r.gzip = nil, nil
	return err
}

// ErrOverSizeLimit is what a reader of LimitSize fails with.
var ErrOverSizeLimit = errors.New("data is over the size limit")

// LimitSize returns a reader that fails once r holds more than sizeLimit bytes,
// where an io.LimitReader would end as if that was all.
func LimitSize(r io.Reader, sizeLimit int64) io.Reader {
	return &sizeLimitReader{r, sizeLimit}
}

type sizeLimitReader struct {
	io.Reader
	left int64
}

func (r *sizeLimitReader) Read(p []byte) (int, error) {
	n, err := r.Reader.Read(p)
	if int64(n) > r.left {
		n, err = int(r.left), ErrOverSizeLimit
	}
	r.left -= int64(n)
	return n, err
}
