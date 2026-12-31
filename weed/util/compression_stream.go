package util

import (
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

func GunzipStream(w io.Writer, r io.Reader) (int64, error) {
	gr, err := NewGzipReader(r)
	if err != nil {
		return 0, err
	}
	defer gr.Close()
	return io.Copy(w, gr)
}

// NewGzipReader is gzip.NewReader with a reader that was used before, if there is
// one. Close gives it back.
func NewGzipReader(r io.Reader) (io.ReadCloser, error) {
	gr := gzipReaderPool.Get().(*gzip.Reader)
	if err := gr.Reset(r); err != nil {
		gzipReaderPool.Put(gr)
		return nil, err
	}
	return &pooledGzipReader{gr}, nil
}

type pooledGzipReader struct{ *gzip.Reader }

func (r *pooledGzipReader) Close() error {
	if r.Reader == nil {
		return nil // closed before
	}
	err := r.Reader.Close()
	gzipReaderPool.Put(r.Reader)
	r.Reader = nil
	return err
}
