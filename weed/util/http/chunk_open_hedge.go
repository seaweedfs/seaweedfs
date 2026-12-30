package http

import (
	"context"
	"errors"
	"io"
	"net/http"
	"sync"
)

// OpenChunk opens a chunk on the first of urls, its locations, that open answers
// for, and returns the response with that location. open sends the request, with
// DoRecordingReachability, and has an error for a response that is of no use. The
// caller reads the body and closes it.
//
// The locations are asked as in hedgedChunkPass: those that did not answer lately
// come last, the next one is asked once one fails, and as well once one has not
// answered for chunkReadAnswerDelay. A body that has begun is not hedged.
//
// The error has what went wrong at each location that was asked.
func OpenChunk(ctx context.Context, urls []string, open func(ctx context.Context, url string) (*http.Response, error)) (*http.Response, string, error) {
	var (
		mu     sync.Mutex
		opened *http.Response
		from   string
		errs   []error
	)
	attempt := func(attemptCtx context.Context, url string, _ []byte, _ *chunkProgress) (n int, retryable bool, err error) {
		// The pass ends the context of an attempt that is over, and with it the
		// request, unless this is the one whose body is still to be read.
		reqCtx, cancel := context.WithCancel(ctx)
		keep := context.AfterFunc(attemptCtx, cancel)
		resp, err := open(reqCtx, url)

		mu.Lock()
		defer mu.Unlock()
		switch {
		case err != nil:
			cancel()
			errs = append(errs, err)
			return 0, true, err
		case opened != nil || !keep():
			cancel()
			resp.Body.Close()
			return 0, false, context.Canceled // another location was quicker
		}
		resp.Body = &cancelOnClose{resp.Body, cancel}
		opened, from = resp, url
		return 0, false, nil
	}
	// There is no data to hold yet, only the attempts to tell apart.
	_, _, _, err := hedgedChunkPass(ctx, ReachableFirst(urls), make([]byte, 1), &readHedges{}, attempt)

	mu.Lock()
	defer mu.Unlock()
	switch {
	case err == nil && opened != nil:
		return opened, from, nil
	case opened != nil:
		opened.Body.Close() // ctx ended meanwhile
	case len(urls) == 0:
		err = errors.New("no location to read the chunk from")
	}
	if len(errs) == 0 || ctx.Err() != nil {
		errs = append(errs, err)
	}
	return nil, "", errors.Join(errs...)
}

// cancelOnClose ends the context of a request with the body of its response.
type cancelOnClose struct {
	io.ReadCloser
	cancel context.CancelFunc
}

func (b *cancelOnClose) Close() error {
	defer b.cancel()
	return b.ReadCloser.Close()
}
