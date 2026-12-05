package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"net/http"
	"strings"
)

// BlobHeaders checks needle existence and logical size without transferring its
// body to the client. The volume server may read small needles internally.
type BlobHeaders interface {
	HeadBlob(context.Context, string) (uint64, error)
}

// HeadBlob resolves every replica with the same fresh-location absence rule as
// Get. A reachable copy is sufficient; only all fresh 404s prove absence.
func (c *SWFS) HeadBlob(ctx context.Context, fid string) (uint64, error) {
	vid, needle, ok := strings.Cut(fid, ",")
	if !ok || vid == "" || needle == "" || strings.ContainsAny(fid, "/\\?#% \r\n") {
		return 0, fmt.Errorf("chunkstore: bad fid %q", fid)
	}
	urls, cached, err := c.lookupVolume(ctx, vid)
	if err != nil {
		return 0, err
	}
	for attempt := 0; ; attempt++ {
		size, absent, readErr := c.headFromAll(ctx, urls, fid)
		if readErr == nil {
			return size, nil
		}
		c.mu.Lock()
		delete(c.vidCache, vid)
		c.mu.Unlock()
		if absent && cached && attempt == 0 {
			urls, _, err = c.lookupVolume(ctx, vid)
			if err != nil {
				return 0, err
			}
			continue
		}
		if absent {
			readErr = &blobNotFoundError{readErr}
		}
		return 0, fmt.Errorf("chunkstore: HEAD %s: %w", fid, readErr)
	}
}

func (c *SWFS) headFromAll(ctx context.Context, urls []string, fid string) (uint64, bool, error) {
	absent := true
	var last error
	for _, host := range urls {
		req, err := http.NewRequestWithContext(ctx, http.MethodHead, "http://"+host+"/"+fid, nil)
		if err != nil {
			return 0, false, err
		}
		resp, err := answer.DoHTTP(c.http, req, answer.Unsent)
		if err == nil {
			closeErr := resp.Body.Close()
			switch {
			case closeErr != nil:
				err = closeErr
			case resp.StatusCode != http.StatusOK:
				err = answer.HTTPStatusFailure(resp.StatusCode, &blobStatusError{code: resp.StatusCode, host: host})
			case resp.ContentLength < 0:
				err = errors.New("chunkstore: needle HEAD has no size")
			default:
				return uint64(resp.ContentLength), false, nil
			}
		}
		last = err
		var se *blobStatusError
		if !errors.As(err, &se) || se.code != http.StatusNotFound {
			absent = false
		}
	}
	if last == nil {
		last = errors.New("chunkstore: needle HEAD has no locations")
		absent = false
	}
	return 0, absent, last
}

var _ BlobHeaders = (*SWFS)(nil)
