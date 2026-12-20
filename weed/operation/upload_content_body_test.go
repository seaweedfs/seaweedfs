package operation

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"runtime"
	"strings"
	"testing"
)

// heapMeasuringClient reads the live heap when a request reaches it, before it
// reads the body, then drains the body and records its length.
type heapMeasuringClient struct {
	heapAtSend    uint64
	contentLength int64
	bodyLength    int64
}

func (c *heapMeasuringClient) Do(req *http.Request) (*http.Response, error) {
	c.heapAtSend = liveHeap()
	c.contentLength = req.ContentLength
	n, err := io.Copy(io.Discard, req.Body)
	if err != nil {
		return nil, err
	}
	c.bodyLength = n
	return &http.Response{
		StatusCode: http.StatusCreated,
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"name":"chunk","size":1}`)),
	}, nil
}

// liveHeap is the heap still reachable after two collections; the second one
// also empties the sync.Pool victim caches a buffer pool keeps.
func liveHeap() uint64 {
	runtime.GC()
	runtime.GC()
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	return m.HeapAlloc
}

// An upload must not hold a second copy of its data while the request is in
// flight. A gateway forwards each chunk to every holder at once, so a copy per
// request doubles what each admitted byte costs and is not counted by any
// upload limit.
func TestUploadSendsDataWithoutCopyingIt(t *testing.T) {
	const size = 16 << 20
	payload := bytes.Repeat([]byte{7}, size)

	for _, tc := range []struct {
		name   string
		buffer *bytes.Buffer
	}{
		{"no buffer given", nil},
		{"caller's buffer", new(bytes.Buffer)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			client := &heapMeasuringClient{}
			before := liveHeap()
			_, err := newUploader(client).UploadData(context.Background(), payload, &UploadOption{
				UploadUrl:     "http://volume/3,01637037d6?type=replicate",
				Filename:      "chunk",
				IsReplication: true,
				MaxAttempts:   1,
				BytesBuffer:   tc.buffer,
			})
			if err != nil {
				t.Fatalf("upload: %v", err)
			}
			if grown := int64(client.heapAtSend) - int64(before); grown > size/8 {
				t.Errorf("heap grew by %d bytes while a %d byte upload was in flight; the data was copied", grown, size)
			}
			if client.bodyLength <= size || client.contentLength != client.bodyLength {
				t.Errorf("sent %d body bytes with Content-Length %d, want the %d data bytes plus framing in both",
					client.bodyLength, client.contentLength, size)
			}
			if tc.buffer != nil && tc.buffer.Cap() > size/8 {
				t.Errorf("the caller's buffer grew to %d bytes; it should hold only the framing", tc.buffer.Cap())
			}
		})
	}
	runtime.KeepAlive(payload)
}
