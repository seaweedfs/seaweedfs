package s3api

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3err"
)

// A copy is charged for the chunks it holds in memory, and one that streams them for nothing.
func TestCopyTakesUploadBudgetForItsBuffers(t *testing.T) {
	setSSES3SuperKeyForTest(t, testSuperKey(7))
	object := func(headers func(r *http.Request)) func(f *chunkCopyFixture) error {
		return func(f *chunkCopyFixture) error {
			r := httptest.NewRequest(http.MethodPut, "/b/dst", nil)
			headers(r)
			_, _, err := f.s3a.executeUnifiedCopyStrategy(f.entry, r, "b", "b", "src", "dst")
			return err
		}
	}
	for _, tc := range []struct {
		name     string
		copy     func(f *chunkCopyFixture) error
		min, max int64
	}{
		{"object as stored", object(func(*http.Request) {}), 0, 0},
		{"object, encrypted several chunks at a time", object(func(r *http.Request) { SetupTestSSECHeaders(r, GenerateTestSSECKey(1)) }), 4, 16},
		{"object, encrypted one chunk after the other", object(func(r *http.Request) { r.Header.Set(s3_constants.AmzServerSideEncryption, "AES256") }), 4, 4},
		{"part as stored", func(f *chunkCopyFixture) error {
			_, _, err := f.s3a.copyChunksForRange(t.Context(), f.entry, 0, 15, "/buckets/b/dst")
			return err
		}, 0, 0},
		{"part, encrypted", func(f *chunkCopyFixture) error {
			r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
			if _, _, code := f.s3a.copyObjectPartViaReencryption(r, f.entry, 0, 15, "b", "dst", "u1", 1, &filer_pb.Entry{}); code == s3err.ErrTooManyRequest {
				return errCopyOverUploadBudget
			} else if code != s3err.ErrNone {
				return fmt.Errorf("copy part: %v", code)
			}
			return nil
		}, 16, 16},
	} {
		t.Run(tc.name, func(t *testing.T) {
			f := newChunkCopyFixture(t)
			f.volume.stored[f.srcFids[0]] = []byte("data")
			f.s3a.option.ConcurrentUploadLimit = 32
			f.s3a.option.InflightUploadDataTimeout = time.Millisecond
			f.s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
			f.s3a.cb = &CircuitBreaker{s3a: f.s3a}
			var mu sync.Mutex
			var held []int64
			f.volume.beforeStore = func(string) {
				mu.Lock()
				defer mu.Unlock()
				held = append(held, f.s3a.inFlightDataSize.Load())
			}

			// The uploads in flight leave no room.
			f.s3a.inFlightDataSize.Store(32)
			err := tc.copy(f)
			if tc.max > 0 {
				require.ErrorIs(t, err, errCopyOverUploadBudget)
				assert.Equal(t, s3err.ErrTooManyRequest, f.s3a.mapCopyErrorToS3Error(err))
				assert.Empty(t, held)
			} else {
				require.NoError(t, err)
			}
			assert.EqualValues(t, 32, f.s3a.inFlightDataSize.Load())

			f.s3a.inFlightDataSize.Store(0)
			held = nil
			require.NoError(t, tc.copy(f))
			require.NotEmpty(t, held)
			for _, size := range held {
				assert.GreaterOrEqual(t, size, tc.min)
				assert.LessOrEqual(t, size, tc.max)
			}
			assert.Zero(t, f.s3a.inFlightDataSize.Load())
			assert.Zero(t, f.s3a.inFlightUploads.Load())
		})
	}
}

// One byte of a chunk that the volume server has encrypted takes all of it.
func TestPartCopyIsChargedForWholeEncryptedChunks(t *testing.T) {
	f := newChunkCopyFixture(t)
	f.entry.Chunks[0].CipherKey = []byte("key")
	f.s3a.option.ConcurrentUploadLimit = 32
	f.s3a.option.InflightUploadDataTimeout = time.Millisecond
	f.s3a.inFlightDataLimitCond = sync.NewCond(new(sync.Mutex))
	f.s3a.cb = &CircuitBreaker{s3a: f.s3a}
	f.s3a.inFlightDataSize.Store(30)

	r := httptest.NewRequest(http.MethodPut, "/b/dst?partNumber=1&uploadId=u1", nil)
	_, _, code := f.s3a.copyObjectPartViaReencryption(r, f.entry, 0, 0, "b", "dst", "u1", 1, &filer_pb.Entry{})
	assert.Equal(t, s3err.ErrTooManyRequest, code)
	assert.EqualValues(t, 30, f.s3a.inFlightDataSize.Load())
}
