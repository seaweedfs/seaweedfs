package weed_server

import (
	"bytes"
	"fmt"
	"io"
	"mime"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/master_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/volume_server_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/volume_info"
)

// onRead is an empty body that runs a function when it is read.
type onRead func()

func (f onRead) Read([]byte) (int, error) {
	f()
	return 0, io.EOF
}

// encodeVolume puts the shards of a volume beside it.
func encodeVolume(t *testing.T, vs *VolumeServer, vid needle.VolumeId) {
	t.Helper()
	base := vs.store.GetVolume(vid).DataFileName()
	dat, err := os.Stat(base + ".dat")
	require.NoError(t, err)
	ecCtx := erasure_coding.BackgroundECContext()
	_, err = erasure_coding.WriteEcFiles(base, ecCtx)
	require.NoError(t, err)
	require.NoError(t, erasure_coding.WriteSortedFileFromIdx(base, ".ecx"))
	require.NoError(t, volume_info.SaveVolumeInfo(base+".vif", &volume_server_pb.VolumeInfo{
		Version:     uint32(needle.GetCurrentVersion()),
		DatFileSize: dat.Size(),
		EcShardConfig: &volume_server_pb.EcShardConfig{
			DataShards:   erasure_coding.DataShardsCount,
			ParityShards: erasure_coding.ParityShardsCount,
			BlockSize:    ecCtx.BlockSize,
		},
	}))
	for shard := range erasure_coding.ShardId(erasure_coding.TotalShardsCount) {
		require.NoError(t, vs.store.MountEcShards("", vid, shard, ""))
	}
}

// A volume can be deleted after a read has found it, as ec.encode does once the
// shards are in place. The file is then in the shards, or on another server.
func TestReadGoesOnWhenItsVolumeLeaves(t *testing.T) {
	const vid = needle.VolumeId(1)
	for _, encoded := range []bool{true, false} {
		for _, method := range []string{http.MethodGet, http.MethodHead} {
			name := method + " from another server"
			if encoded {
				name = method + " from the shards"
			}
			t.Run(name, func(t *testing.T) {
				vs := newDownloadLimitedServer(t)
				vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
				vs.ReadMode = "proxy"
				vs.grpcDialOption = grpc.WithTransportCredentials(insecure.NewCredentials())
				other := newProxyTestHTTPServer(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					w.Header().Set("Content-Length", "4")
					io.WriteString(w, "data")
				}))
				operation.InvalidateVolumeIdLocationCache(vid.String())
				t.Cleanup(func() { operation.InvalidateVolumeIdLocationCache(vid.String()) })
				vs.setCurrentMaster(newProxyTestMaster(t, []*master_pb.Location{{Url: strings.TrimPrefix(other.URL, "http://")}}, nil))

				if encoded {
					encodeVolume(t, vs, vid)
				}

				// The handler parses a form after it has found the volume.
				r := httptest.NewRequest(method, "/1,0123456789abcdef", onRead(func() {
					if vs.store.HasVolume(vid) {
						require.NoError(t, vs.store.DeleteVolume(vid, false, false, false))
					}
				}))
				r.Header.Set("Content-Type", "multipart/form-data; boundary=x")
				w := httptest.NewRecorder()
				vs.GetOrHeadHandler(w, r)

				require.False(t, vs.store.HasVolume(vid), "the volume was not deleted during the read")
				require.Equal(t, http.StatusOK, w.Code, w.Body.String())
				require.Equal(t, "4", w.Header().Get("Content-Length"))
				if method == http.MethodGet {
					require.Equal(t, "data", w.Body.String())
				}
				require.EqualValues(t, 2, vs.inFlightDownloadDataSize, "bytes still counted after the read")
			})
		}
	}
}

// A file that is not in a volume that stays is still a plain 404.
func TestReadOfAMissingFileIsNotRepeated(t *testing.T) {
	vs := newDownloadLimitedServer(t)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	w := httptest.NewRecorder()
	vs.GetOrHeadHandler(w, httptest.NewRequest(http.MethodGet, "/1,0923456789abcdef", nil))
	require.Equal(t, http.StatusNotFound, w.Code)
	require.Empty(t, w.Header().Get(respVolumeNotLocal))
}

// hookedResponse runs a function at the first use of its headers or the first
// write of its body.
type hookedResponse struct {
	*httptest.ResponseRecorder
	onHeader, onWrite func()
}

func (w *hookedResponse) Header() http.Header {
	w.onHeader()
	return w.ResponseRecorder.Header()
}

func (w *hookedResponse) Write(p []byte) (int, error) {
	n, err := w.ResponseRecorder.Write(p)
	w.onWrite()
	return n, err
}

// A file over 1 MiB is sent after its metadata was read. The rest of it comes
// from the shards when the volume is deleted by then.
func TestLargeReadGoesOnWhenItsVolumeIsEncoded(t *testing.T) {
	const vid = needle.VolumeId(1)
	data := make([]byte, 3<<20+77)
	for i := range data {
		data[i] = byte(i * 7 / 5)
	}
	nothing := func() {}
	for _, tc := range []struct {
		name, byteRange string
		midway          bool
		oldChecksum     bool
	}{
		{"before the first byte", "", false, false},
		{"midway", "", true, false},
		{"midway, checksum from before 3.09", "", true, true},
		{"range, before the first byte", "bytes=100-2000099", false, false},
		{"range, midway", "bytes=100-2000099", true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			vs := newDownloadLimitedServer(t)
			vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
			vs.hasSlowRead, vs.readBufferSizeMB = true, 1
			n := &needle.Needle{Id: 0x77, Cookie: 0x89abcdef, Data: data, LastModified: 1}
			n.SetHasLastModifiedDate()
			n.Checksum = needle.NewCRC(data)
			if tc.oldChecksum {
				n.Checksum = needle.CRC(n.Checksum.Value())
			}
			_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
			require.NoError(t, err)
			encodeVolume(t, vs, vid)

			deleted := false
			deleteVolume := func() {
				if !deleted {
					deleted = true
					require.NoError(t, vs.store.DeleteVolume(vid, false, false, false))
				}
			}
			w := &hookedResponse{httptest.NewRecorder(), deleteVolume, nothing}
			if tc.midway {
				w.onHeader, w.onWrite = nothing, deleteVolume
			}
			r := httptest.NewRequest(http.MethodGet, "/1,7789abcdef", nil)
			want, code := data, http.StatusOK
			if tc.byteRange != "" {
				r.Header.Set("Range", tc.byteRange)
				want, code = data[100:2000100], http.StatusPartialContent
			}
			vs.GetOrHeadHandler(w, r)
			require.True(t, deleted)
			require.Equal(t, code, w.Code)
			require.Equal(t, strconv.Itoa(len(want)), w.ResponseRecorder.Header().Get("Content-Length"))
			require.True(t, bytes.Equal(want, w.Body.Bytes()), "%d bytes of %d, or other ones", w.Body.Len(), len(want))
		})
	}
}

// The bytes sent before the volume was deleted are not checked yet. When they
// were damaged, the rest from the shards must not make the download complete.
func TestLargeReadOfDamagedDataDoesNotGoOnFromTheShards(t *testing.T) {
	const vid = needle.VolumeId(1)
	data := make([]byte, 3<<20+77)
	for i := range data {
		data[i] = byte(i * 7 / 5)
	}
	vs := newDownloadLimitedServer(t)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	vs.hasSlowRead, vs.readBufferSizeMB = true, 1
	n := &needle.Needle{Id: 0x77, Cookie: 0x89abcdef, Data: data, LastModified: 1}
	n.SetHasLastModifiedDate()
	n.Checksum = needle.NewCRC(data)
	_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)
	encodeVolume(t, vs, vid)

	datPath := vs.store.GetVolume(vid).DataFileName() + ".dat"
	dat, err := os.ReadFile(datPath)
	require.NoError(t, err)
	at := bytes.Index(dat, data[:1000])
	require.Positive(t, at)
	f, err := os.OpenFile(datPath, os.O_WRONLY, 0)
	require.NoError(t, err)
	_, err = f.WriteAt([]byte{data[500] ^ 0xff}, int64(at+500))
	require.NoError(t, err)
	require.NoError(t, f.Close())

	w := &hookedResponse{httptest.NewRecorder(), func() {}, func() {
		if vs.store.HasVolume(vid) {
			require.NoError(t, vs.store.DeleteVolume(vid, false, false, false))
		}
	}}
	require.PanicsWithValue(t, http.ErrAbortHandler, func() {
		vs.GetOrHeadHandler(w, httptest.NewRequest(http.MethodGet, "/1,7789abcdef", nil))
	})
	require.False(t, vs.store.HasVolume(vid))
	require.NotEmpty(t, w.Body.Bytes(), "nothing was sent before the volume was deleted")
	require.Less(t, w.Body.Len(), len(data), "a damaged download was completed")
}

// The ranges of one request share what was read from the shards.
func TestRangesOfALargeReadShareTheEncodedNeedle(t *testing.T) {
	const vid = needle.VolumeId(1)
	data := make([]byte, 3<<20+77)
	for i := range data {
		data[i] = byte(i * 7 / 5)
	}
	vs := newDownloadLimitedServer(t)
	vs.guard = security.NewGuard(nil, "", 0, "", 0, "", "")
	vs.hasSlowRead, vs.readBufferSizeMB = true, 1
	n := &needle.Needle{Id: 0x77, Cookie: 0x89abcdef, Data: data, LastModified: 1}
	n.SetHasLastModifiedDate()
	n.Checksum = needle.NewCRC(data)
	_, err := vs.store.WriteVolumeNeedle(vid, n, true, false)
	require.NoError(t, err)
	encodeVolume(t, vs, vid)

	const ranges = 50
	var header []string
	for i := range ranges {
		header = append(header, fmt.Sprintf("%d-%d", i*60000, i*60000+99))
	}
	r := httptest.NewRequest(http.MethodGet, "/1,7789abcdef", nil)
	r.Header.Set("Range", "bytes="+strings.Join(header, ","))
	w := &hookedResponse{httptest.NewRecorder(), func() {
		if vs.store.HasVolume(vid) {
			require.NoError(t, vs.store.DeleteVolume(vid, false, false, false))
		}
	}, func() {}}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	vs.GetOrHeadHandler(w, r)
	runtime.ReadMemStats(&after)

	require.Equal(t, http.StatusPartialContent, w.Code)
	_, params, err := mime.ParseMediaType(w.ResponseRecorder.Header().Get("Content-Type"))
	require.NoError(t, err)
	parts := multipart.NewReader(w.Body, params["boundary"])
	for i := range ranges {
		part, err := parts.NextPart()
		require.NoError(t, err)
		got, err := io.ReadAll(part)
		require.NoError(t, err)
		require.True(t, bytes.Equal(data[i*60000:i*60000+100], got), "range %d", i)
	}
	require.Less(t, after.TotalAlloc-before.TotalAlloc, uint64(ranges*len(data)/2), "the needle was read again for each range")
}
