package weed_server

import (
	"bytes"
	"image"
	"image/jpeg"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/images"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

func TestVersion1VolumeStoresUncompressedBytes(t *testing.T) {
	const vid = needle.VolumeId(849300401)
	vs := newIntakeTestVolumeServer(t, vid+1)
	require.NoError(t, vs.store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version1, 0, types.HardDriveType, 0))

	gzip := func(data []byte) []byte {
		gzipped, err := util.GzipData(data)
		require.NoError(t, err)
		return gzipped
	}
	oversized := gzip(make([]byte, 4*vs.fileSizeLimitBytes))
	payload := bytes.Repeat([]byte("compressible version 1 text "), 64)
	for i, tc := range []struct {
		name, query, encoding string
		body                  []byte
		status                int
	}{
		{"plain", "", "", payload, http.StatusCreated},
		{"gzipped", "", "gzip", gzip(payload), http.StatusCreated},
		{"gzipped replica", "?type=replicate", "gzip", gzip(payload), http.StatusCreated},
		{"not gzip data", "", "gzip", payload, http.StatusBadRequest},
		{"over the size limit", "", "gzip", oversized, http.StatusBadRequest},
		{"over the size limit without a trailer", "", "gzip", oversized[:len(oversized)-8], http.StatusBadRequest},
	} {
		fid := needle.NewFileId(vid, uint64(i+1), 0x1234)
		r := httptest.NewRequest(http.MethodPost, "/"+fid.String()+tc.query, bytes.NewReader(tc.body))
		r.Header.Set("Content-Type", "text/plain")
		if tc.encoding != "" {
			r.Header.Set("Content-Encoding", tc.encoding)
		}
		w := httptest.NewRecorder()
		vs.PostHandler(w, r)
		require.Equal(t, tc.status, w.Code, "%s: %s", tc.name, w.Body)
		if strings.HasPrefix(tc.name, "over the size limit") {
			require.Contains(t, w.Body.String(), "file over the limited", tc.name)
		}
		if tc.status != http.StatusCreated {
			continue
		}
		stored := &needle.Needle{Id: types.NeedleId(i + 1), Cookie: 0x1234}
		_, err := vs.store.ReadVolumeNeedle(vid, stored, nil, nil)
		require.NoError(t, err, tc.name)
		require.True(t, bytes.Equal(payload, stored.Data), "%s: read %d bytes", tc.name, len(stored.Data))
	}
}

func TestVersion1VolumeFixesTheOrientationOfAGzippedJpeg(t *testing.T) {
	const vid = needle.VolumeId(849300403)
	vs := newIntakeTestVolumeServer(t, vid+1)
	vs.FixJpgOrientation = true
	require.NoError(t, vs.store.AddVolume(vid, "", storage.NeedleMapInMemory, "000", "", 0, needle.Version1, 0, types.HardDriveType, 0))

	var encoded bytes.Buffer
	require.NoError(t, jpeg.Encode(&encoded, image.NewRGBA(image.Rect(0, 0, 3, 2)), nil))
	exif := []byte("Exif\x00\x00MM\x00\x2a\x00\x00\x00\x08\x00\x01\x01\x12\x00\x03\x00\x00\x00\x01\x00\x03\x00\x00\x00\x00\x00\x00")
	tagged := append([]byte{0xFF, 0xD8, 0xFF, 0xE1, 0, byte(len(exif) + 2)}, exif...)
	tagged = append(tagged, encoded.Bytes()[2:]...)
	gzipped, err := util.GzipData(tagged)
	require.NoError(t, err)

	r := httptest.NewRequest(http.MethodPost, "/"+needle.NewFileId(vid, 1, 0x1234).String(), bytes.NewReader(gzipped))
	r.Header.Set("Content-Type", "image/jpeg")
	r.Header.Set("Content-Encoding", "gzip")
	w := httptest.NewRecorder()
	vs.PostHandler(w, r)
	require.Equal(t, http.StatusCreated, w.Code, w.Body)

	stored := &needle.Needle{Id: 1, Cookie: 0x1234}
	_, err = vs.store.ReadVolumeNeedle(vid, stored, nil, nil)
	require.NoError(t, err)
	require.False(t, bytes.Equal(tagged, stored.Data))
	oriented, err := images.FixJpgOrientation(t.Context(), tagged)
	require.NoError(t, err)
	require.True(t, bytes.Equal(oriented, stored.Data))
}
