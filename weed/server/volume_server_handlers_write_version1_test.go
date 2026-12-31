package weed_server

import (
	"bytes"
	"net/http"
	"net/http/httptest"
	"testing"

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
		{"over the size limit", "", "gzip", gzip(make([]byte, vs.fileSizeLimitBytes+1)), http.StatusBadRequest},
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
		if tc.status != http.StatusCreated {
			continue
		}
		stored := &needle.Needle{Id: types.NeedleId(i + 1), Cookie: 0x1234}
		_, err := vs.store.ReadVolumeNeedle(vid, stored, nil, nil)
		require.NoError(t, err, tc.name)
		require.True(t, bytes.Equal(payload, stored.Data), "%s: read %d bytes", tc.name, len(stored.Data))
	}
}
