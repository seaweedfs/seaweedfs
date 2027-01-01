package operation

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func TestPrepareGzippedInputDoesNotHoldItExpanded(t *testing.T) {
	plain := make([]byte, 64<<20)
	zipped, err := util.GzipData(plain)
	if err != nil {
		t.Fatal(err)
	}
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	prepared, err := prepareUploadData(zipped, &UploadOption{IsInputCompressed: true})
	runtime.ReadMemStats(&after)
	if err != nil {
		t.Fatal(err)
	}
	if allocated := after.TotalAlloc - before.TotalAlloc; allocated > 16<<20 {
		t.Errorf("%d MiB allocated", allocated>>20)
	}
	if prepared.clearSize != len(plain) || prepared.contentCrc32c != needle.ContentCrc32c(plain) || !prepared.gzip || !bytes.Equal(prepared.data, zipped) {
		t.Errorf("prepared %d bytes as %d, checksum %s", len(prepared.data), prepared.clearSize, prepared.contentCrc32c)
	}

	// What is marked as compressed and is not goes out as it is.
	raw := []byte("not gzip")
	prepared, err = prepareUploadData(raw, &UploadOption{IsInputCompressed: true})
	if err != nil || prepared.clearSize != len(raw) || prepared.contentCrc32c != needle.ContentCrc32c(raw) {
		t.Errorf("raw: %+v, %v", prepared, err)
	}
}
