package s3tables

import (
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
)

// TableRegistered finds what GetTable would find before policy is applied.
func TestTableRegistered(t *testing.T) {
	fs := s3tablestest.Start(t)
	dir := GetNamespacePath("hist", "ns")
	fs.Put(dir, "table", map[string][]byte{ExtendedKeyMetadata: []byte("{}")})
	fs.Put(dir, "view", map[string][]byte{ExtendedKeyMetadata: []byte("{}"), ExtendedKeyEntryType: []byte(EntryTypeView)})
	fs.Put(dir, "creating", map[string][]byte{ExtendedKeyMetadata: []byte("{}"), ExtendedKeyDeleting: []byte(createClaim)})
	fs.Put(dir, "plain", nil)

	for name, want := range map[string]bool{"table": true, "view": false, "creating": false, "plain": false, "missing": false} {
		got, err := TableRegistered(t.Context(), fs.Client, "hist", "ns", name)
		if err != nil || got != want {
			t.Errorf("%s: registered=%v err=%v, want %v", name, got, err, want)
		}
	}
	if got, err := TableRegistered(t.Context(), fs.Client, "nobucket", "ns", "table"); err != nil || got {
		t.Errorf("missing bucket: registered=%v err=%v", got, err)
	}
}
