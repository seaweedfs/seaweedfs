package volume_info

import (
	"os"
	"path/filepath"
	"testing"
)

func writeVif(t *testing.T, content string) string {
	t.Helper()
	fileName := filepath.Join(t.TempDir(), "7.vif")
	if err := os.WriteFile(fileName, []byte(content), 0644); err != nil {
		t.Fatalf("write %s: %v", fileName, err)
	}
	return fileName
}

// A .vif written by a newer version has fields this one does not know. The
// ones it does know still decide how the volume is served: read-only marks,
// where a tiered volume's data is.
func TestMaybeLoadVolumeInfoKeepsKnownFieldsOfANewerVersion(t *testing.T) {
	fileName := writeVif(t, `{
  "files": [{"backendType": "s3", "backendId": "default", "key": "7.dat", "fileSize": "1024"}],
  "version": 3,
  "replication": "001",
  "bytesOffset": 4,
  "datFileSize": "1024",
  "readOnly": true,
  "readOnlyCanDelete": true,
  "aFieldOfALaterVersion": "42",
  "anotherOne": {"nested": [1, 2, 3]}
}`)

	volumeInfo, hasRemoteFile, hasVolumeInfoFile, err := MaybeLoadVolumeInfo(fileName)
	if err != nil {
		t.Fatalf("MaybeLoadVolumeInfo: %v", err)
	}
	if !hasVolumeInfoFile {
		t.Fatal("the .vif was not found")
	}
	if !hasRemoteFile || len(volumeInfo.GetFiles()) != 1 || volumeInfo.GetFiles()[0].GetKey() != "7.dat" {
		t.Errorf("remote file: hasRemoteFile=%v files=%v, want the s3 file", hasRemoteFile, volumeInfo.GetFiles())
	}
	if !volumeInfo.GetReadOnly() || !volumeInfo.GetReadOnlyCanDelete() {
		t.Errorf("read-only marks: readOnly=%v readOnlyCanDelete=%v, want both", volumeInfo.GetReadOnly(), volumeInfo.GetReadOnlyCanDelete())
	}
	if volumeInfo.GetVersion() != 3 || volumeInfo.GetReplication() != "001" || volumeInfo.GetBytesOffset() != 4 || volumeInfo.GetDatFileSize() != 1024 {
		t.Errorf("volume info %v: version, replication, offset size or dat size lost", volumeInfo)
	}
}

// The format before expireAtSec was named so is still read as itself.
func TestMaybeLoadVolumeInfoReadsTheOldFormat(t *testing.T) {
	fileName := writeVif(t, `{"version": 3, "replication": "010", "DestroyTime": "1700000000", "readOnly": true}`)

	volumeInfo, _, _, err := MaybeLoadVolumeInfo(fileName)
	if err != nil {
		t.Fatalf("MaybeLoadVolumeInfo: %v", err)
	}
	if volumeInfo.GetExpireAtSec() != 1700000000 || !volumeInfo.GetReadOnly() || volumeInfo.GetReplication() != "010" {
		t.Errorf("volume info %v, want the old format's destroy time, read-only mark and replication", volumeInfo)
	}
}

func TestMaybeLoadVolumeInfoRejectsWhatIsNotAVolumeInfo(t *testing.T) {
	for _, content := range []string{`{"version": `, `not json`, `{"version": "three"}`} {
		if _, _, _, err := MaybeLoadVolumeInfo(writeVif(t, content)); err == nil {
			t.Errorf("%q was read without an error", content)
		}
	}
}
