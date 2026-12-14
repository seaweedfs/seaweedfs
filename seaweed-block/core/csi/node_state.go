package csi

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
)

// nodeRecord is what the node knows about a volume it staged. It is kept in
// the node's own state directory, outside every volume, so no node action
// reads a fact from inside a volume's filesystem.
type nodeRecord struct {
	VolumeID          string `json:"volumeID"`
	Transport         string `json:"transport"`
	Target            string `json:"target"`
	StagingPath       string `json:"stagingPath"`
	ReplicationFactor string `json:"replicationFactor"`
}

// recordState is the outcome of reading a record: absent (never written or
// removed), valid, or unknown (present but unreadable or not well formed).
// Callers refuse on unknown.
type recordState int

const (
	recordAbsent recordState = iota
	recordValid
	recordUnknown
)

const nodeRecordTempPrefix = ".tmp-"

// nodeStateStore keeps one record per staged volume under dir/staged. The
// directory is created mode 0700. Writes are atomic and durable: a temp file
// in the same directory is written and synced, renamed over the record, and
// the directory is synced, so a crash leaves the previous record or none.
//
// A record owns its staging path: write refuses a record whose staging path
// another volume's record holds. The check and the write are one critical
// section under mu.
type nodeStateStore struct {
	dir string
	mu  sync.Mutex
	// afterTempWrite, when set, runs after the temp file is written and
	// before the rename; an error stops the write there, as a crash would.
	afterTempWrite func() error
}

func newNodeStateStore(stateDir string) (*nodeStateStore, error) {
	dir := filepath.Join(stateDir, "staged")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("node state dir: %w", err)
	}
	if err := os.Chmod(stateDir, 0o700); err != nil {
		return nil, fmt.Errorf("node state dir: %w", err)
	}
	if err := os.Chmod(dir, 0o700); err != nil {
		return nil, fmt.Errorf("node state dir: %w", err)
	}
	entries, err := os.ReadDir(dir)
	if err != nil {
		return nil, fmt.Errorf("node state dir: %w", err)
	}
	for _, e := range entries {
		if strings.HasPrefix(e.Name(), nodeRecordTempPrefix) {
			_ = os.Remove(filepath.Join(dir, e.Name()))
		}
	}
	return &nodeStateStore{dir: dir}, nil
}

func (st *nodeStateStore) path(volumeID string) string {
	return filepath.Join(st.dir, base64.RawURLEncoding.EncodeToString([]byte(volumeID))+".json")
}

func (st *nodeStateStore) write(rec nodeRecord) error {
	if err := rec.validate(rec.VolumeID); err != nil {
		return err
	}
	data, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	owner, err := st.volumeAtStagingPathLocked(rec.StagingPath)
	if err != nil {
		return err
	}
	if owner != "" && owner != rec.VolumeID {
		return fmt.Errorf("staging path %q is recorded for volume %q", rec.StagingPath, owner)
	}
	tmp, err := os.CreateTemp(st.dir, nodeRecordTempPrefix+"*")
	if err != nil {
		return fmt.Errorf("write node record for %s: %w", rec.VolumeID, err)
	}
	tmpName := tmp.Name()
	if _, err := tmp.Write(data); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("write node record for %s: %w", rec.VolumeID, err)
	}
	if err := tmp.Sync(); err != nil {
		tmp.Close()
		os.Remove(tmpName)
		return fmt.Errorf("sync node record for %s: %w", rec.VolumeID, err)
	}
	if err := tmp.Close(); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("write node record for %s: %w", rec.VolumeID, err)
	}
	if st.afterTempWrite != nil {
		if err := st.afterTempWrite(); err != nil {
			return err
		}
	}
	if err := os.Rename(tmpName, st.path(rec.VolumeID)); err != nil {
		os.Remove(tmpName)
		return fmt.Errorf("write node record for %s: %w", rec.VolumeID, err)
	}
	return st.syncDir()
}

func (st *nodeStateStore) read(volumeID string) (nodeRecord, recordState, error) {
	data, err := os.ReadFile(st.path(volumeID))
	if errors.Is(err, fs.ErrNotExist) {
		return nodeRecord{}, recordAbsent, nil
	}
	if err != nil {
		return nodeRecord{}, recordUnknown, fmt.Errorf("read node record for %s: %w", volumeID, err)
	}
	var rec nodeRecord
	if err := json.Unmarshal(data, &rec); err != nil {
		return nodeRecord{}, recordUnknown, fmt.Errorf("read node record for %s: %w", volumeID, err)
	}
	if err := rec.validate(volumeID); err != nil {
		return nodeRecord{}, recordUnknown, err
	}
	return rec, recordValid, nil
}

// volumeAtStagingPath returns the volume whose record names stagingPath, or
// "" when none does. A record that cannot be read is an error: it may name
// the path.
func (st *nodeStateStore) volumeAtStagingPath(stagingPath string) (string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.volumeAtStagingPathLocked(stagingPath)
}

func (st *nodeStateStore) volumeAtStagingPathLocked(stagingPath string) (string, error) {
	entries, err := os.ReadDir(st.dir)
	if err != nil {
		return "", fmt.Errorf("node state dir: %w", err)
	}
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, nodeRecordTempPrefix) || !strings.HasSuffix(name, ".json") {
			continue
		}
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(name, ".json"))
		if err != nil {
			return "", fmt.Errorf("node state dir holds %q", name)
		}
		rec, state, err := st.read(string(raw))
		if state != recordValid {
			return "", fmt.Errorf("node record %q: %v", name, err)
		}
		if rec.StagingPath == stagingPath {
			return rec.VolumeID, nil
		}
	}
	return "", nil
}

func (st *nodeStateStore) remove(volumeID string) error {
	st.mu.Lock()
	defer st.mu.Unlock()
	if err := os.Remove(st.path(volumeID)); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("remove node record for %s: %w", volumeID, err)
	}
	return st.syncDir()
}

func (st *nodeStateStore) syncDir() error {
	if runtime.GOOS == "windows" {
		return nil // directories cannot be opened for sync there
	}
	d, err := os.Open(st.dir)
	if err != nil {
		return fmt.Errorf("sync node state dir: %w", err)
	}
	defer d.Close()
	if err := d.Sync(); err != nil {
		return fmt.Errorf("sync node state dir: %w", err)
	}
	return nil
}

func (rec nodeRecord) validate(volumeID string) error {
	switch {
	case rec.VolumeID == "" || rec.VolumeID != volumeID:
		return fmt.Errorf("node record for %s names volume %q", volumeID, rec.VolumeID)
	case rec.Transport != transportISCSI && rec.Transport != transportNVMe:
		return fmt.Errorf("node record for %s has transport %q", volumeID, rec.Transport)
	case rec.Target == "" || (rec.Transport == transportNVMe) != strings.HasPrefix(rec.Target, "nqn."):
		return fmt.Errorf("node record for %s has target %q for transport %s", volumeID, rec.Target, rec.Transport)
	case rec.StagingPath == "":
		return fmt.Errorf("node record for %s has no staging path", volumeID)
	}
	return nil
}
