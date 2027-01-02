package csi

import (
	"context"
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

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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
// the directory is synced. A write stopped before the rename leaves the
// previous record or none; after it, the new record, which may not be durable
// until the directory sync succeeds. No partial record is ever visible.
//
// A staging path is held by at most one record: write refuses a record for a
// path that a record with a different volume id holds. The check and the
// write are one critical section under mu.
type nodeStateStore struct {
	dir string
	mu  sync.Mutex
	// afterTempWrite, when set, runs after the temp file is written and
	// before the rename; an error stops the write there, as a crash would.
	afterTempWrite func() error
}

func newNodeStateStore(stateDir string) (*nodeStateStore, error) {
	stateDir = filepath.Clean(stateDir)
	root := filepath.Dir(stateDir)
	dir := filepath.Join(stateDir, "staged")
	// The state directory's parent is the provisioned root and must exist;
	// the store creates only the state directory and staged under it.
	if fi, err := os.Stat(root); err != nil || !fi.IsDir() {
		return nil, fmt.Errorf("node state dir: the parent %q of the state directory must be an existing directory", root)
	}
	for _, d := range []string{stateDir, dir} {
		if err := os.Mkdir(d, 0o700); err != nil && !errors.Is(err, fs.ErrExist) {
			return nil, fmt.Errorf("node state dir: %w", err)
		}
	}
	// The root and its ancestors are not checked: they must be writable only
	// by root, or the state directory could be swapped between these checks
	// and its use.
	// An existing directory is accepted only as this plugin's private one: a
	// state directory that others may write, or a staged directory with any
	// group or other bit, is refused; a state directory that others may only
	// read (a hostPath the kubelet created 0755) is tightened below.
	if err := checkPrivateDir(stateDir, 0o022); err != nil {
		return nil, fmt.Errorf("node state dir: %w; it must be a private directory of this plugin", err)
	}
	if err := checkPrivateDir(dir, 0o077); err != nil {
		return nil, fmt.Errorf("node state dir: %w; it must be a private directory of this plugin", err)
	}
	// A directory's entry is durable only once its parent is synced. Every
	// open syncs the chain from the root down, so an earlier open that
	// stopped before these syncs is completed here.
	for _, d := range []string{root, stateDir} {
		if err := syncDirPath(d); err != nil {
			return nil, fmt.Errorf("node state dir: %w", err)
		}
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
	if rec.StagingPath != "" {
		rec.StagingPath = filepath.Clean(rec.StagingPath)
	}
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
	owner := ""
	for _, e := range entries {
		name := e.Name()
		if strings.HasPrefix(name, nodeRecordTempPrefix) || !strings.HasSuffix(name, ".json") {
			continue
		}
		raw, err := base64.RawURLEncoding.DecodeString(strings.TrimSuffix(name, ".json"))
		if err != nil {
			return "", fmt.Errorf("node state dir holds %s, which is not a record name", filepath.Join(st.dir, name))
		}
		rec, state, err := st.read(string(raw))
		if state != recordValid {
			return "", fmt.Errorf("node record %s (volume %q) cannot be used: %v", filepath.Join(st.dir, name), string(raw), err)
		}
		if owner == "" && sameStagingPath(rec.StagingPath, stagingPath) {
			owner = rec.VolumeID
		}
	}
	return owner, nil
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
	return syncDirPath(st.dir)
}

// syncDirPath makes the entries of dir durable. A variable so tests can fail
// it or observe which directories are synced.
var syncDirPath = func(dir string) error {
	if runtime.GOOS == "windows" {
		return nil // directories cannot be opened for sync there
	}
	d, err := os.Open(dir)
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

// legacyStateFiles are the names an earlier plugin wrote into the staging
// root. Nothing reads them; adoption removes them.
var legacyStateFiles = []string{transportFile, volumeFile, targetFile, replicationFactorFile}

// record returns the node's record of volumeID. With no state directory
// configured every record is absent.
func (s *NodeServer) record(volumeID string) (nodeRecord, recordState, error) {
	if s.stateErr != nil {
		return nodeRecord{}, recordUnknown, s.stateErr
	}
	if s.state == nil {
		return nodeRecord{}, recordAbsent, nil
	}
	return s.state.read(volumeID)
}

// refuseOwnRecord refuses an operation whose volume's own record cannot be
// used, naming the record's file so it can be cleared.
func (s *NodeServer) refuseOwnRecord(volumeID string, err error) error {
	if s.state != nil {
		err = fmt.Errorf("%s: %w", s.state.path(volumeID), err)
	}
	return refuseRecord(volumeID, err)
}

func refuseRecord(volumeID string, err error) error {
	return status.Errorf(codes.FailedPrecondition,
		"volume %s: the node's record of it cannot be used (%v); nothing was changed", volumeID, err)
}

// saveRecord writes rec when a state directory is configured.
func (s *NodeServer) saveRecord(rec nodeRecord) error {
	if s.stateErr != nil {
		return s.stateErr
	}
	if s.state == nil {
		return nil
	}
	return s.state.write(rec)
}

// derivedTarget is the IQN or NQN the node derives from the volume id, the
// master's name for it (lifecycle.TargetName: the prefix and the raw id, so
// distinct ids have distinct names); "" when no prefix is configured for the
// transport or the master would not accept the id.
func (s *NodeServer) derivedTarget(transport, volumeID string) string {
	if !lifecycle.ValidVolumeID(volumeID) {
		return ""
	}
	switch {
	case transport == transportISCSI && s.iqnPrefix != "":
		return lifecycle.TargetName(s.iqnPrefix, volumeID)
	case transport == transportNVMe && s.nqnPrefix != "":
		return lifecycle.TargetName(s.nqnPrefix, volumeID)
	}
	return ""
}

// commitStageRecord writes the record of a volume this stage just mounted.
// If it cannot be written, the stage undoes its own mount; the returned
// keepPaths is true when that unmount failed, and then no session or path
// may be dropped either: the mount still uses them.
func (s *NodeServer) commitStageRecord(ctx context.Context, rec nodeRecord) (keepPaths bool, err error) {
	writeErr := s.saveRecord(rec)
	if writeErr == nil {
		return false, nil
	}
	if unmountErr := s.mountUtil.Unmount(ctx, rec.StagingPath); unmountErr != nil {
		return true, status.Errorf(codes.Internal,
			"volume %s: record the stage: %v; the staging mount at %q could not be undone (%v) and is kept with its paths",
			rec.VolumeID, writeErr, rec.StagingPath, unmountErr)
	}
	return false, status.Errorf(codes.Internal, "volume %s: record the stage: %v", rec.VolumeID, writeErr)
}

// mountedIdentity proves that the mounted stagingPath is volumeID's staging,
// from the node's own facts only: its retained state (set by a stage in this
// process), else its record, checked against the device the kernel shows
// mounted there. A
// mounted staging with neither is adopted only when the kernel shows the
// device mounted there is the volume's derived target over the requested
// transport; the record is then written from the request and the earlier
// plugin's state files are removed. It returns the volume's transport and
// target. The caller holds the volume's operation lock.
func (s *NodeServer) mountedIdentity(ctx context.Context, volumeID, stagingPath string, volumeContext, publishContext map[string]string) (string, string, error) {
	if other := s.stagedByAnother(volumeID, stagingPath); other != "" {
		return "", "", status.Errorf(codes.FailedPrecondition, "staging path %q belongs to volume %q", stagingPath, other)
	}
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info != nil && info.stagingPath == stagingPath {
		target := info.iqn
		if info.transport == transportNVMe {
			target = info.nqn
		}
		return info.transport, target, nil
	}
	rec, state, err := s.record(volumeID)
	switch state {
	case recordUnknown:
		return "", "", s.refuseOwnRecord(volumeID, err)
	case recordValid:
		if !sameStagingPath(rec.StagingPath, stagingPath) {
			return "", "", status.Errorf(codes.FailedPrecondition, "volume %s is recorded at staging path %q, not %q", volumeID, rec.StagingPath, stagingPath)
		}
		// A record proves a past stage, not what is mounted now.
		transport, target, err := s.mountUtil.MountedTarget(ctx, stagingPath)
		if err != nil {
			return "", "", status.Errorf(codes.FailedPrecondition,
				"staging path %q: cannot prove the mounted device is volume %s's recorded target (%v); nothing was changed; unstage and restage the volume",
				stagingPath, volumeID, err)
		}
		if transport != rec.Transport || target != rec.Target {
			return "", "", status.Errorf(codes.FailedPrecondition,
				"staging path %q holds %s target %q, not volume %s's recorded %s target %q; nothing was changed; unstage and restage the volume",
				stagingPath, transport, target, volumeID, rec.Transport, rec.Target)
		}
		// A stage whose directory sync failed leaves its record visible but
		// not durable; settle it before relying on it.
		if err := s.state.syncDir(); err != nil {
			return "", "", status.Errorf(codes.Internal,
				"volume %s: its record is not yet durable (%v); nothing was changed", volumeID, err)
		}
		return rec.Transport, rec.Target, nil
	}
	if s.state != nil {
		owner, err := s.state.volumeAtStagingPath(stagingPath)
		if err != nil {
			return "", "", refuseRecord(volumeID, err)
		}
		if owner != "" {
			return "", "", status.Errorf(codes.FailedPrecondition, "staging path %q belongs to volume %q", stagingPath, owner)
		}
	}
	transport, target, err := s.mountUtil.MountedTarget(ctx, stagingPath)
	if err != nil {
		return "", "", status.Errorf(codes.FailedPrecondition,
			"staging path %q: cannot prove the mounted device belongs to volume %s (%v); nothing was changed; stop the workload, unstage and restage the volume",
			stagingPath, volumeID, err)
	}
	want := s.derivedTarget(transport, volumeID)
	requested := namedTransport(publishContext, volumeContext)
	if want == "" || target != want || (requested != "" && requested != transport) {
		return "", "", status.Errorf(codes.FailedPrecondition,
			"staging path %q holds %s target %q, not volume %s's; nothing was changed; stop the workload, unstage and restage the volume",
			stagingPath, transport, target, volumeID)
	}
	if err := s.saveRecord(nodeRecord{VolumeID: volumeID, Transport: transport, Target: target, StagingPath: stagingPath,
		ReplicationFactor: strings.TrimSpace(volumeContext["replicationFactor"])}); err != nil {
		return "", "", status.Errorf(codes.Internal, "volume %s: record the adopted staging: %v", volumeID, err)
	}
	if s.state != nil {
		for _, name := range legacyStateFiles {
			if err := os.Remove(filepath.Join(stagingPath, name)); err != nil && !errors.Is(err, fs.ErrNotExist) {
				s.logger.Printf("volume %s: remove %s from the staging root: %v", volumeID, name, err)
			}
		}
	}
	s.logger.Printf("volume %s: adopted the staging at %s (%s %s)", volumeID, stagingPath, transport, target)
	return transport, target, nil
}

// stagedByAnother is the volume other than volumeID that the node's own facts
// place at stagingPath, or "": one that this process staged, or one with a
// record, which is all that an adopted mount or an earlier process leaves.
func (s *NodeServer) stagedByAnother(volumeID, stagingPath string) string {
	s.stagedMu.Lock()
	for other, info := range s.staged {
		if other != volumeID && info != nil && sameStagingPath(info.stagingPath, stagingPath) {
			s.stagedMu.Unlock()
			return other
		}
	}
	s.stagedMu.Unlock()
	if s.state != nil {
		// A record that cannot be read names no volume.
		if owner, err := s.state.volumeAtStagingPath(stagingPath); err == nil && owner != volumeID {
			return owner
		}
	}
	return ""
}

// recordedAt reports whether the node's own facts place volumeID at
// stagingPath.
func (s *NodeServer) recordedAt(volumeID, stagingPath string) bool {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info != nil && info.stagingPath == stagingPath {
		return true
	}
	rec, state, _ := s.record(volumeID)
	return state == recordValid && sameStagingPath(rec.StagingPath, stagingPath)
}

// knownTarget is the IQN or NQN the node's own facts give for volumeID at
// stagingPath, or "" when they give none.
func (s *NodeServer) knownTarget(volumeID, stagingPath string) string {
	s.stagedMu.Lock()
	info := s.staged[volumeID]
	s.stagedMu.Unlock()
	if info != nil && info.stagingPath == stagingPath {
		if info.transport == transportNVMe {
			return info.nqn
		}
		return info.iqn
	}
	if rec, state, _ := s.record(volumeID); state == recordValid && sameStagingPath(rec.StagingPath, stagingPath) {
		return rec.Target
	}
	return ""
}

// namedTransport is the transport the request names, or "" when it names
// none (transportFromContext defaults to iSCSI instead).
func namedTransport(contexts ...map[string]string) string {
	for _, ctx := range contexts {
		switch ctx["protocol"] {
		case transportNVMe, transportISCSI:
			return ctx["protocol"]
		}
	}
	for _, ctx := range contexts {
		if ctx["nqn"] != "" {
			return transportNVMe
		}
		if ctx["iqn"] != "" {
			return transportISCSI
		}
	}
	return ""
}

// StateError is why the node state directory could not be used, or nil.
// While it is set every node operation that needs a record refuses.
func (s *NodeServer) StateError() error {
	return s.stateErr
}

// sameStagingPath compares two staging paths as cleaned paths.
func sameStagingPath(a, b string) bool {
	return filepath.Clean(a) == filepath.Clean(b)
}
