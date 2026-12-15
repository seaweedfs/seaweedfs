package csi

import (
	"os"
	"path/filepath"
	"testing"
)

// The writers below build a staging root as an earlier plugin left it, with
// its state files inside the volume. Production code never reads them.

func writeTransportFile(stagingPath, transport string) error {
	return os.WriteFile(filepath.Join(stagingPath, transportFile), []byte(transport), 0o600)
}

func writeVolumeFile(stagingPath, volumeID string) error {
	return os.WriteFile(filepath.Join(stagingPath, volumeFile), []byte(volumeID), 0o600)
}

func writeTargetFile(stagingPath, target string) error {
	return os.WriteFile(filepath.Join(stagingPath, targetFile), []byte(target), 0o600)
}

func writeReplicationFactorFile(stagingPath, replicationFactor string) error {
	return os.WriteFile(filepath.Join(stagingPath, replicationFactorFile), []byte(replicationFactor), 0o600)
}

func readLegacyStateFile(stagingPath, name string) string {
	b, err := os.ReadFile(filepath.Join(stagingPath, name))
	if err != nil {
		return ""
	}
	return string(b)
}

// recordStaged gives ns a state directory holding the record this plugin's
// stage of v1 at staging would have written.
func recordStaged(t *testing.T, ns *NodeServer, staging, transport, target, replicationFactor string) {
	t.Helper()
	if ns.state == nil {
		st, err := newNodeStateStore(privateDir(t))
		if err != nil {
			t.Fatal(err)
		}
		ns.state = st
	}
	if err := ns.state.write(nodeRecord{VolumeID: "v1", Transport: transport, Target: target, StagingPath: staging,
		ReplicationFactor: replicationFactor}); err != nil {
		t.Fatal(err)
	}
	// The kernel shows the recorded target mounted at the staging path.
	if mm, ok := ns.mountUtil.(*mockMountUtil); ok {
		if mm.mountedTargets == nil {
			mm.mountedTargets = map[string][2]string{}
		}
		mm.mountedTargets[staging] = [2]string{transport, target}
	}
}
