package command

import (
	"os"
	"path/filepath"
	"testing"
	"time"
)

func TestMiniKeepsAdminAndWorkerFilesInFirstDataFolder(t *testing.T) {
	savedOptions, savedFolders, savedIp, savedBindIp := miniAdminOptions, *miniDataFolders, *miniIp, *miniBindIp
	savedClients, savedClusterCtx := miniClients, MiniClusterCtx
	t.Cleanup(func() {
		miniAdminOptions, *miniDataFolders, *miniIp, *miniBindIp = savedOptions, savedFolders, savedIp, savedBindIp
		miniClients, MiniClusterCtx = savedClients, savedClusterCtx
	})

	first, second := filepath.Join(t.TempDir(), "first"), filepath.Join(t.TempDir(), "second")
	*miniDataFolders, *miniIp, *miniBindIp = first+","+second, "127.0.0.1", "127.0.0.1"
	adminDir, port, grpcPort, noLegacyPort := "", freeTestPort(t), freeTestPort(t), 0
	miniAdminOptions.dataDir = &adminDir
	miniAdminOptions.port, miniAdminOptions.grpcPort, miniAdminOptions.legacyPort = &port, &grpcPort, &noLegacyPort
	miniAdminOptions.workerGrpcBindIp = "127.0.0.1"

	MiniClusterCtx = nil
	resetMiniClients()
	startMiniAdminWithWorker(make(chan struct{}))
	triggerMiniClientsShutdown(20 * time.Second)

	for _, name := range []string{"admin", "worker"} {
		if _, err := os.Stat(filepath.Join(first, name)); err != nil {
			t.Errorf("-dir=%s: %v", *miniDataFolders, err)
		}
	}
	if _, err := os.Stat(first + ","); !os.IsNotExist(err) {
		t.Errorf("-dir=%s made a folder outside the data folders: %s,", *miniDataFolders, first)
	}
}
