package shell

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/notification"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/log"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// The notification.toml of weed scaffold enables no queue. The command used to
// crash the shell with it.
func TestFsMetaNotifyFailsWithoutAnEnabledQueue(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "notification.toml"), []byte("[notification.log]\nenabled = false\n"), 0644))
	savedDir, savedQueue := util.ConfigurationFileDirectory, notification.Queue
	util.ConfigurationFileDirectory, notification.Queue = util.DirectoryValueType(dir), nil
	t.Cleanup(func() { util.ConfigurationFileDirectory, notification.Queue = savedDir, savedQueue })

	filerServer := newFsDuTestFilerServer()
	filerServer.addFile("/data/f", 1)
	err := (&commandFsMetaNotify{}).Do([]string{"/data"}, newFsDuTestCommandEnv(t, filerServer), io.Discard)
	require.ErrorContains(t, err, "notification.toml")
}
