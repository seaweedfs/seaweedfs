package shell

import (
	"bytes"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweedfs/weed/notification"
	_ "github.com/seaweedfs/seaweedfs/weed/notification/log"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"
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

// refusingQueue does not take the messages of names that end in "refused".
type refusingQueue struct{ notification.MessageQueue }

func (refusingQueue) SendMessage(key string, _ proto.Message) error {
	if strings.HasSuffix(key, "refused") {
		return errors.New("queue unavailable")
	}
	return nil
}

// What the queue did not take is not replicated, so it must not count as notified.
func TestFsMetaNotifyFailsWhenTheQueueRefusesAnEntry(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "notification.toml"), []byte("[notification.log]\nenabled = false\n"), 0644))
	savedDir, savedQueue := util.ConfigurationFileDirectory, notification.Queue
	util.ConfigurationFileDirectory, notification.Queue = util.DirectoryValueType(dir), refusingQueue{}
	t.Cleanup(func() { util.ConfigurationFileDirectory, notification.Queue = savedDir, savedQueue })

	filerServer := newFsDuTestFilerServer()
	filerServer.addFile("/data/refused", 1)
	filerServer.addFile("/data/taken", 1)
	var output bytes.Buffer
	err := (&commandFsMetaNotify{}).Do([]string{"/data"}, newFsDuTestCommandEnv(t, filerServer), &output)
	require.ErrorContains(t, err, "failed to notify 1 entries", output.String())
	require.Contains(t, output.String(), "total notified 0 directories, 1 files")
}
