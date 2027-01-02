package shell

import (
	"context"
	"fmt"
	"io"
	"sync/atomic"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/notification"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandFsMetaNotify{})
}

type commandFsMetaNotify struct {
}

func (c *commandFsMetaNotify) Name() string {
	return "fs.meta.notify"
}

func (c *commandFsMetaNotify) Help() string {
	return `recursively send directory and file meta data to notification message queue

	fs.meta.notify	# send meta data from current directory to notification message queue

	The message queue will use it to trigger replication from this filer.

`
}

func (c *commandFsMetaNotify) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsMetaNotify) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	if handleHelpRequest(c, args, writer) {
		return nil
	}

	path, err := commandEnv.parseUrl(findInputDirectory(args))
	if err != nil {
		return err
	}

	util.LoadConfiguration("notification", true)
	v := util.GetViper()
	notification.LoadConfiguration(v, "notification.")
	if notification.Queue == nil {
		return fmt.Errorf("fs.meta.notify needs a message queue enabled in notification.toml")
	}

	// the callback runs on several directories at once
	var dirCount, fileCount, failedCount atomic.Int64

	err = filer_pb.TraverseBfs(context.Background(), filer_pb.TraverseWorkers, commandEnv, util.FullPath(path), func(parentPath util.FullPath, entry *filer_pb.Entry) error {

		if string(parentPath.Child(entry.Name)) == filer.NotificationWebhooksConfPath {
			return nil
		}
		notifyErr := notification.Queue.SendMessage(
			string(parentPath.Child(entry.Name)),
			&filer_pb.EventNotification{
				NewEntry: entry,
			},
		)

		if notifyErr != nil {
			fmt.Fprintf(writer, "fail to notify new entry event for %s: %v\n", parentPath.Child(entry.Name), notifyErr)
			failedCount.Add(1)
		} else if entry.IsDirectory {
			dirCount.Add(1)
		} else {
			fileCount.Add(1)
		}
		return nil
	})

	if err == nil {
		fmt.Fprintf(writer, "\ntotal notified %d directories, %d files\n", dirCount.Load(), fileCount.Load())
	}
	if n := failedCount.Load(); err == nil && n > 0 {
		err = fmt.Errorf("failed to notify %d entries", n)
	}

	return err

}
