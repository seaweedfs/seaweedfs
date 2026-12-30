package shell

import (
	"context"
	"fmt"
	"io"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandFsCat{})
}

type commandFsCat struct {
}

func (c *commandFsCat) Name() string {
	return "fs.cat"
}

func (c *commandFsCat) Help() string {
	return `stream the file content on to the screen

	fs.cat /dir/file_name
`
}

func (c *commandFsCat) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsCat) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	if handleHelpRequest(c, args, writer) {
		return nil
	}

	path, err := commandEnv.parseUrl(findInputDirectory(args))
	if err != nil {
		return err
	}

	if commandEnv.isDirectory(path) {
		return fmt.Errorf("%s is a directory", path)
	}

	dir, name := util.FullPath(path).DirAndName()

	return commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.LookupDirectoryEntryRequest{
			Name:      name,
			Directory: dir,
		}
		respLookupEntry, err := filer_pb.LookupEntry(context.Background(), client, request)
		if err != nil {
			return err
		}

		entry := respLookupEntry.Entry
		size, uncached := catSize(entry)

		// a file of a mounted remote has no chunks until it is cached
		if uncached {
			resp, err := client.CacheRemoteObjectToLocalCluster(context.Background(), &filer_pb.CacheRemoteObjectToLocalClusterRequest{
				Directory: dir,
				Name:      name,
			})
			if err != nil {
				return fmt.Errorf("cache from remote: %w", err)
			}
			// the filer answers with the file it has now, which may be another one
			entry = resp.Entry
			if size, uncached = catSize(entry); uncached {
				return fmt.Errorf("cache from remote: the file changed and is not cached")
			}
		}

		// inline content, with zeros past its end if the file was grown
		if size == int64(len(entry.Content)) || entry.IsInlineFile() {
			return filer.WriteInlineContent(writer, entry.Content, 0, size)
		}

		return filer.StreamContent(commandEnv.MasterClient, writer, entry.GetChunks(), 0, size)

	})

}

// catSize returns how much to read of a file, and whether it has to be cached
// from its remote first.
func catSize(entry *filer_pb.Entry) (size int64, uncached bool) {
	// some writers of inline content leave FileSize at zero
	size = max(int64(filer.FileSize(entry)), int64(len(entry.Content)))
	return size, entry.IsInRemoteOnly() && size > int64(len(entry.Content))
}
