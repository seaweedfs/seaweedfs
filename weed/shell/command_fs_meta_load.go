package shell

import (
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/remote_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/protobuf/proto"
)

func init() {
	Commands = append(Commands, &commandFsMetaLoad{})
}

type commandFsMetaLoad struct {
	dirPrefix *string
}

func (c *commandFsMetaLoad) Name() string {
	return "fs.meta.load"
}

func (c *commandFsMetaLoad) Help() string {
	return `load saved filer meta data to restore the directory and file structure

	fs.meta.load <filer_host>-<port>-<time>.meta
	fs.meta.load -v=false <filer_host>-<port>-<time>.meta // skip printing out the verbose output
 	fs.meta.load -concurrency=32 <filer_host>-<port>-<time>.meta // how many entries are loaded at the same time, 10 by default
	fs.meta.load -dirPrefix=/buckets/important <filer_host>.meta // load any dirs with prefix "important"
	fs.meta.load -remoteOnly <filer_host>.meta // files a remote mounted on this filer holds in full are loaded without their chunks, and the filer keeps its own /etc/remote

	Use -remoteOnly to load into another cluster than the one the file was saved from. The chunks it names are the old
	cluster's: here they are missing, or another file's under the same volume and key, which remote.uncache, an
	overwrite or a delete of the entry would then delete. A file this filer already holds with chunks is kept as it is.

`
}

func (c *commandFsMetaLoad) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsMetaLoad) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {
	if handleHelpRequest(c, args, writer) {
		return nil
	}

	metaLoadCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	c.dirPrefix = metaLoadCommand.String("dirPrefix", "", "load entries only with directories matching prefix")
	concurrency := metaLoadCommand.Int("concurrency", DefaultMaxParallelization, "number of parallel meta load to filer")
	verbose := metaLoadCommand.Bool("v", true, "verbose mode")
	remoteOnly := metaLoadCommand.Bool("remoteOnly", false, "load files that a remote mount holds in full without their local chunks")
	if err = metaLoadCommand.Parse(args); err != nil {
		return err
	}
	if metaLoadCommand.NArg() == 0 {
		return fmt.Errorf("missing a metadata file")
	}
	fileName := util.ResolvePath(metaLoadCommand.Arg(metaLoadCommand.NArg() - 1))

	var mounts *remote_pb.RemoteStorageMapping
	if *remoteOnly {
		if mounts, err = filer.ReadMountMappings(commandEnv.option.GrpcDialOption, commandEnv.FilerAddress(), commandEnv.option.FilerTokenSource); err != nil {
			return err
		}
		if len(mounts.Mappings) == 0 {
			return fmt.Errorf("-remoteOnly: no remote is mounted on this filer")
		}
	}

	var dst io.Reader

	f, err := os.OpenFile(fileName, os.O_RDONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open file %s: %v", fileName, err)
	}
	defer f.Close()

	dst = f

	if strings.HasSuffix(fileName, ".gz") || strings.HasSuffix(fileName, ".gzip") {
		var gr *gzip.Reader
		gr, err = gzip.NewReader(dst)
		if err != nil {
			return err
		}
		defer func() {
			err1 := gr.Close()
			if err == nil {
				err = err1
			}
		}()

		dst = gr
	}

	var dirCount, fileCount uint64

	err = commandEnv.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var loadErr error
		dirCount, fileCount, loadErr = c.loadEntries(dst, client, *c.dirPrefix, *concurrency, *verbose, mounts, writer)
		return loadErr
	})

	if err == nil {
		fmt.Fprintf(writer, "\ntotal %d directories, %d files", dirCount, fileCount)
		fmt.Fprintf(writer, "\n%s is loaded.\n", fileName)
	}

	return err
}

func (c *commandFsMetaLoad) loadEntries(dst io.Reader, client filer_pb.SeaweedFilerClient, dirPrefix string, concurrency int, verbose bool, mounts *remote_pb.RemoteStorageMapping, writer io.Writer) (dirCount, fileCount uint64, err error) {

	lastLogTime := time.Now()
	sizeBuf := make([]byte, 4)
	waitChan := make(chan struct{}, max(concurrency, 1))
	defer close(waitChan)
	var wg sync.WaitGroup
	var mu sync.Mutex
	// the entries being loaded, by path
	loading := make(map[util.FullPath]chan struct{})
	var loadErr error
	getErr := func() error {
		mu.Lock()
		defer mu.Unlock()
		return loadErr
	}
	setErr := func(e error) {
		mu.Lock()
		if loadErr == nil {
			loadErr = e
		}
		mu.Unlock()
	}
	printf := func(format string, a ...any) {
		mu.Lock()
		fmt.Fprintf(writer, format, a...)
		mu.Unlock()
	}

	for {
		if _, err := io.ReadFull(dst, sizeBuf); err != nil {
			wg.Wait()
			if loadErr := getErr(); loadErr != nil {
				return dirCount, fileCount, loadErr
			}
			if err == io.EOF {
				return dirCount, fileCount, nil
			}
			return dirCount, fileCount, err
		}

		size := util.BytesToUint32(sizeBuf)

		data := make([]byte, int(size))

		if _, err := io.ReadFull(dst, data); err != nil {
			wg.Wait()
			if loadErr := getErr(); loadErr != nil {
				return dirCount, fileCount, loadErr
			}
			return dirCount, fileCount, err
		}

		fullEntry := &filer_pb.FullEntry{}
		if err = proto.Unmarshal(data, fullEntry); err != nil {
			wg.Wait()
			if loadErr := getErr(); loadErr != nil {
				return dirCount, fileCount, loadErr
			}
			return dirCount, fileCount, err
		}

		// check collection name pattern
		entryFullName := string(util.FullPath(fullEntry.Dir).Child(fullEntry.Entry.Name))
		if dirPrefix != "" {
			// a folder the prefix names is loaded too: it holds its own attributes
			named := fullEntry.Entry.IsDirectory && strings.HasPrefix(entryFullName+"/", dirPrefix)
			if !named && !strings.HasPrefix(fullEntry.Dir+"/", dirPrefix) {
				if verbose {
					printf("not match dir prefix %s\n", entryFullName)
				}
				continue
			}
		}

		if mounts != nil && util.IsEqualOrUnder(entryFullName, filer.DirectoryEtcRemote) {
			printf("keep this filer's %s\n", entryFullName)
			continue
		}

		if verbose || lastLogTime.Add(time.Second).Before(time.Now()) {
			if !verbose {
				lastLogTime = time.Now()
			}
			printf("load %s\n", entryFullName)
		}

		fullEntry.Entry.Name = strings.ReplaceAll(fullEntry.Entry.Name, "/", "x")
		request := &filer_pb.CreateEntryRequest{
			Directory: fullEntry.Dir,
			Entry:     fullEntry.Entry,
		}
		count := &dirCount
		if !fullEntry.Entry.IsDirectory {
			count = &fileCount
			if mounts != nil {
				// replacing an entry deletes the chunks it holds here, unchecked
				request.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{Kind: filer_pb.WriteCondition_IF_CHUNKS_EQUAL}}}
				if mayHaveCachedToLocal(fullEntry.Entry) && isSyncedWithRemote(fullEntry.Entry) {
					if _, _, notMounted := filer.FindMountedRemoteMapping(mounts, fullEntry.Dir); notMounted == nil {
						dropLocalCopy(fullEntry.Entry)
					}
				}
			}
		}

		waitChan <- struct{}{}
		if loadErr := getErr(); loadErr != nil {
			<-waitChan
			wg.Wait()
			return dirCount, fileCount, loadErr
		}
		// A directory comes before what is in it. If that did not wait until it is
		// there, the filer would make one of its own, and keep some of its
		// attributes. An entry that comes twice ends as the later one.
		path, loaded := util.NewFullPath(request.Directory, request.Entry.Name), make(chan struct{})
		var before []chan struct{}
		mu.Lock()
		for p := path; p != "/"; {
			if earlier := loading[p]; earlier != nil {
				before = append(before, earlier)
			}
			dir, _ := p.DirAndName()
			p = util.FullPath(dir)
		}
		loading[path] = loaded
		mu.Unlock()
		wg.Add(1)
		go func() {
			defer wg.Done()
			for _, earlier := range before {
				<-earlier
			}
			err := getErr()
			if err == nil {
				err = filer_pb.CreateEntry(context.Background(), client, request)
			}
			if request.Condition != nil && errors.Is(err, filer_pb.ErrPreconditionFailed) {
				printf("keep %s: it holds chunks on this filer\n", path)
			} else if err != nil {
				setErr(err)
			} else {
				mu.Lock()
				*count++
				mu.Unlock()
			}
			mu.Lock()
			if loading[path] == loaded {
				delete(loading, path)
			}
			mu.Unlock()
			close(loaded)
			<-waitChan
		}()
	}
}
