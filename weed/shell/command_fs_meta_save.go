package shell

import (
	"bytes"
	"compress/gzip"
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/filer/treewalk"

	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

func init() {
	Commands = append(Commands, &commandFsMetaSave{})
}

type commandFsMetaSave struct {
}

func (c *commandFsMetaSave) Name() string {
	return "fs.meta.save"
}

func (c *commandFsMetaSave) Help() string {
	return `save all directory and file meta data to a local file for metadata backup.

	fs.meta.save /               # save from the root
	fs.meta.save -v -o t.meta /  # save from the root, output to t.meta file.
	fs.meta.save /path/to/save   # save from the directory /path/to/save
	fs.meta.save .               # save from current directory
	fs.meta.save                 # save from current directory

	The meta data will be saved into a local <filer_host>-<port>-<time>.meta.gz file.
	The output is staged in a temporary file beside it until the export completes.
	These meta data can be later loaded by fs.meta.load command

`
}

func (c *commandFsMetaSave) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsMetaSave) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	fsMetaSaveCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	verbose := fsMetaSaveCommand.Bool("v", false, "print out each processed files")
	outputFileName := fsMetaSaveCommand.String("o", "", "output the meta data to this file. If file name ends with .gz or .gzip, it will be gzip compressed")
	isObfuscate := fsMetaSaveCommand.Bool("obfuscate", false, "obfuscate the file names")
	// chunksFileName := fsMetaSaveCommand.String("chunks", "", "output all the chunks to this file")
	if err = fsMetaSaveCommand.Parse(args); err != nil {
		return err
	}

	path, parseErr := commandEnv.parseUrl(findInputDirectory(fsMetaSaveCommand.Args()))
	if parseErr != nil {
		return parseErr
	}

	fileName := commandEnv.outputFile(*outputFileName)
	if fileName == "" {
		t := time.Now()
		fileName = fmt.Sprintf("%s-%4d%02d%02d-%02d%02d%02d.meta.gz",
			commandEnv.FilerAddress().ToHttpAddress(), t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second())
	}

	if _, _, _, getErr := filer_pb.GetEntry(context.Background(), commandEnv, util.FullPath(path)); getErr != nil {
		if !errors.Is(getErr, filer_pb.ErrNotFound) {
			return fmt.Errorf("get entry %s: %w", path, getErr)
		}
		if path != "/" {
			hasChild := false
			if listErr := filer_pb.List(context.Background(), commandEnv, path, "", func(entry *filer_pb.Entry, isLast bool) error {
				hasChild = true
				return nil
			}, "", false, 1); listErr != nil {
				return fmt.Errorf("list %s: %w", path, listErr)
			}
			if !hasChild {
				return fmt.Errorf("get entry %s: %w", path, filer_pb.ErrNotFound)
			}
		}
	}

	var cipherKey util.CipherKey
	if *isObfuscate {
		cipherKey = util.GenCipherKey()
	}

	err = saveMetaFile(fileName, func(dst io.Writer) error {
		return writeMetaEntries(commandEnv, writer, path, *verbose, cipherKey, dst)
	})
	if err != nil {
		return fmt.Errorf("save metadata to %s: %w", fileName, err)
	}
	fmt.Fprintf(writer, "meta data for http://%s%s is saved to %s\n", commandEnv.FilerAddress().ToHttpAddress(), path, fileName)
	return nil
}

// saveMetaFile stages the export beside name and copies it over name only once
// it is complete, so a failed export leaves the previous backup intact.
// Writing in place keeps the owner, permissions, ACLs and links of name.
func saveMetaFile(name string, write func(io.Writer) error) error {
	if info, err := os.Stat(name); err == nil && !info.Mode().IsRegular() {
		f, err := os.OpenFile(name, os.O_WRONLY|os.O_TRUNC, 0)
		if err != nil {
			return err
		}
		return errors.Join(writeMetaOutput(name, f, write), f.Close())
	}

	tmp, err := os.CreateTemp(filepath.Dir(name), ".fs.meta.save-*.tmp")
	if errors.Is(err, fs.ErrPermission) {
		tmp, err = os.CreateTemp("", ".fs.meta.save-*.tmp")
	}
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	defer tmp.Close()
	if err = writeMetaOutput(name, tmp, write); err != nil {
		return err
	}
	if _, err = tmp.Seek(0, io.SeekStart); err != nil {
		return err
	}

	dst, err := os.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_TRUNC, 0644)
	if err != nil {
		return err
	}
	_, err = io.Copy(dst, tmp)
	return errors.Join(err, dst.Close())
}

func writeMetaOutput(name string, f io.Writer, write func(io.Writer) error) error {
	if strings.HasSuffix(name, ".gz") || strings.HasSuffix(name, ".gzip") {
		gw := gzip.NewWriter(f)
		// Close would end a failed export as a valid archive.
		if err := write(gw); err != nil {
			return err
		}
		return gw.Close()
	}
	return write(f)
}

func writeMetaEntries(commandEnv *CommandEnv, writer io.Writer, path string, verbose bool, cipherKey util.CipherKey, dst io.Writer) error {
	var found atomic.Bool
	err := doTraverseBfsAndSaving(commandEnv, writer, path, verbose, true, func(ctx context.Context, entry *filer_pb.FullEntry, outputChan chan interface{}) (err error) {
		found.Store(true)
		if !entry.Entry.IsDirectory {
			ext := filepath.Ext(entry.Entry.Name)
			if encrypted, encErr := util.Encrypt([]byte(entry.Entry.Name), cipherKey); encErr == nil {
				entry.Entry.Name = util.Base64Encode(encrypted)[:len(entry.Entry.Name)] + ext
				entry.Entry.Name = strings.ReplaceAll(entry.Entry.Name, "/", "x")
			}
		}
		bytes, err := proto.Marshal(entry)
		if err != nil {
			fmt.Fprintf(writer, "marshall error: %v\n", err)
			return
		}

		select {
		case outputChan <- bytes:
		case <-ctx.Done():
			return ctx.Err()
		}
		return nil
	}, func(outputChan chan interface{}) error {
		sizeBuf := make([]byte, 4)
		for item := range outputChan {
			b := item.([]byte)
			util.Uint32toBytes(sizeBuf, uint32(len(b)))
			_, err := dst.Write(sizeBuf)
			if err != nil {
				return err
			}
			_, err = dst.Write(b)
			if err != nil {
				return err
			}
		}
		return nil
	})
	// An export of a missing path would replace the backup with an empty file.
	// A directory can have children without an entry of its own.
	if err == nil && !found.Load() && path != "/" {
		return fmt.Errorf("get entry %s: %w", path, filer_pb.ErrNotFound)
	}
	return err
}

// skipSystemLog excludes the metadata-log subtree (SystemLogDir) from the
// traversal. fs.meta.save sets it so the export doesn't carry the whole change
// log; volume.fsck and fs.verify must leave it false so the live log-file
// chunks are accounted for — otherwise fsck reports them as orphans and could
// delete referenced needles.
// doTraverseAndSaving feeds every entry at and below path through genFn and
// saveFn: from one snapshot of the filer store when the filer can provide it,
// by walking otherwise. With movedNotCounted a walk is followed by the chunks
// that came to a path while it ran, so that a file renamed meanwhile is not
// missed either way. If that is not possible, movedNotCounted is told why, before
// the walk if it is known by then, and returns an error to stop.
func doTraverseAndSaving(filerClient filer_pb.FilerClient, writer io.Writer, path string, verbose bool, skipSystemLog bool, movedNotCounted func(error) error, genFn func(ctx context.Context, entry *filer_pb.FullEntry, outputChan chan interface{}) error, saveFn func(outputChan chan interface{}) error) error {
	if used, err := doTraverseSnapshotAndSaving(filerClient, writer, path, verbose, skipSystemLog, genFn, saveFn); used || err != nil {
		return err
	}
	var sinceNs int64
	if movedNotCounted != nil {
		reachedNs, err := treewalk.LogReachedTsNs(context.Background(), filerClient)
		if err != nil {
			if err = movedNotCounted(err); err != nil {
				return err
			}
			movedNotCounted = nil
		} else if sinceNs, err = treewalk.SnapshotTsNs(context.Background(), filerClient, "/"); err != nil {
			return err
		} else if sinceNs == 0 { // a filer that does not say: begin well before the walk, by its clock
			sinceNs = reachedNs - int64(time.Minute)
		}
	}
	if err := doTraverseBfsAndSaving(filerClient, writer, path, verbose, skipSystemLog, genFn, saveFn); err != nil || movedNotCounted == nil {
		return err
	}
	return doFollowMovedAndSaving(filerClient, writer, path, sinceNs, movedNotCounted, genFn, saveFn)
}

// doFollowMovedAndSaving feeds the chunks that came to a path since sinceNs
// through genFn and saveFn. A walk reads each directory at another time, so it
// misses a file that is moved from a directory it has not read yet into one that
// it has, and the parts of an upload that become an object there.
func doFollowMovedAndSaving(filerClient filer_pb.FilerClient, writer io.Writer, path string, sinceNs int64, movedNotCounted func(error) error, genFn func(ctx context.Context, entry *filer_pb.FullEntry, outputChan chan interface{}) error, saveFn func(outputChan chan interface{}) error) error {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	outputChan := make(chan interface{}, 1024)
	saveErrChan := make(chan error, 1)
	go func() {
		saveErr := saveFn(outputChan)
		if saveErr != nil {
			cancel()
		}
		saveErrChan <- saveErr
	}()

	var changes uint64
	// Read only when the log is through: the manifests of a file that it deletes may be
	// gone, and not to be able to read one keeps fsck from purging anything.
	manifests := make(map[string]*filer_pb.FullEntry)
	err := treewalk.FollowThroughNow(ctx, filerClient, "shell", path, sinceNs, func(event *filer_pb.SubscribeMetadataResponse) error {
		changes++
		oldEntry, newEntry := event.EventNotification.OldEntry, event.EventNotification.NewEntry
		// a hard-linked file keeps its chunks when one of its names is deleted or replaced
		linkId := oldEntry.GetHardLinkId()
		if event.EventNotification.DeleteChunks && (len(linkId) == 0 || newEntry != nil && bytes.Equal(linkId, newEntry.HardLinkId)) {
			for _, chunk := range filer.DoMinusChunks(oldEntry.GetChunks(), newEntry.GetChunks()) {
				delete(manifests, filer.ChunkIdentity(chunk.GetFileIdString()))
			}
		}
		dir := filer_pb.MetadataEventTargetDirectory(event)
		chunks := newEntry.GetChunks()
		if oldEntry != nil && oldEntry.Name == newEntry.GetName() && event.Directory == dir {
			chunks = filer.DoMinusChunks(chunks, oldEntry.GetChunks())
		}
		manifestChunks, chunks := filer.SeparateManifestChunks(chunks)
		for _, chunk := range manifestChunks {
			manifests[filer.ChunkIdentity(chunk.GetFileIdString())] = &filer_pb.FullEntry{Dir: dir, Entry: &filer_pb.Entry{Name: newEntry.Name, Chunks: []*filer_pb.FileChunk{chunk}}}
		}
		if len(chunks) == 0 {
			return nil
		}
		return genFn(ctx, &filer_pb.FullEntry{Dir: dir, Entry: &filer_pb.Entry{Name: newEntry.Name, Chunks: chunks}}, outputChan)
	})
	for _, entry := range manifests {
		if err != nil {
			break
		}
		err = genFn(ctx, entry, outputChan)
	}
	close(outputChan)
	if saveErr := <-saveErrChan; saveErr != nil {
		return saveErr
	}
	if err != nil {
		return movedNotCounted(fmt.Errorf("read what changed during the walk of %s: %w", path, err))
	}
	if writer != nil {
		fmt.Fprintf(writer, "and %d changes that were made meanwhile\n", changes)
	}
	return nil
}

// doTraverseSnapshotAndSaving asks the filer to traverse path itself and
// consumes the stream only when the filer serves it from a store snapshot
// (filer_pb.TraverseModeHeaderKey). Otherwise it returns used=false having
// read nothing, and the caller walks as before.
func doTraverseSnapshotAndSaving(filerClient filer_pb.FilerClient, writer io.Writer, path string, verbose bool, skipSystemLog bool, genFn func(ctx context.Context, entry *filer_pb.FullEntry, outputChan chan interface{}) error, saveFn func(outputChan chan interface{}) error) (used bool, err error) {

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var excludedPrefixes []string
	if skipSystemLog {
		excludedPrefixes = append(excludedPrefixes, filer.SystemLogDir)
	}

	// The walk tolerates a path that does not exist (it saves nothing); the
	// filer-side traversal reports it as an error, so let the walk have it.
	// Any other failure must stop here: a walk that could then reach the filer
	// reads renamed-away entries as absent, and fsck would purge their chunks.
	if _, _, _, getErr := filer_pb.GetEntry(ctx, filerClient, util.FullPath(path)); getErr != nil {
		if errors.Is(getErr, filer_pb.ErrNotFound) {
			return false, nil
		}
		return false, fmt.Errorf("traverse %s: %w", path, getErr)
	}

	err = filerClient.WithFilerClient(true, func(client filer_pb.SeaweedFilerClient) error {
		ctx := metadata.AppendToOutgoingContext(ctx, filer_pb.TraverseModeHeaderKey, filer_pb.TraverseModeSnapshot)
		stream, err := client.TraverseBfsMetadata(ctx, &filer_pb.TraverseBfsMetadataRequest{
			Directory:        path,
			ExcludedPrefixes: excludedPrefixes,
		})
		if err != nil {
			return err
		}
		header, err := stream.Header()
		if err != nil {
			if status.Code(err) == codes.Unimplemented {
				return nil // a filer without the RPC at all: walk
			}
			return fmt.Errorf("traverse %s: %w", path, err)
		}
		if modes := header.Get(filer_pb.TraverseModeHeaderKey); len(modes) == 0 || modes[0] != filer_pb.TraverseModeSnapshot {
			// An older filer (no header), a store that cannot scan ("bfs"), or
			// a stream that failed before any header, which Header() reports
			// as no header and nil: only Recv tells, and a failure is no
			// licence to walk instead.
			if _, recvErr := stream.Recv(); recvErr != nil && !errors.Is(recvErr, io.EOF) && status.Code(recvErr) != codes.Unimplemented {
				return fmt.Errorf("traverse %s: %w", path, recvErr)
			}
			return nil
		}
		used = true

		var wg sync.WaitGroup
		wg.Add(1)
		outputChan := make(chan interface{}, 1024)
		saveErrChan := make(chan error, 1)
		go func() {
			saveErr := saveFn(outputChan)
			saveErrChan <- saveErr
			if saveErr != nil {
				cancel()
			}
			wg.Done()
		}()

		var dirCount, fileCount uint64
		var recvErr error
		for {
			resp, err := stream.Recv()
			if err != nil {
				if !errors.Is(err, io.EOF) {
					recvErr = fmt.Errorf("traverse %s: %w", path, err)
				}
				break
			}
			if resp.Entry == nil {
				continue
			}
			protoMessage := &filer_pb.FullEntry{
				Dir:   resp.Directory,
				Entry: resp.Entry,
			}
			if genErr := genFn(ctx, protoMessage, outputChan); genErr != nil {
				recvErr = genErr
				cancel()
				break
			}
			if resp.Entry.IsDirectory {
				dirCount++
			} else {
				fileCount++
			}
			if verbose {
				println(util.NewFullPath(resp.Directory, resp.Entry.Name))
			}
		}

		close(outputChan)
		wg.Wait()
		saveErr := <-saveErrChan

		if recvErr != nil {
			return recvErr
		}
		if saveErr != nil {
			return saveErr
		}
		if writer != nil {
			fmt.Fprintf(writer, "collected filer entries from a consistent store snapshot\n")
			fmt.Fprintf(writer, "total %d directories, %d files\n", dirCount, fileCount)
		}
		return nil
	})
	return used, err
}

func doTraverseBfsAndSaving(filerClient filer_pb.FilerClient, writer io.Writer, path string, verbose bool, skipSystemLog bool, genFn func(ctx context.Context, entry *filer_pb.FullEntry, outputChan chan interface{}) error, saveFn func(outputChan chan interface{}) error) error {

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	e, _, _, getErr := filer_pb.GetEntry(ctx, filerClient, util.FullPath(path))
	if getErr != nil && !errors.Is(getErr, filer_pb.ErrNotFound) {
		return fmt.Errorf("get entry %s: %w", path, getErr)
	}

	var wg sync.WaitGroup
	wg.Add(1)
	outputChan := make(chan interface{}, 1024)
	saveErrChan := make(chan error, 1)
	go func() {
		saveErr := saveFn(outputChan)
		saveErrChan <- saveErr
		if saveErr != nil {
			cancel()
		}
		wg.Done()
	}()

	var dirCount, fileCount uint64
	var once sync.Once
	var firstErr error
	var hasErr atomic.Bool

	// Also save the directory itself if it exists in the filer.
	if getErr == nil && e != nil {
		parentDir, _ := util.FullPath(path).DirAndName()
		protoMessage := &filer_pb.FullEntry{
			Dir:   parentDir,
			Entry: e,
		}

		if genErr := genFn(ctx, protoMessage, outputChan); genErr != nil {
			once.Do(func() {
				firstErr = genErr
				hasErr.Store(true)
			})
			close(outputChan)
			wg.Wait()
			<-saveErrChan
			return genErr
		} else {
			if e.IsDirectory {
				atomic.AddUint64(&dirCount, 1)
			} else {
				atomic.AddUint64(&fileCount, 1)
			}
		}
	}

	defer cancel()
	systemLogChildPrefix := filer.SystemLogDir + "/"
	err := filer_pb.TraverseBfs(ctx, filer_pb.TraverseWorkers, filerClient, util.FullPath(path), func(parentPath util.FullPath, entry *filer_pb.Entry) error {

		if skipSystemLog {
			parent := string(parentPath)
			if parent == filer.SystemLogDir || strings.HasPrefix(parent, systemLogChildPrefix) {
				return nil
			}
		}

		protoMessage := &filer_pb.FullEntry{
			Dir:   string(parentPath),
			Entry: entry,
		}

		if hasErr.Load() {
			// fail-fast: stop traversal once an error is observed.
			return firstErr
		}
		if genErr := genFn(ctx, protoMessage, outputChan); genErr != nil {
			once.Do(func() {
				firstErr = genErr
				hasErr.Store(true)
				cancel()
			})
			return genErr
		}

		if entry.IsDirectory {
			atomic.AddUint64(&dirCount, 1)
		} else {
			atomic.AddUint64(&fileCount, 1)
		}

		if verbose {
			println(parentPath.Child(entry.Name))
		}

		return nil
	})

	close(outputChan)

	wg.Wait()
	saveErr := <-saveErrChan

	if err != nil {
		return err
	}
	if saveErr != nil {
		return saveErr
	}

	if writer != nil {
		fmt.Fprintf(writer, "total %d directories, %d files\n", dirCount, fileCount)
	}
	return nil
}
