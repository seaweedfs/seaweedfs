package shell

import (
	"context"
	"flag"
	"fmt"
	"io"
	"sort"
	"strings"
	"sync"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

func init() {
	Commands = append(Commands, &commandFsDu{})
}

type commandFsDu struct {
}

func (c *commandFsDu) Name() string {
	return "fs.du"
}

func (c *commandFsDu) Help() string {
	return `show disk usage

	fs.du /dir
	fs.du /dir/file_name
	fs.du /dir/file_prefix

	# also print the total of every directory down to 2 levels below /dir, like du -d 2
	fs.du -depth=2 /dir

	# list up to 16 directories at a time instead of one
	fs.du -concurrency=16 /dir

	Flags go before the path. A directory is printed after the directories
	below it, and the total of /dir comes last. Directories that cannot be
	listed are left out of the totals, and the command then fails, naming
	the first of them.
`
}

func (c *commandFsDu) HasTag(CommandTag) bool {
	return false
}

func (c *commandFsDu) Do(args []string, commandEnv *CommandEnv, writer io.Writer) (err error) {

	if handleHelpRequest(c, args, writer) {
		return nil
	}

	duCommand := flag.NewFlagSet(c.Name(), flag.ContinueOnError)
	depth := duCommand.Int("depth", 0, "also print the total of each directory down to this many levels below the given one")
	concurrency := duCommand.Int("concurrency", 1, "number of directories to list at the same time")
	if err = duCommand.Parse(args); err != nil {
		return err
	}
	if *depth < 0 {
		return fmt.Errorf("-depth %d: must not be negative", *depth)
	}
	if *concurrency < 1 {
		return fmt.Errorf("-concurrency %d: must be at least 1", *concurrency)
	}
	// flag parsing stops at the path, so a flag after it would be taken as a
	// second path and the walk would silently start at the current directory
	if duCommand.NArg() > 1 {
		return fmt.Errorf("fs.du takes one path, with the flags before it: %s", strings.Join(duCommand.Args(), " "))
	}

	path, err := commandEnv.parseUrl(findInputDirectory(duCommand.Args()))
	if err != nil {
		return err
	}

	if commandEnv.isDirectory(path) {
		path = path + "/"
	}

	dir, name := util.FullPath(path).DirAndName()
	walker := newDuWalker(commandEnv, *depth, *concurrency)
	total, err := walker.walkTop(context.Background(), util.FullPath(dir), name, writer)
	if err != nil {
		return err
	}

	walker.printTotals(writer)
	if name == "" {
		fmt.Fprintf(writer, "block:%4d\tlogical size:%10d\t%s\n", total.blocks, total.bytes, dir)
	}

	return walker.err()

}

// duUsage is what fs.du adds up: the number of chunks and the logical size.
type duUsage struct {
	blocks, bytes uint64
}

func (u *duUsage) add(other duUsage) {
	u.blocks += other.blocks
	u.bytes += other.bytes
}

func fileDuUsage(entry *filer_pb.Entry) duUsage {
	return duUsage{blocks: uint64(len(entry.GetChunks())), bytes: filer.FileSize(entry)}
}

// duWalker adds up directory trees depth first, listing up to concurrency
// directories at a time. A subdirectory gets a goroutine of its own while the
// concurrency allows one and is walked in place otherwise, so memory grows
// with the depth of the tree and the concurrency, not with the number of
// directories.
type duWalker struct {
	filerClient filer_pb.FilerClient
	maxDepth    int
	// one slot per goroutine walking beside the caller's
	slots chan struct{}

	mu sync.Mutex
	// directories 1 to maxDepth levels below the top
	totals   map[util.FullPath]duUsage
	failures int
	failure  error
}

func newDuWalker(filerClient filer_pb.FilerClient, maxDepth, concurrency int) *duWalker {
	return &duWalker{
		filerClient: filerClient,
		maxDepth:    maxDepth,
		slots:       make(chan struct{}, concurrency-1),
		totals:      make(map[util.FullPath]duUsage),
	}
}

// walkTop adds up dir, or with a prefix only the entries of dir whose names
// start with it. Each file a prefix matches is printed on a line of its own.
func (w *duWalker) walkTop(ctx context.Context, dir util.FullPath, prefix string, writer io.Writer) (total duUsage, err error) {
	var subDirs []string
	err = filer_pb.ReadDirAllEntries(ctx, w.filerClient, dir, prefix, func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory {
			subDirs = append(subDirs, entry.Name)
			return nil
		}
		usage := fileDuUsage(entry)
		total.add(usage)
		if prefix != "" {
			fmt.Fprintf(writer, "block:%4d\tlogical size:%10d\t%s/%s\n", usage.blocks, usage.bytes, dir, entry.Name)
		}
		return nil
	})
	if err != nil {
		return total, err
	}
	// with a prefix and no depth, nothing below a matched directory is printed
	if prefix != "" && w.maxDepth == 0 {
		return total, nil
	}
	total.add(w.walkSubDirs(ctx, dir, subDirs, 1))
	return total, nil
}

// walk adds up everything below dir, which is depth levels below the top. A
// listing that fails is recorded, and what it listed before failing counts.
func (w *duWalker) walk(ctx context.Context, dir util.FullPath, depth int) (total duUsage) {
	var subDirs []string
	err := filer_pb.ReadDirAllEntries(ctx, w.filerClient, dir, "", func(entry *filer_pb.Entry, isLast bool) error {
		if entry.IsDirectory {
			subDirs = append(subDirs, entry.Name)
		} else {
			total.add(fileDuUsage(entry))
		}
		return nil
	})
	if err != nil {
		w.fail(fmt.Errorf("%s: %w", dir, err))
	}
	total.add(w.walkSubDirs(ctx, dir, subDirs, depth+1))
	if depth <= w.maxDepth {
		w.mu.Lock()
		w.totals[dir] = total
		w.mu.Unlock()
	}
	return total
}

// walkSubDirs adds up the subdirectories of parent with the given names,
// which are depth levels below the top. The listing of parent is complete by
// now, so no stream stays open while its subdirectories are walked.
func (w *duWalker) walkSubDirs(ctx context.Context, parent util.FullPath, names []string, depth int) (total duUsage) {
	var mu sync.Mutex
	var wg sync.WaitGroup
	for _, name := range names {
		child := parent.Child(name)
		select {
		case w.slots <- struct{}{}:
			wg.Add(1)
			go func() {
				defer wg.Done()
				usage := w.walk(ctx, child, depth)
				<-w.slots
				mu.Lock()
				total.add(usage)
				mu.Unlock()
			}()
		default:
			usage := w.walk(ctx, child, depth)
			mu.Lock()
			total.add(usage)
			mu.Unlock()
		}
	}
	wg.Wait()
	return total
}

func (w *duWalker) fail(err error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.failures++
	if w.failure == nil {
		w.failure = err
	}
}

func (w *duWalker) err() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.failures == 0 {
		return nil
	}
	return fmt.Errorf("directories that could not be listed and are left out of the totals: %d, the first: %w", w.failures, w.failure)
}

// printTotals prints the directory totals the way du does: each directory
// after the directories below it, and siblings in name order.
func (w *duWalker) printTotals(writer io.Writer) {
	type dirTotal struct {
		path  util.FullPath
		parts []string
		usage duUsage
	}
	w.mu.Lock()
	dirs := make([]dirTotal, 0, len(w.totals))
	for path, usage := range w.totals {
		dirs = append(dirs, dirTotal{path: path, parts: strings.Split(string(path), "/"), usage: usage})
	}
	w.mu.Unlock()
	sort.Slice(dirs, func(i, j int) bool {
		a, b := dirs[i].parts, dirs[j].parts
		for k := 0; k < len(a) && k < len(b); k++ {
			if a[k] != b[k] {
				return a[k] < b[k]
			}
		}
		// one holds the other: the one further down comes first
		return len(a) > len(b)
	})
	for _, d := range dirs {
		fmt.Fprintf(writer, "block:%4d\tlogical size:%10d\t%s\n", d.usage.blocks, d.usage.bytes, d.path)
	}
}
