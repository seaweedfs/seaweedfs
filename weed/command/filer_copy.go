package command

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"mime"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
)

var copyOptions CopyOptions

type CopyOptions struct {
	include            *string
	replication        *string
	collection         *string
	ttl                *string
	diskType           *string
	maxMB              *int
	concurrentFiles    *int
	concurrentChunks   *int
	grpcDialOption     grpc.DialOption
	masters            []string
	cipher             bool
	ttlSec             int32
	checkSize          *bool
	verbose            *bool
	volumeServerAccess *string
}

func init() {
	cmdFilerCopy.Run = runCopy // break init cycle
	cmdFilerCopy.IsDebug = cmdFilerCopy.Flag.Bool("debug", false, "verbose debug information")
	copyOptions.include = cmdFilerCopy.Flag.String("include", "", "patterns of files to copy, e.g., *.pdf, *.html, ab?d.txt, works together with -dir")
	copyOptions.replication = cmdFilerCopy.Flag.String("replication", "", "replication type")
	copyOptions.collection = cmdFilerCopy.Flag.String("collection", "", "optional collection name")
	copyOptions.ttl = cmdFilerCopy.Flag.String("ttl", "", "time to live, e.g.: 1m, 1h, 1d, 1M, 1y")
	copyOptions.diskType = cmdFilerCopy.Flag.String("disk", "", "[hdd|ssd|<tag>] hard drive or solid state drive or any tag")
	copyOptions.maxMB = cmdFilerCopy.Flag.Int("maxMB", 4, "split files larger than the limit")
	copyOptions.concurrentFiles = cmdFilerCopy.Flag.Int("c", 8, "concurrent file copy goroutines")
	copyOptions.concurrentChunks = cmdFilerCopy.Flag.Int("concurrentChunks", 8, "concurrent chunk copy goroutines for each file")
	copyOptions.checkSize = cmdFilerCopy.Flag.Bool("check.size", false, "copy when the target file size is different from the source file")
	copyOptions.verbose = cmdFilerCopy.Flag.Bool("verbose", false, "print out details during copying")
	copyOptions.volumeServerAccess = cmdFilerCopy.Flag.String("volumeServerAccess", "direct", "access volume servers by [direct|publicUrl]")
}

var cmdFilerCopy = &Command{
	UsageLine: "filer.copy file_or_dir1 [file_or_dir2 file_or_dir3] http://localhost:8888/path/to/a/folder/",
	Short:     "copy one or a list of files to a filer folder",
	Long: `copy one or a list of files, or batch copy one whole folder recursively, to a filer folder

  It can copy one or a list of files or folders.

  If copying a whole folder recursively:
  All files under the folder and sub folders will be copied.
  Optional parameter "-include" allows you to specify the file name patterns.

  If "maxMB" is set to a positive number, files larger than it would be split into chunks.

`,
}

func runCopy(cmd *Command, args []string) bool {

	util.LoadSecurityConfiguration()

	if len(args) <= 1 {
		return false
	}
	filerDestination := args[len(args)-1]
	fileOrDirs := args[0 : len(args)-1]

	filerAddress, urlPath, err := pb.ParseUrl(filerDestination)
	if err != nil {
		fmt.Printf("The last argument should be a URL on filer: %v\n", err)
		return false
	}
	if !strings.HasSuffix(urlPath, "/") {
		fmt.Printf("The last argument should be a folder and end with \"/\"\n")
		return false
	}

	copyOptions.grpcDialOption = security.LoadClientTLS(util.GetViper(), "grpc.client")

	if err := checkIncludePattern(*copyOptions.include); err != nil {
		fmt.Fprintf(os.Stderr, "filer.copy: %v\n", err)
		return false
	}
	masters, dirBuckets, filerGroup, maxMB, cipher, digest, err := readFilerConfiguration(copyOptions.grpcDialOption, filerAddress)
	if err != nil {
		fmt.Printf("read from filer %s: %v\n", filerAddress, err)
		return false
	}
	if err := util.AdoptFilerDigest(string(filerAddress), digest); err != nil {
		fmt.Printf("%v\n", err)
		return false
	}
	if strings.HasPrefix(urlPath, dirBuckets+"/") {
		restPath := urlPath[len(dirBuckets)+1:]
		if strings.Index(restPath, "/") > 0 {
			expectedBucket := restPath[:strings.Index(restPath, "/")]
			expectedCollection := expectedBucket
			if filerGroup != "" {
				expectedCollection = fmt.Sprintf("%s_%s", filerGroup, expectedBucket)
			}
			if c := *copyOptions.collection; c != "" && c != expectedCollection && c != expectedBucket {
				fmt.Printf("destination %s uses collection \"%s\": unexpected collection \"%v\"\n", urlPath, expectedCollection, *copyOptions.collection)
				SetCommandExitStatus(1)
				return true
			}
		}
	}
	// A collection or replication left empty is the filer's to pick, by the
	// path's rule and then its own defaults.
	if *copyOptions.maxMB == 0 {
		*copyOptions.maxMB = int(maxMB)
	}
	copyOptions.masters = masters
	copyOptions.cipher = cipher

	ttlSec, err := needle.ReadTTLSeconds(*copyOptions.ttl)
	if err != nil {
		fmt.Printf("parsing ttl %s: %v\n", *copyOptions.ttl, err)
		return false
	}
	copyOptions.ttlSec = ttlSec

	if *cmdFilerCopy.IsDebug {
		grace.SetupProfiling("filer.copyOptions.cpu.pprof", "filer.copyOptions.mem.pprof")
	}

	concurrentFiles := *copyOptions.concurrentFiles
	if concurrentFiles <= 0 {
		fmt.Fprintf(os.Stderr, "Invalid concurrency %d; using at least 1 worker\n", concurrentFiles)
		concurrentFiles = 1
	}
	*copyOptions.concurrentFiles = concurrentFiles

	fileCopyTaskChan := make(chan FileCopyTask, concurrentFiles)
	var failed atomic.Bool
	reportError := func(err error) {
		fmt.Fprintf(os.Stderr, "filer.copy: %v\n", err)
		failed.Store(true)
	}
	var workers sync.WaitGroup
	for range concurrentFiles {
		workers.Go(func() {
			worker := FileCopyWorker{
				options:      &copyOptions,
				filerAddress: filerAddress,
				signature:    util.RandomInt32(),
			}
			for task := range fileCopyTaskChan {
				if err := worker.doEachCopy(task); err != nil {
					reportError(fmt.Errorf("copy %s: %w", task.sourceLocation, err))
				}
			}
		})
	}
	for _, fileOrDir := range fileOrDirs {
		genFileCopyTask(fileOrDir, urlPath, fileCopyTaskChan, reportError)
	}
	close(fileCopyTaskChan)
	workers.Wait()
	// Failed upload attempts are deleted in the background.
	if !operation.WaitForChunkCleanups(10 * time.Second) {
		fmt.Fprintln(os.Stderr, "filer.copy: chunks of failed uploads are still being deleted after 10s")
	}
	if failed.Load() {
		SetCommandExitStatus(1)
	}

	return true
}

func readFilerConfiguration(grpcDialOption grpc.DialOption, filerGrpcAddress pb.ServerAddress) (masters []string, dirBuckets, filerGroup string, maxMB uint32, cipher bool, digest string, err error) {
	err = pb.WithGrpcFilerClient(false, 0, filerGrpcAddress, grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.GetFilerConfiguration(context.Background(), &filer_pb.GetFilerConfigurationRequest{})
		if err != nil {
			return fmt.Errorf("get filer %s configuration: %v", filerGrpcAddress, err)
		}
		masters, maxMB = resp.Masters, resp.MaxMb
		dirBuckets, filerGroup = resp.DirBuckets, resp.FilerGroup
		cipher = resp.Cipher
		digest = resp.Digest
		return nil
	})
	return
}

// genFileCopyTask queues fileOrDir and what is below it. parents are the folders that
// the walk is in.
func genFileCopyTask(fileOrDir string, destPath string, fileCopyTaskChan chan<- FileCopyTask, reportError func(error), parents ...os.FileInfo) {

	fi, err := os.Stat(fileOrDir)
	if err != nil {
		reportError(err)
		return
	}
	if slices.ContainsFunc(parents, func(parent os.FileInfo) bool { return os.SameFile(parent, fi) }) {
		reportError(fmt.Errorf("skip %s: it links to a folder that it is in", fileOrDir))
		return
	}

	mode := fi.Mode()
	uid, gid := util.GetFileUidGid(fi)
	fileSize := fi.Size()
	if mode.IsDir() {
		fileSize = 0
	}

	// "." and ".." are not names the filer accepts: copy what is in them into destPath.
	childDestPath := destPath
	if name := fi.Name(); name != "." && name != ".." {
		childDestPath = destPath + name + "/"
		fileCopyTaskChan <- FileCopyTask{
			sourceLocation:     fileOrDir,
			destinationUrlPath: destPath,
			fileSize:           fileSize,
			fileMode:           fi.Mode(),
			uid:                uid,
			gid:                gid,
		}
	}

	if mode.IsDir() {
		files, err := os.ReadDir(fileOrDir)
		if err != nil {
			reportError(err)
		}
		// After a "..", filepath.Join would clean link/.. and skip the symlink the kernel follows.
		childPrefix := ""
		if slices.Contains(strings.Split(filepath.ToSlash(fileOrDir), "/"), "..") {
			childPrefix = fileOrDir
			if !os.IsPathSeparator(fileOrDir[len(fileOrDir)-1]) {
				childPrefix += string(filepath.Separator)
			}
		}
		for _, subFileOrDir := range files {
			child := filepath.Join(fileOrDir, subFileOrDir.Name())
			if childPrefix != "" {
				child = childPrefix + subFileOrDir.Name()
			}
			genFileCopyTask(child, childDestPath, fileCopyTaskChan, reportError, append(parents, fi)...)
		}
	}
}

type FileCopyWorker struct {
	options      *CopyOptions
	filerAddress pb.ServerAddress
	signature    int32
}

type FileCopyTask struct {
	sourceLocation     string
	destinationUrlPath string
	fileSize           int64
	fileMode           os.FileMode
	uid                uint32
	gid                uint32
}

func (worker *FileCopyWorker) doEachCopy(task FileCopyTask) error {

	// this is a regular file
	if *worker.options.include != "" {
		if ok, _ := filepath.Match(*worker.options.include, filepath.Base(task.sourceLocation)); !ok {
			return nil
		}
	}

	flag := os.O_RDONLY
	if task.fileMode&os.ModeNamedPipe != 0 {
		flag |= syscall.O_NONBLOCK // else the open waits for a writer
	}
	f, err := os.OpenFile(task.sourceLocation, flag, 0)
	if err != nil {
		return err
	}
	defer f.Close()

	if shouldCopy, err := worker.checkExistingFileFirst(task, f); err != nil {
		return fmt.Errorf("check existing file: %w", err)
	} else if !shouldCopy {
		if *worker.options.verbose {
			fmt.Printf("skipping copied file: %v\n", f.Name())
		}
		return nil
	}

	// find the chunk count
	chunkSize := int64(*worker.options.maxMB * 1024 * 1024)
	chunkCount := 1
	if chunkSize > 0 && task.fileSize > chunkSize {
		chunkCount = int((task.fileSize + chunkSize - 1) / chunkSize)
	}

	if chunkCount == 1 {
		return worker.uploadFileAsOne(task, f)
	}

	return worker.uploadFileInChunks(task, f, chunkCount, chunkSize)
}

func (worker *FileCopyWorker) checkExistingFileFirst(task FileCopyTask, f *os.File) (shouldCopy bool, err error) {

	shouldCopy = true

	if !*worker.options.checkSize {
		return
	}

	fileStat, err := f.Stat()
	if err != nil {
		shouldCopy = false
		return
	}

	err = pb.WithGrpcFilerClient(false, worker.signature, worker.filerAddress, worker.options.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.LookupDirectoryEntryRequest{
			Directory: task.destinationUrlPath,
			Name:      filepath.Base(f.Name()),
		}

		resp, lookupErr := client.LookupDirectoryEntry(context.Background(), request)
		if lookupErr != nil {
			// mostly not found error
			return nil
		}

		if fileStat.Size() == int64(filer.FileSize(resp.Entry)) {
			shouldCopy = false
		}

		return nil
	})
	return
}

func (worker *FileCopyWorker) uploadFileAsOne(task FileCopyTask, f *os.File) error {

	// upload the file content
	fileName := filepath.Base(f.Name())
	var mimeType string

	var chunks []*filer_pb.FileChunk

	if task.fileMode.IsRegular() {
		mimeType = detectMimeType(f)
	}

	if task.fileMode&os.ModeDir == 0 && task.fileSize > 0 {

		data, err := io.ReadAll(f)
		if err != nil {
			return err
		}

		uploader, uploaderErr := operation.NewUploader()
		if uploaderErr != nil {
			return uploaderErr
		}

		finalFileId, uploadResult, flushErr, _ := uploader.UploadWithRetry(
			worker,
			&filer_pb.AssignVolumeRequest{
				Count:       1,
				Replication: *worker.options.replication,
				Collection:  *worker.options.collection,
				TtlSec:      worker.options.ttlSec,
				DiskType:    *worker.options.diskType,
				Path:        task.destinationUrlPath + fileName,
			},
			&operation.UploadOption{
				Filename:          fileName,
				WantMd5:           true,
				Cipher:            worker.options.cipher,
				IsInputCompressed: false,
				MimeType:          mimeType,
				PairMap:           nil,
			},
			util.NewBytesReader(data),
		)
		if flushErr != nil {
			return flushErr
		}
		chunks = append(chunks, uploadResult.ToPbFileChunk(finalFileId, 0, time.Now().UnixNano()))
	}

	if err := pb.WithGrpcFilerClient(false, worker.signature, worker.filerAddress, worker.options.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		if task.fileMode.IsDir() {
			// A folder that is there keeps the rest of its entry: a bucket has its settings in it.
			err := filer_pb.MutateEntry(context.Background(), client, task.destinationUrlPath, fileName, func(entry *filer_pb.Entry) error {
				if !entry.IsDirectory {
					return filer_pb.ErrExistingIsFile
				}
				now := time.Now()
				entry.Attributes.Mtime, entry.Attributes.MtimeNs = now.Unix(), int32(now.Nanosecond())
				entry.Attributes.Ctime, entry.Attributes.CtimeNs = entry.Attributes.Mtime, entry.Attributes.MtimeNs
				entry.Attributes.Uid, entry.Attributes.Gid = task.uid, task.gid
				entry.Attributes.FileMode = uint32(task.fileMode)
				return nil
			})
			if !errors.Is(err, filer_pb.ErrNotFound) {
				return err
			}
		}
		request := &filer_pb.CreateEntryRequest{
			Directory: task.destinationUrlPath,
			Entry: &filer_pb.Entry{
				Name: fileName,
				Attributes: &filer_pb.FuseAttributes{
					Crtime:   time.Now().Unix(),
					Mtime:    time.Now().Unix(),
					Gid:      task.gid,
					Uid:      task.uid,
					FileSize: uint64(task.fileSize),
					FileMode: uint32(task.fileMode),
					Mime:     mimeType,
					TtlSec:   worker.options.ttlSec,
				},
				Chunks: chunks,
			},
		}

		if err := filer_pb.CreateEntry(context.Background(), client, request); err != nil {
			return fmt.Errorf("update fh: %w", err)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("upload data %v to http://%s%s%s: %w", fileName, worker.filerAddress.ToHttpAddress(), task.destinationUrlPath, fileName, err)
	}

	return nil
}

func (worker *FileCopyWorker) uploadFileInChunks(task FileCopyTask, f *os.File, chunkCount int, chunkSize int64) error {

	fileName := filepath.Base(f.Name())
	mimeType := detectMimeType(f)

	chunksChan := make(chan *filer_pb.FileChunk, chunkCount)

	uploads, ctx := errgroup.WithContext(context.Background())
	uploads.SetLimit(max(1, *worker.options.concurrentChunks))

	fmt.Printf("uploading %s in %d chunks ...\n", fileName, chunkCount)
	for i := int64(0); i < int64(chunkCount) && ctx.Err() == nil; i++ {
		uploads.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}

			uploader, err := operation.NewUploader()
			if err != nil {
				return fmt.Errorf("upload data %v: %w", fileName, err)
			}

			fileId, uploadResult, err, _ := uploader.UploadWithRetry(
				worker,
				&filer_pb.AssignVolumeRequest{
					Count:       1,
					Replication: *worker.options.replication,
					Collection:  *worker.options.collection,
					TtlSec:      worker.options.ttlSec,
					DiskType:    *worker.options.diskType,
					Path:        task.destinationUrlPath + fileName,
				},
				&operation.UploadOption{
					Filename:          fileName + "-" + strconv.FormatInt(i+1, 10),
					WantMd5:           true,
					Cipher:            worker.options.cipher,
					IsInputCompressed: false,
					MimeType:          "",
					PairMap:           nil,
				},
				io.NewSectionReader(f, i*chunkSize, chunkSize),
			)

			if err != nil {
				return fmt.Errorf("upload data %v: %w", fileName, err)
			}
			if uploadResult.Error != "" {
				return fmt.Errorf("upload %v result: %v", fileName, uploadResult.Error)
			}
			chunksChan <- uploadResult.ToPbFileChunk(fileId, i*chunkSize, time.Now().UnixNano())

			fmt.Printf("uploaded %s-%d [%d,%d)\n", fileName, i+1, i*chunkSize, i*chunkSize+int64(uploadResult.Size))
			return nil
		})
	}
	uploadError := uploads.Wait()
	close(chunksChan)

	var chunks []*filer_pb.FileChunk
	for chunk := range chunksChan {
		chunks = append(chunks, chunk)
	}
	// Chunks arrive in completion order, and the ETag hashes them in stored order.
	slices.SortFunc(chunks, func(a, b *filer_pb.FileChunk) int {
		return cmp.Compare(a.Offset, b.Offset)
	})

	if uploadError != nil {
		if len(worker.options.masters) == 0 {
			return fmt.Errorf("upload data %v: %w (cleanup skipped: no masters configured)", fileName, uploadError)
		}
		worker.deleteChunks(chunks)
		return uploadError
	}

	saveManifest := func(reader io.Reader, _ string, offset int64, tsNs int64, size uint64) (*filer_pb.FileChunk, error) {
		return worker.saveDataAsChunk(reader, task.destinationUrlPath+fileName, offset, tsNs, size)
	}
	manifestedChunks, manifestErr := manifestizeCopyChunks(saveManifest, worker.deleteChunks, chunks)
	if manifestErr != nil {
		return fmt.Errorf("create manifest: %w", manifestErr)
	}

	if err := pb.WithGrpcFilerClient(false, worker.signature, worker.filerAddress, worker.options.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		request := &filer_pb.CreateEntryRequest{
			Directory: task.destinationUrlPath,
			Entry: &filer_pb.Entry{
				Name: fileName,
				Attributes: &filer_pb.FuseAttributes{
					Crtime:   time.Now().Unix(),
					Mtime:    time.Now().Unix(),
					Gid:      task.gid,
					Uid:      task.uid,
					FileSize: uint64(task.fileSize),
					FileMode: uint32(task.fileMode),
					Mime:     mimeType,
					TtlSec:   worker.options.ttlSec,
				},
				Chunks: manifestedChunks,
			},
		}

		if err := filer_pb.CreateEntry(context.Background(), client, request); err != nil {
			return fmt.Errorf("update fh: %w", err)
		}
		return nil
	}); err != nil {
		return fmt.Errorf("upload data %v to http://%s%s%s: %w", fileName, worker.filerAddress.ToHttpAddress(), task.destinationUrlPath, fileName, err)
	}

	fmt.Printf("copied %s => http://%s%s%s\n", f.Name(), worker.filerAddress.ToHttpAddress(), task.destinationUrlPath, fileName)

	return nil
}

// chunkCleanupTimeout bounds the best-effort deletes of a failed copy, so a
// stalled master or volume server cannot hold the worker.
var chunkCleanupTimeout = time.Minute

func (worker *FileCopyWorker) deleteChunks(chunks []*filer_pb.FileChunk) {
	if len(worker.options.masters) == 0 {
		return
	}
	var fileIds []string
	for _, chunk := range chunks {
		fileIds = append(fileIds, chunk.GetFileIdString())
	}
	ctx, cancel := context.WithTimeout(context.Background(), chunkCleanupTimeout)
	defer cancel()
	masterFn := func(context.Context) pb.ServerAddress {
		return pb.ServerAddress(worker.options.masters[0])
	}
	operation.DeleteFileIdsWithLookupVolumeId(ctx, worker.options.grpcDialOption, fileIds, false, func(vids []string) (map[string]*operation.LookupResult, error) {
		return operation.LookupVolumeIdsWithContext(ctx, masterFn, worker.options.grpcDialOption, vids)
	})
}

func manifestizeCopyChunks(save filer.SaveDataAsChunkFunctionType, deleteChunks func([]*filer_pb.FileChunk), chunks []*filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
	manifested, err := filer.MaybeManifestize(save, deleteChunks, chunks)
	if err != nil {
		// MaybeManifestize rolls back its own manifests. CreateEntry has not
		// been attempted yet, so the copy still owns all the data chunks.
		deleteChunks(chunks)
		return nil, err
	}
	return manifested, nil
}

// detectMimeType goes by the file name, as the filer does for a file stored
// without a type, and looks at the content when the name says nothing.
func detectMimeType(f *os.File) string {
	if byName := mime.TypeByExtension(filepath.Ext(f.Name())); byName != "" && byName != "application/octet-stream" {
		return byName
	}
	head := make([]byte, 512)
	f.Seek(0, io.SeekStart)
	n, err := f.Read(head)
	if err == io.EOF {
		return ""
	}
	if err != nil {
		fmt.Printf("read head of %v: %v\n", f.Name(), err)
		return ""
	}
	f.Seek(0, io.SeekStart)
	mimeType := http.DetectContentType(head[:n])
	if mimeType == "application/octet-stream" {
		return ""
	}
	return mimeType
}

func (worker *FileCopyWorker) saveDataAsChunk(reader io.Reader, filePath string, offset int64, tsNs int64, _ uint64) (chunk *filer_pb.FileChunk, err error) {
	uploader, uploaderErr := operation.NewUploader()
	if uploaderErr != nil {
		return nil, fmt.Errorf("upload data: %w", uploaderErr)
	}

	finalFileId, uploadResult, flushErr, _ := uploader.UploadWithRetry(
		worker,
		&filer_pb.AssignVolumeRequest{
			Count:       1,
			Replication: *worker.options.replication,
			Collection:  *worker.options.collection,
			TtlSec:      worker.options.ttlSec,
			DiskType:    *worker.options.diskType,
			Path:        filePath,
		},
		&operation.UploadOption{
			WantMd5:           true,
			Cipher:            worker.options.cipher,
			IsInputCompressed: false,
			MimeType:          "",
			PairMap:           nil,
		},
		reader,
	)

	if flushErr != nil {
		return nil, fmt.Errorf("upload data: %w", flushErr)
	}
	if uploadResult.Error != "" {
		return nil, fmt.Errorf("upload result: %v", uploadResult.Error)
	}
	return uploadResult.ToPbFileChunk(finalFileId, offset, tsNs), nil
}

var _ = filer_pb.FilerClient(&FileCopyWorker{})

func (worker *FileCopyWorker) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) (err error) {
	err = pb.WithGrpcFilerClient(streamingMode, worker.signature, worker.filerAddress, worker.options.grpcDialOption, security.FilerAdminToken, func(client filer_pb.SeaweedFilerClient) error {
		return fn(client)
	})

	return
}

func (worker *FileCopyWorker) AdjustedUrl(location *filer_pb.Location) string {
	if *worker.options.volumeServerAccess == "publicUrl" {
		return location.PublicUrl
	}
	return location.Url
}

func (worker *FileCopyWorker) GetDataCenter() string {
	return ""
}
