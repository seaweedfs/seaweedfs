package command

import (
	"context"
	"crypto/rand"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"

	"google.golang.org/grpc"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/grace"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

var (
	d DownloadOptions

	stagedDownloads     = map[string]*os.File{}
	stagedDownloadsLock sync.Mutex
	stagedDownloadHook  sync.Once
)

type DownloadOptions struct {
	master *string
	server *string // deprecated, for backward compatibility
	dir    *string
}

func init() {
	cmdDownload.Run = runDownload // break init cycle
	d.master = cmdDownload.Flag.String("master", "localhost:9333", "SeaweedFS master location")
	d.server = cmdDownload.Flag.String("server", "", "SeaweedFS master location (deprecated, use -master instead)")
	d.dir = cmdDownload.Flag.String("dir", ".", "Download the whole folder recursively if specified.")
}

var cmdDownload = &Command{
	UsageLine: "download -master=localhost:9333 -dir=one_directory fid1 [fid2 fid3 ...]",
	Short:     "download files by file id",
	Long: `download files by file id.

  Usually you just need to use curl to lookup the file's volume server, and then download them directly.
  This download tool combine the two steps into one.

  What's more, if you use "weed upload -maxMB=..." option to upload a big file divided into chunks, you can
  use this tool to download the chunks and merge them automatically.

  Choose a writable directory. Downloads need permission to create and rename files
  in the destination directory, including when following a symbolic link.
  Replacing a file owned by another user or group may require permission to
  restore its ownership. On Windows, the staged file must have the same owner,
  group and DACL as the destination. On macOS and BSD, use a private directory
  for sensitive downloads because replacement does not preserve file-specific ACLs.
  A successful download replaces the directory entry. Other hard links and open
  file descriptors keep the old contents. Reopen the downloaded path to read the
  new file, and coordinate writers to avoid concurrent replacements.

  `,
}

func runDownload(cmd *Command, args []string) bool {
	util.LoadSecurityConfiguration()
	grpcDialOption := security.LoadClientTLS(util.GetViper(), "grpc.client")

	// Backward compatibility: if -server is provided, use it
	masterServer := *d.master
	if *d.server != "" {
		masterServer = *d.server
	}

	*d.dir = util.ResolvePath(*d.dir)
	for _, fid := range args {
		if e := downloadToFile(func(_ context.Context) pb.ServerAddress { return pb.ServerAddress(masterServer) }, grpcDialOption, fid, *d.dir); e != nil {
			fmt.Println("Download Error: ", fid, e)
			SetCommandExitStatus(1)
		}
	}
	return true
}

func downloadToFile(masterFn operation.GetMasterFn, grpcDialOption grpc.DialOption, fileId, saveDir string) error {
	fileUrl, _, lookupError := operation.LookupFileId(masterFn, grpcDialOption, fileId)
	if lookupError != nil {
		return lookupError
	}
	filename, header, rc, err := util_http.DownloadFile(fileUrl, readJwt(fileId))
	if err != nil {
		return err
	}
	defer util_http.CloseResponse(rc)
	// Only the legacy filename= marker identifies a chunk list. The decoded
	// output name may be empty or come from filename* instead.
	_, legacyName, _ := strings.Cut(header.Get("Content-Disposition"), "filename=")
	legacyBase := filepath.Base(strings.Trim(legacyName, `"`))
	isFileList := strings.HasSuffix(legacyBase, "-list")
	if isFileList {
		filename = strings.TrimSuffix(filename, "-list")
	}
	if !filepath.IsLocal(filename) || filename == "." {
		filename = fileId
	}
	return saveDownload(saveDir, filename, fileId, func(f *os.File) error {
		if !isFileList {
			_, err := io.Copy(f, rc.Body)
			return err
		}
		content, err := io.ReadAll(rc.Body)
		if err != nil {
			return err
		}
		for _, partId := range strings.Split(string(content), "\n") {
			_, part, err := fetchContent(masterFn, grpcDialOption, partId)
			if err != nil {
				return err
			}
			if _, err := f.Write(part); err != nil {
				return err
			}
		}
		return nil
	})
}

type downloadTarget struct {
	name       string
	info       os.FileInfo // nil for a new file, as is current
	current    *os.File
	stagedName string
	staged     *os.File
}

// saveDownload writes to fallback when name cannot be opened in saveDir.
func saveDownload(saveDir, name, fallback string, write func(*os.File) error) error {
	root, err := os.OpenRoot(filepath.Clean(saveDir))
	if err != nil {
		return err
	}
	defer root.Close()
	target, err := openDownloadTarget(root, name)
	if err != nil && name != fallback {
		target, err = openDownloadTarget(root, fallback)
	}
	if err != nil {
		return err
	}
	f := target.staged
	defer removeStagedDownload(f)
	if target.info == nil {
		err = write(f)
	} else {
		err = writeReplacement(target.current, target.info, f, write)
	}
	if closeErr := f.Close(); err == nil {
		err = closeErr
	}
	if err != nil {
		return err
	}
	// Check again after the transfer. Rename itself is not a compare-and-swap.
	latest, err := root.Lstat(target.name)
	if err != nil && !os.IsNotExist(err) {
		return err
	}
	if !sameDownloadTarget(target.info, latest) {
		return fmt.Errorf("download target %s changed during download", target.name)
	}
	return root.Rename(target.stagedName, target.name)
}

func openDownloadTarget(root *os.Root, name string) (*downloadTarget, error) {
	name, info, err := resolveDownloadTarget(root, name)
	if err != nil {
		return nil, err
	}
	target := &downloadTarget{name: name, info: info}
	// New downloads use the process umask. Restore existing permissions after writing.
	mode := os.ModePerm
	if info != nil {
		if !info.Mode().IsRegular() {
			return nil, fmt.Errorf("download target %s is not a regular file", name)
		}
		mode = 0600
		// Rename only checks directory permissions. Check the file without truncating it.
		if target.current, err = root.OpenFile(name, os.O_WRONLY, 0); err != nil {
			return nil, err
		}
	}
	dir, _ := filepath.Split(name)
	target.stagedName = dir + ".download-" + rand.Text()
	if target.staged, err = createStagedDownload(root, target.stagedName, mode); err != nil {
		if target.current != nil {
			target.current.Close()
		}
		return nil, err
	}
	return target, nil
}

// resolveDownloadTarget follows links, so that the rename replaces the file
// and not the link to it.
func resolveDownloadTarget(root *os.Root, name string) (string, os.FileInfo, error) {
	for range 40 {
		info, err := root.Lstat(name)
		if os.IsNotExist(err) {
			return name, nil, nil
		}
		if err != nil || info.Mode()&os.ModeSymlink == 0 {
			return name, info, err
		}
		// This fails for a link that dangles, loops or leaves the root.
		if _, err = root.Stat(name); err != nil {
			return "", nil, err
		}
		link, err := root.Readlink(name)
		if err != nil {
			return "", nil, err
		}
		// Not filepath.Join: a ".." must apply after links in dir are followed.
		dir, _ := filepath.Split(name)
		name = dir + link
	}
	return "", nil, fmt.Errorf("too many links at download target %s", name)
}

// An interrupt exits without running deferred calls. The hook keeps the lock,
// so no new file is staged after it starts.
func createStagedDownload(root *os.Root, name string, mode os.FileMode) (*os.File, error) {
	stagedDownloadHook.Do(func() {
		grace.OnInterrupt(func() {
			stagedDownloadsLock.Lock()
			for _, f := range stagedDownloads {
				// Windows cannot remove a file that is still open.
				f.Close()
				os.Remove(f.Name())
			}
		})
	})
	stagedDownloadsLock.Lock()
	defer stagedDownloadsLock.Unlock()
	f, err := root.OpenFile(name, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err == nil {
		stagedDownloads[f.Name()] = f
	}
	return f, err
}

func removeStagedDownload(f *os.File) {
	stagedDownloadsLock.Lock()
	defer stagedDownloadsLock.Unlock()
	if err := os.Remove(f.Name()); err == nil || os.IsNotExist(err) {
		delete(stagedDownloads, f.Name())
	}
}

func sameDownloadTarget(before, after os.FileInfo) bool {
	if before == nil || after == nil {
		return before == after
	}
	return os.SameFile(before, after) && before.Mode() == after.Mode() &&
		before.Size() == after.Size() && before.ModTime().Equal(after.ModTime()) &&
		sameDownloadMetadata(before, after)
}

func writeReplacement(current *os.File, info os.FileInfo, f *os.File, write func(*os.File) error) error {
	err := checkDownloadAccess(current, f)
	if err == nil {
		err = write(f)
	}
	if err == nil {
		err = restoreDownloadAccess(current, f, info)
	}
	if closeErr := current.Close(); err == nil {
		err = closeErr
	}
	return err
}

func restoreDownloadAccess(current, f *os.File, info os.FileInfo) error {
	latest, err := current.Stat()
	if err != nil {
		return err
	}
	if !sameDownloadTarget(info, latest) {
		return fmt.Errorf("download target %s changed during download", current.Name())
	}
	staged, err := f.Stat()
	if err != nil {
		return err
	}
	uid, gid := util.GetFileUidGid(info)
	newUID, newGID := util.GetFileUidGid(staged)
	if uid != newUID || gid != newGID {
		if err := f.Chown(int(uid), int(gid)); err != nil {
			return err
		}
	}
	if err := copyDownloadACL(current, f); err != nil {
		return err
	}
	return f.Chmod(info.Mode() & (os.ModePerm | os.ModeSticky))
}

// readJwt is the token for reading fileId where jwt.signing.read is set. A
// volume server checks it against the id without its extension and "_n" suffix.
func readJwt(fileId string) string {
	if dot := strings.LastIndex(fileId, "."); dot > 0 {
		fileId = fileId[:dot]
	}
	if sep := strings.LastIndex(fileId, "_"); sep > 0 {
		fileId = fileId[:sep]
	}
	return filer.JwtForVolumeServer(fileId)
}

func fetchContent(masterFn operation.GetMasterFn, grpcDialOption grpc.DialOption, fileId string) (filename string, content []byte, e error) {
	fileUrl, _, lookupError := operation.LookupFileId(masterFn, grpcDialOption, fileId)
	if lookupError != nil {
		return "", nil, lookupError
	}
	var rc *http.Response
	if filename, _, rc, e = util_http.DownloadFile(fileUrl, readJwt(fileId)); e != nil {
		return "", nil, e
	}
	defer util_http.CloseResponse(rc)
	content, e = io.ReadAll(rc.Body)
	return
}
