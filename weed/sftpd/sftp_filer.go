// sftp_filer_refactored.go
package sftpd

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/pkg/sftp"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	filer_pb "github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/security/user"
	weed_server "github.com/seaweedfs/seaweedfs/weed/server"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

const (
	defaultTimeout   = 30 * time.Second
	defaultListLimit = 1000
)

// ==================== Filer RPC Helpers ====================

// callWithClient wraps a gRPC client call with timeout and client creation.
func (fs *SftpServer) callWithClient(streaming bool, fn func(ctx context.Context, client filer_pb.SeaweedFilerClient) error) error {
	return fs.withTimeoutContext(func(ctx context.Context) error {
		return fs.WithFilerClient(streaming, func(client filer_pb.SeaweedFilerClient) error {
			return fn(ctx, client)
		})
	})
}

// getEntry retrieves a single directory entry by path.
func (fs *SftpServer) getEntry(p string) (*filer_pb.Entry, error) {
	dir, name := util.FullPath(p).DirAndName()
	var entry *filer_pb.Entry
	err := fs.callWithClient(false, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		r, err := client.LookupDirectoryEntry(ctx, &filer_pb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			if isNotExistError(err) {
				return os.ErrNotExist
			}
			return err
		}
		if r.Entry == nil {
			return fmt.Errorf("%s not found in %s", name, dir)
		}
		entry = r.Entry
		return nil
	})
	if err != nil {
		if isNotExistError(err) {
			return nil, os.ErrNotExist
		}
		return nil, fmt.Errorf("lookup %s: %w", p, err)
	}
	return entry, nil
}

func isNotExistError(err error) bool {
	return strings.Contains(err.Error(), "not found") ||
		strings.Contains(err.Error(), "no entry is found") ||
		strings.Contains(err.Error(), "file does not exist") ||
		err == os.ErrNotExist
}

// errEntryChanged reports that the path no longer holds the entry an
// update expected.
var errEntryChanged = errors.New("the entry changed")

// updateEntry sends an UpdateEntryRequest for the given entry. With expected
// set, the filer applies it only while the path still holds expected, under
// the path's lock, and it fails with errEntryChanged otherwise.
func (fs *SftpServer) updateEntry(dir string, entry, expected *filer_pb.Entry) error {
	req := &filer_pb.UpdateEntryRequest{Directory: dir, Entry: entry, ExpectedExtended: s3_objectlock.ObjectLockState(entry)}
	if expected != nil {
		req.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
			Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
			ExpectedEntry: expected,
		}}}
	}
	return fs.callWithClient(false, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.UpdateEntry(ctx, req)
		if expected != nil {
			switch status.Code(err) {
			case codes.FailedPrecondition, codes.NotFound:
				return fmt.Errorf("%w: %v", errEntryChanged, err)
			}
		}
		return err
	})
}

// ==================== FilerClient Interface ====================

func (fs *SftpServer) AdjustedUrl(location *filer_pb.Location) string { return location.Url }
func (fs *SftpServer) GetDataCenter() string                          { return fs.dataCenter }
func (fs *SftpServer) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {
	addr := fs.filerAddr.ToGrpcAddress()
	return pb.WithGrpcClient(context.Background(), streamingMode, util.RandomInt32(), func(conn *grpc.ClientConn) error {
		return fn(filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(conn, security.FilerAdminToken)))
	}, addr, false, fs.grpcDialOption)
}
func (fs *SftpServer) withTimeoutContext(fn func(ctx context.Context) error) error {
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	defer cancel()
	return fn(ctx)
}

// ==================== Command Dispatcher ====================

func (fs *SftpServer) dispatchCmd(r *sftp.Request) error {
	if r.Method == "Symlink" || r.Method == "Link" {
		// Answer before resolving paths: for Symlink, Filepath is the raw link
		// target. OP_UNSUPPORTED lets clients fall back.
		glog.V(1).Infof("Dispatch: unsupported %s %s -> %s", r.Method, r.Filepath, r.Target)
		return fmt.Errorf("%s: %w", r.Method, sftp.ErrSSHFxOpUnsupported)
	}
	absPath, err := fs.toAbsolutePath(r.Filepath)
	if err != nil {
		return err
	}
	glog.V(1).Infof("Dispatch: %s %s (absolute: %s)", r.Method, r.Filepath, absPath)
	switch r.Method {
	case "Remove":
		return fs.removeEntry(absPath)
	case "Rename", "PosixRename":
		absTarget, err := fs.toAbsolutePath(r.Target)
		if err != nil {
			return err
		}
		return fs.renameEntry(absPath, absTarget, r.Method == "PosixRename")
	case "Mkdir":
		return fs.makeDir(absPath)
	case "Rmdir":
		return fs.removeDir(absPath)
	case "Setstat":
		attrs := r.Attributes()
		if attrs == nil { // shorter than the flags say
			return fmt.Errorf("setstat %s: %w", r.Filepath, sftp.ErrSSHFxBadMessage)
		}
		if w := fs.openUpload(absPath); w != nil {
			if handled, err := w.setStat(r.AttrFlags(), attrs); handled {
				return err
			}
		}
		return fs.setFileStat(absPath, r.AttrFlags(), attrs)
	default:
		return fmt.Errorf("%s: %w", r.Method, sftp.ErrSSHFxOpUnsupported)
	}
}

// ==================== File Operations ====================

func (fs *SftpServer) readFile(r *sftp.Request) (io.ReaderAt, error) {
	absPath, err := fs.toAbsolutePath(r.Filepath)
	if err != nil {
		return nil, err
	}
	entry, err := fs.checkedEntry(absPath, "read")
	if err != nil {
		return nil, err
	}
	// A folder has no content to read; without this a download of one would
	// silently produce an empty file.
	if entry.IsDirectory {
		return nil, fmt.Errorf("%s is a directory", r.Filepath)
	}
	if entry.Attributes.GetSymlinkTarget() != "" {
		return nil, fmt.Errorf("%s is a symlink: %w", r.Filepath, sftp.ErrSSHFxOpUnsupported)
	}
	ra, _, err := fs.newFileReaderAt(r.Context(), absPath, entry)
	return ra, err
}

func (fs *SftpServer) newFileWriter(r *sftp.Request) (io.WriterAt, error) {
	absPath, err := fs.toAbsolutePath(r.Filepath)
	if err != nil {
		return nil, err
	}
	if err := fs.checkFilePermission(absPath, "write"); err != nil {
		glog.Errorf("Permission denied for %s", absPath)
		return nil, err
	}
	if err := fs.requireParentDir(absPath); err != nil {
		return nil, err
	}
	flags := r.Pflags()
	exclusive := flags.Creat && flags.Excl
	before, err := fs.checkWritable(absPath)
	if err != nil {
		return nil, err
	} else if before == nil && !flags.Creat {
		return nil, &os.PathError{Op: "open", Path: r.Filepath, Err: os.ErrNotExist}
	}
	// Create a temporary file to buffer writes
	tmpFile, err := os.CreateTemp("", "sftp-upload-*")
	if err != nil {
		return nil, fmt.Errorf("failed to create temp file: %w", err)
	}
	// Take the name at open, so a concurrent exclusive create fails.
	if exclusive {
		if err := fs.createEmptyFile(absPath, r.Filepath); err != nil {
			tmpFile.Close()
			os.Remove(tmpFile.Name())
			return nil, err
		}
	}
	// Without O_TRUNC the client writes into the existing file, so start from
	// its current bytes. Past the stored ones it is a hole, kept sparse.
	var existing *filer_pb.Entry
	if !flags.Trunc && !exclusive {
		existing, err = fs.copyExistingContent(absPath, tmpFile)
		if err == nil && existing != nil {
			err = tmpFile.Truncate(int64(filer.FileSize(existing)))
		}
		if err != nil {
			tmpFile.Close()
			os.Remove(tmpFile.Name())
			return nil, err
		}
	}

	p := fs.currentPrincipal()
	if p == nil {
		_ = tmpFile.Close()
		_ = os.Remove(tmpFile.Name())
		return nil, errPermissionDenied
	}
	w := &SeaweedSftpFileWriter{
		fs:          fs,
		req:         r,
		absPath:     absPath,
		tmpFile:     tmpFile,
		permissions: 0644,
		uid:         p.Uid(),
		gid:         p.Gid(),
		offset:      0,
	}
	w.keepFrom = int64(filer.FileSize(existing))
	w.prefixEnd = w.keepFrom
	// Truncating a file with content changes it before any write does.
	w.dropUnsafe = flags.Trunc && filer.FileSize(before) > 0
	w.opened, w.exclusive = before, exclusive
	if flags.Append {
		w.append, w.appendFrom = true, w.keepFrom
	}
	// Copied bytes are uploaded again only once the handle changes them. A
	// read-write open reads them, so whether it may read is decided on the
	// entry they came from. Without read permission it still writes.
	if existing != nil {
		w.dataEnd = storedSize(existing)
		w.skipUploadIfUnchanged = true
		if flags.Read {
			w.readErr = fs.checkEntryPermission(absPath, existing, "read")
		}
	}
	fs.trackUpload(w)
	return w, nil
}

// createEmptyFile fails with os.ErrExist when the name is taken.
func (fs *SftpServer) createEmptyFile(absPath, clientPath string) error {
	dir, name := util.FullPath(absPath).DirAndName()
	now := time.Now().Unix()
	p := fs.currentPrincipal()
	if p == nil {
		return errPermissionDenied
	}
	err := fs.callWithClient(false, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		return filer_pb.CreateEntry(ctx, client, &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry: &filer_pb.Entry{
				Name: name,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    now,
					Crtime:   now,
					FileMode: 0644,
					Uid:      p.Uid(),
					Gid:      p.Gid(),
				},
			},
			OExcl: true,
		})
	})
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		return &os.PathError{Op: "open", Path: clientPath, Err: os.ErrExist}
	}
	return err
}

// checkWritable refuses an upload onto a directory, which the filer would
// redirect to a child, or onto a protected entry. It returns the existing
// file, or nil when there is none.
func (fs *SftpServer) checkWritable(absPath string) (*filer_pb.Entry, error) {
	entry, err := fs.getEntry(absPath)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if entry.IsDirectory {
		return nil, fmt.Errorf("%s is a directory", absPath)
	}
	return entry, fs.checkEntryProtected(absPath, entry)
}

// copyExistingContent writes the file's content up to its last stored byte
// to dst and returns the entry it copied, or nil when there is no file.
func (fs *SftpServer) copyExistingContent(absPath string, dst io.Writer) (*filer_pb.Entry, error) {
	entry, err := fs.getEntry(absPath)
	if err == os.ErrNotExist {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if entry.IsDirectory {
		return nil, nil
	}
	return entry, fs.writeContent(context.Background(), absPath, entry, storedSize(entry), dst)
}

// storedSize is where the file's last stored byte ends. A size set past it,
// as a truncate that grows the file does, stores nothing.
func storedSize(entry *filer_pb.Entry) int64 {
	stored := filer.TotalSize(entry.GetChunks())
	if len(entry.Content) > 0 {
		stored = uint64(len(entry.Content))
	}
	return int64(min(stored, filer.FileSize(entry)))
}

// writeContent writes the first size bytes of the file's logical content to
// dst: inline bytes, then chunks, with zeros for the gaps no chunk stores.
func (fs *SftpServer) writeContent(ctx context.Context, absPath string, entry *filer_pb.Entry, size int64, dst io.Writer) error {
	// Copying ciphertext into a write would store it as plain data and lose
	// the keys' metadata, making the object unreadable through S3 as well.
	if entry.SSEType() != filer_pb.SSEType_NONE {
		return errEncryptedContent
	}
	if len(entry.Content) == 0 && len(entry.GetChunks()) == 0 {
		if isDroppedLocalCopy(entry) {
			return fmt.Errorf("existing content of %s is not readable", absPath)
		}
		return writeZeros(dst, size)
	}
	if size <= 0 {
		return nil
	}
	if len(entry.Content) > 0 {
		content := entry.Content[:min(int64(len(entry.Content)), size)]
		if _, err := dst.Write(content); err != nil {
			return err
		}
		return writeZeros(dst, size-int64(len(content)))
	}
	streamFn, err := filer.PrepareStreamContentWithThrottler(ctx, lookupFileIdFn(filer.LookupFn(fs)), filer.JwtForVolumeServer, entry.GetChunks(), 0, size, 0)
	if err != nil {
		return fmt.Errorf("read existing content of %s: %w", absPath, err)
	}
	if err := streamFn(dst); err != nil {
		return fmt.Errorf("read existing content of %s: %w", absPath, err)
	}
	return nil
}

// lookupFileIdFn adapts a filer LookupFn to the chunk streamer's provider
// interface. PrepareStreamContent fills unstored gaps with zeros, so a sparse
// file's tail survives the copy.
type lookupFileIdFn wdclient.LookupFileIdFunctionType

func (fn lookupFileIdFn) GetLookupFileIdFunction() wdclient.LookupFileIdFunctionType {
	return wdclient.LookupFileIdFunctionType(fn)
}

func writeZeros(w io.Writer, size int64) error {
	zeros := make([]byte, 8192)
	for size > 0 {
		n := int64(len(zeros))
		if size < n {
			n = size
		}
		written, err := w.Write(zeros[:n])
		size -= int64(written)
		if err != nil {
			return err
		}
	}
	return nil
}

func (fs *SftpServer) removeEntry(absPath string) error {
	if err := fs.requireEntry(absPath, false); err != nil {
		return err
	}
	return fs.deleteEntry(absPath, false)
}

// renameEntry moves absPath to absTarget. Without replace an existing target
// is an error, as SSH_FXP_RENAME requires (draft-ietf-secsh-filexfer-02 6.5).
func (fs *SftpServer) renameEntry(absPath, absTarget string, replace bool) error {
	targetDir, _ := util.FullPath(absTarget).DirAndName()
	if err := fs.checkFilePermission(targetDir, "write"); err != nil {
		return err
	}
	if err := fs.checkBackslashRule(absTarget, "write", false); err != nil {
		return err
	}
	srcEntry, err := fs.checkedEntry(absPath, "rename")
	if err != nil {
		return err
	}
	requireAbsentTarget := false
	moved := path.Clean(absPath) != path.Clean(absTarget)
	if moved {
		if err := fs.checkEntryProtected(absPath, srcEntry); err != nil {
			return err
		}
		requireAbsentTarget, err = fs.checkRenameTargetDelete(absTarget, targetDir)
		if err != nil {
			return err
		}
	}
	if err := fs.checkRenameKeepsAcl(absPath, absTarget); err != nil {
		return err
	}
	if err := fs.requireParentDir(absTarget); err != nil {
		return err
	}
	if moved && srcEntry.IsDirectory {
		if err := fs.checkSubtreeProtected(absPath); err != nil {
			return err
		}
	}
	oldDir, oldName := util.FullPath(absPath).DirAndName()
	newDir, newName := util.FullPath(absTarget).DirAndName()
	return fs.callWithClient(false, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		_, err := client.AtomicRenameEntry(ctx, &filer_pb.AtomicRenameEntryRequest{
			OldDirectory: oldDir, OldName: oldName,
			NewDirectory: newDir, NewName: newName,
			// A target that must not be replaced, or that the user may not
			// delete, stays absent: the filer checks it under the rename
			// locks, where a create cannot slip in.
			FailIfTargetExists: !replace || requireAbsentTarget,
			RefuseObjectLocked: true,
		})
		return err
	})
}

// checkRenameTargetDelete enforces delete access where a rename can destroy an
// entry. Overwriting an existing target deletes it, so it needs delete access
// on the target itself. A name that does not exist yet needs no delete check
// unless a configured ACL restricts that name itself: enforcing such an ACL
// even while the entry is absent keeps a concurrent create from slipping a
// protected target under the rename. When the target name simply inherits its
// directory's ACL and the user could not delete an entry there, the rename is
// still allowed for a new name but the caller is told to require the target to
// stay absent, so the filer rejects the overwrite of one created in the gap.
// Lookup failures other than not-found fail closed.
func (fs *SftpServer) checkRenameTargetDelete(absTarget, targetDir string) (requireAbsentTarget bool, err error) {
	if entry, err := fs.getEntry(absTarget); err == nil {
		if err := fs.checkEntryProtected(absTarget, entry); err != nil {
			return false, err
		}
		return false, fs.checkEntryPermission(absTarget, entry, "delete")
	} else if !errors.Is(err, os.ErrNotExist) {
		return false, err
	}
	p := fs.currentPrincipal()
	if p == nil {
		return false, errPermissionDenied
	}
	if p.Superuser() {
		return false, nil
	}
	if matchingAclPrefix(p, absTarget) != matchingAclPrefix(p, targetDir) {
		if !p.Allowed(absTarget, PermDelete, false) {
			glog.V(0).Infof("permission denied for user %s: rename target %s carries a delete-protected ACL", p.Name(), absTarget)
			return false, errPermissionDenied
		}
		return false, nil
	}
	if err := fs.checkFilePermission(absTarget, "delete"); err != nil {
		if errors.Is(err, os.ErrPermission) {
			return true, nil
		}
		return false, err
	}
	return false, nil
}

// matchingAclPrefix returns the longest configured ACL path that applies to p,
// or "" when no configured path covers it.
func matchingAclPrefix(principal user.Principal, p string) string {
	best := ""
	for _, aclPath := range principal.PermissionPaths() {
		cleaned := path.Clean(aclPath)
		if pathWithin(cleaned, p) && len(cleaned) > len(best) {
			best = cleaned
		}
	}
	return best
}

// checkRenameKeepsAcl denies a rename that would move entries to locations
// where ACLs grant the user read, list, write, or delete access the source
// side lacked. It compares the moved root and every configured ACL path under
// either the source or the target (mapped back to the source) so both
// inherited restrictions and deeper destination grants are caught. Entries with
// a backslash in their old or new path can follow a rule that is not on that
// path, so below a moved directory each of them is compared.
func (fs *SftpServer) checkRenameKeepsAcl(absPath, absTarget string) error {
	principal := fs.currentPrincipal()
	if principal == nil {
		return errPermissionDenied
	}
	if principal.Superuser() {
		return nil
	}
	allowed := func(p, perm string, isDir bool) bool {
		return principal.Allowed(p, perm, isDir) && backslashRuleAllows(principal, p, perm, isDir)
	}
	check := func(src string, srcIsDir bool) error {
		dst := path.Join(absTarget, strings.TrimPrefix(src, absPath))
		// A moved directory carries file children whose ACLs resolve with
		// isDirectory=false, where list no longer counts as read. Comparing
		// only the directory shape would miss children gaining read, so a
		// directory is checked in the file shape too.
		shapes := []bool{srcIsDir}
		if srcIsDir {
			shapes = append(shapes, false)
		}
		for _, isDir := range shapes {
			for _, perm := range []string{PermRead, PermList, PermWrite, PermDelete} {
				if !allowed(src, perm, isDir) && allowed(dst, perm, isDir) {
					glog.V(0).Infof("permission denied for user %s: rename of %s to %s would drop the ACL on %s", principal.Name(), absPath, absTarget, src)
					return errPermissionDenied
				}
			}
		}
		return nil
	}
	srcEntry, err := fs.getEntry(absPath)
	if err != nil {
		return err
	}
	if err := check(absPath, srcEntry.IsDirectory); err != nil {
		return err
	}
	ruleBelow := false
	seen := map[string]bool{absPath: true}
	for _, p := range principal.PermissionPaths() {
		cleaned := path.Clean(p)
		for _, dir := range []string{absPath, absTarget} {
			if cleaned != dir && pathWithin(slashPath(dir), slashPath(cleaned)) {
				ruleBelow = true
			}
		}
		var src string
		switch {
		case pathWithin(absPath, cleaned):
			src = cleaned
		case pathWithin(absTarget, cleaned):
			src = path.Join(absPath, strings.TrimPrefix(cleaned, absTarget))
		default:
			continue
		}
		if seen[src] {
			continue
		}
		seen[src] = true
		// A rule only protects an entry that actually moves; a path reserved
		// for a missing child must not block the rename. A lookup error is not
		// proof that the child is missing, so only os.ErrNotExist may skip.
		entry, err := fs.getEntry(src)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return err
		}
		if err := check(src, entry.IsDirectory); err != nil {
			return err
		}
	}
	if !srcEntry.IsDirectory || !ruleBelow {
		return nil
	}
	return fs.withTimeoutContext(func(ctx context.Context) error {
		return filer_pb.TraverseBfs(ctx, fs, util.FullPath(absPath), func(dir util.FullPath, entry *filer_pb.Entry) error {
			if child := string(dir.Child(entry.Name)); strings.Contains(absTarget+child, `\`) {
				return check(child, entry.IsDirectory)
			}
			return nil
		})
	})
}

func (fs *SftpServer) setFileStat(absPath string, flags sftp.FileAttrFlags, attrs *sftp.FileStat) error {
	if flags.Size && attrs.Size > math.MaxInt64 {
		return fmt.Errorf("size %d is out of range", attrs.Size)
	}
	dir, _ := util.FullPath(absPath).DirAndName()
	// The entry is written back whole, chunks included: written over a
	// write that landed since the read, it would drop that write's chunks.
	for attempt := 1; ; attempt++ {
		entry, err := fs.checkedEntry(absPath, "write")
		if err != nil {
			return err
		}
		if err := fs.checkSetStat(absPath, entry, flags, attrs); err != nil {
			return err
		}
		// Resized without its content, a remote-only file reads as zeros to
		// every reader, remote.sync included, so the content is cached first.
		if flags.Size && attrs.Size > 0 && uint64(attrs.Size) != entry.GetAttributes().GetFileSize() && isDroppedLocalCopy(entry) {
			// The filer keeps caching after a timeout, so a retry joins it.
			if err = fs.withTimeoutContext(func(ctx context.Context) error {
				entry, err = fs.downloadRemoteEntry(ctx, absPath)
				return err
			}); err != nil {
				return err
			}
			// the filer returns the path's current entry, which may have
			// been replaced or locked since the checks above
			if err := fs.checkSetStat(absPath, entry, flags, attrs); err != nil {
				return err
			}
		}
		read := proto.Clone(entry).(*filer_pb.Entry)
		// a size change of a file, as every reader but SFTP sees it, or a cut of
		// content those readers serve even when the recorded size stays
		var resized bool
		if flags.Size && !entry.IsDirectory {
			resized = uint64(attrs.Size) != filer.FileSize(entry)
			cut, err := fs.truncateContent(absPath, entry, int64(attrs.Size))
			if err != nil {
				return err
			}
			resized = resized || cut
		}
		applyFileStat(entry, flags, attrs)
		if resized {
			// as truncate(2) and the mount's setattr do, so caches keyed on the
			// mtime drop the old content; times the client sends win
			now := time.Now()
			entry.Attributes.Ctime, entry.Attributes.CtimeNs = now.Unix(), int32(now.Nanosecond())
			if !flags.Acmodtime {
				entry.Attributes.Mtime, entry.Attributes.MtimeNs = now.Unix(), int32(now.Nanosecond())
			}
			filer.ResetResizedDigest(entry)
		}
		err = fs.updateEntry(dir, entry, read)
		if !errors.Is(err, errEntryChanged) || attempt == setFileStatAttempts {
			return err
		}
	}
}

const setFileStatAttempts = 3

func (fs *SftpServer) checkSetStat(absPath string, entry *filer_pb.Entry, flags sftp.FileAttrFlags, attrs *sftp.FileStat) error {
	if err := fs.checkEntryProtected(absPath, entry); err != nil {
		return err
	}
	// A new size is new content, which a read-only location refuses, as it
	// does an upload; so is a cut of inline content past the recorded size.
	if flags.Size && !entry.IsDirectory && (attrs.Size != filer.FileSize(entry) || uint64(len(entry.Content)) > attrs.Size) {
		fc, err := fs.readFilerConf()
		if err != nil {
			return err
		}
		if fc.MatchStorageRule(absPath).ReadOnly {
			glog.V(0).Infof("permission denied for user %s: %s is read-only", fs.principalName(), absPath)
			return errPermissionDenied
		}
	}
	// A new size would cut the ciphertext or pad it with plain zeros.
	if flags.Size && uint64(attrs.Size) != entry.GetAttributes().GetFileSize() && entry.SSEType() != filer_pb.SSEType_NONE {
		return errEncryptedContent
	}
	return fs.checkOwnerStat(entry.GetAttributes(), flags, attrs)
}

// checkOwnerStat refuses what chown(2) and chmod(2) leave to root: another
// owner or group, a setuid or setgid bit on a file of another user, and a
// setgid bit on a file of another group.
func (fs *SftpServer) checkOwnerStat(stored *filer_pb.FuseAttributes, flags sftp.FileAttrFlags, attrs *sftp.FileStat) error {
	p := fs.currentPrincipal()
	if p == nil {
		return errPermissionDenied
	}
	if p.Superuser() {
		return nil
	}
	if flags.UidGid && (attrs.UID != stored.GetUid() || attrs.GID != stored.GetGid()) {
		return errPermissionDenied
	}
	added := attrs.FileMode() & (os.ModeSetuid | os.ModeSetgid) &^ os.FileMode(stored.GetFileMode())
	if flags.Permissions && added != 0 && p.Uid() != stored.GetUid() {
		return errPermissionDenied
	}
	if flags.Permissions && added&os.ModeSetgid != 0 && p.Gid() != stored.GetGid() {
		return errPermissionDenied
	}
	return nil
}

// truncateContent cuts entry's inline content and chunks to size, as the
// mount's setattr does. Lowering only the recorded size would leave the cut
// bytes in place: the filer, S3 and mount still serve them, a non-truncating
// open copies them back, and they return as data when the file grows again.
// Like chunks, inline content past the recorded size is data to the filer,
// so only what lies past size is cut. cut reports whether any content was.
func (fs *SftpServer) truncateContent(absPath string, entry *filer_pb.Entry, size int64) (cut bool, err error) {
	held := len(entry.Content) > 0 || filer.FileSize(entry) > 0
	if int64(len(entry.Content)) > size {
		if entry.Content = entry.Content[:size]; size == 0 {
			entry.Content = nil
		}
		cut = true
	}
	if size == 0 && held {
		entry.ClearSSE()
	}
	if uint64(size) >= filer.FileSize(entry) || len(entry.GetChunks()) == 0 {
		return cut, nil
	}
	ctx, cancel := context.WithTimeout(context.Background(), defaultTimeout)
	defer cancel()
	chunks, err := filer.TruncateChunks(entry.GetChunks(), size, func(manifest *filer_pb.FileChunk) ([]*filer_pb.FileChunk, error) {
		if fs.downloads == nil {
			return nil, errors.New("chunk lookups are not set up")
		}
		fc := fs.downloads.filerClient
		return filer.ResolveOneChunkManifest(ctx, fc.GetLookupFileIdFunction(), manifest, fc)
	})
	if err != nil {
		return false, fmt.Errorf("truncate %s: %w", absPath, err)
	}
	entry.Chunks = chunks
	return true, nil
}

func applyFileStat(entry *filer_pb.Entry, flags sftp.FileAttrFlags, attrs *sftp.FileStat) {
	if flags.Permissions {
		// chmod sends only permission bits: keep the stored type bits, or a
		// folder would turn into a file and the filer refuses the update.
		const changeable = os.ModePerm | os.ModeSetuid | os.ModeSetgid | os.ModeSticky
		stored := os.FileMode(entry.Attributes.FileMode)
		entry.Attributes.FileMode = uint32(stored&^changeable | attrs.FileMode()&changeable)
	}
	if flags.UidGid {
		entry.Attributes.Uid = uint32(attrs.UID)
		entry.Attributes.Gid = uint32(attrs.GID)
	}
	if flags.Acmodtime {
		entry.Attributes.Mtime = int64(attrs.Mtime)
		entry.Attributes.MtimeNs = 0
	}
	if flags.Size {
		if size := uint64(attrs.Size); size != entry.Attributes.FileSize {
			entry.Attributes.FileSize = size
			// the stored MD5 described the old content
			entry.ClearContentDigest()
			if size == 0 {
				entry.MarkRemoteCut()
			}
		}
	}
}

// ==================== Directory Operations ====================

func (fs *SftpServer) listDir(r *sftp.Request) (sftp.ListerAt, error) {
	if r.Method != "List" && r.Method != "Stat" && r.Method != "Lstat" {
		return nil, fmt.Errorf("%s: %w", r.Method, sftp.ErrSSHFxOpUnsupported)
	}
	absPath, err := fs.toAbsolutePath(r.Filepath)
	if err != nil {
		return nil, err
	}
	if r.Method == "Stat" || r.Method == "Lstat" {
		w := fs.openUpload(absPath)
		entry, err := fs.getEntry(absPath)
		// A new file is stored on close, but its open handle already has it:
		// sshfs stats the path before create(2) returns.
		isNew := errors.Is(err, os.ErrNotExist) && w != nil && w.opened == nil && !w.exclusive
		if isNew {
			entry, err = &filer_pb.Entry{Name: path.Base(absPath), Attributes: &filer_pb.FuseAttributes{Mtime: time.Now().Unix(), Uid: w.uid, Gid: w.gid}}, nil
		}
		if err == nil && w != nil && !entry.IsDirectory {
			var filled bool
			if filled, err = w.stat(entry); err == nil && isNew && !filled {
				// closed since the lookup, or an unchanged copy Close skips
				entry, err = fs.getEntry(absPath)
			}
		}
		// Decide on the entry returned, which a new upload's stat made up or
		// found stored once it closed.
		if err == nil {
			err = fs.checkEntryPermission(absPath, entry, "list")
		} else if errors.Is(err, os.ErrNotExist) {
			if denied := fs.checkFilePermission(absPath, "list"); denied != nil {
				err = denied
			}
		}
		if err != nil {
			return nil, err
		}
		fi := &EnhancedFileInfo{FileInfo: FileInfoFromEntry(entry), uid: entry.Attributes.Uid, gid: entry.Attributes.Gid}
		return listerat([]os.FileInfo{fi}), nil
	}
	if err := fs.checkFilePermission(absPath, "list"); err != nil {
		return nil, err
	}
	return fs.listAllPages(absPath)
}

func (fs *SftpServer) listAllPages(dirPath string) (sftp.ListerAt, error) {
	var all []os.FileInfo
	last := ""
	for {
		page, lastName, received, err := fs.fetchDirectoryPage(dirPath, last)
		if err != nil {
			return nil, err
		}
		// The filer lists a missing directory, or a file, as empty; look it up
		// only then so a listing doesn't pay for an extra lookup.
		if received == 0 && last == "" {
			if err := fs.requireEntry(dirPath, true); err != nil {
				return nil, err
			}
		}
		all = append(all, page...)
		if received < defaultListLimit {
			break
		}
		last = lastName
	}
	return listerat(all), nil
}

// fetchDirectoryPage returns the entries the user may list, plus the last name and count the filer sent.
func (fs *SftpServer) fetchDirectoryPage(dirPath, start string) ([]os.FileInfo, string, int, error) {
	var list []os.FileInfo
	lastName := ""
	received := 0
	err := fs.callWithClient(true, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		stream, err := client.ListEntries(ctx, &filer_pb.ListEntriesRequest{Directory: dirPath, StartFromFileName: start, Limit: defaultListLimit})
		if err != nil {
			return err
		}
		for {
			r, err := stream.Recv()
			if err == io.EOF {
				break
			}
			if err != nil {
				return err
			}
			if r.Entry == nil {
				continue
			}
			received++
			lastName = r.Entry.Name
			p := path.Join(dirPath, r.Entry.Name)
			if err := fs.checkEntryPermission(p, r.Entry, "list"); err != nil {
				continue
			}
			list = append(list, &EnhancedFileInfo{FileInfo: FileInfoFromEntry(r.Entry), uid: r.Entry.Attributes.Uid, gid: r.Entry.Attributes.Gid})
		}
		return nil
	})
	return list, lastName, received, err
}

// makeDir creates a new directory with proper permissions.
func (fs *SftpServer) makeDir(absPath string) error {
	p := fs.currentPrincipal()
	if p == nil {
		return fmt.Errorf("cannot create directory: no user info")
	}
	dir, name := util.FullPath(absPath).DirAndName()
	if err := fs.checkFilePermission(dir, "write"); err != nil {
		return err
	}
	if err := fs.requireParentDir(absPath); err != nil {
		return err
	}
	if entry, err := fs.checkedEntry(absPath, "write"); entry != nil {
		return os.ErrExist
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	// default mode and ownership
	err := filer_pb.MkdirExclusive(context.Background(), fs, string(dir), name, func(entry *filer_pb.Entry) {
		mode := uint32(0755 | os.ModeDir)
		// Defensive check: all paths should be under HomeDir after toAbsolutePath translation
		if absPath == p.HomeDir() || strings.HasPrefix(absPath, p.HomeDir()+"/") {
			mode = uint32(0700 | os.ModeDir)
		}
		entry.Attributes.FileMode = mode
		entry.Attributes.Uid = p.Uid()
		entry.Attributes.Gid = p.Gid()
		now := time.Now().Unix()
		entry.Attributes.Crtime = now
		entry.Attributes.Mtime = now
		if entry.Extended == nil {
			entry.Extended = make(map[string][]byte)
		}
		entry.Extended["creator"] = []byte(p.Name())
	})
	if errors.Is(err, filer_pb.ErrEntryAlreadyExists) {
		return os.ErrExist
	}
	return err
}

// requireParentDir returns os.ErrNotExist unless the parent of absPath is a directory,
// so mkdir and uploads don't create missing folders on the way.
func (fs *SftpServer) requireParentDir(absPath string) error {
	dir, _ := util.FullPath(absPath).DirAndName()
	if dir == "/" {
		return nil
	}
	entry, err := fs.getEntry(dir)
	if err != nil {
		return err
	}
	if !entry.IsDirectory {
		return os.ErrNotExist
	}
	return nil
}

// removeDir deletes a directory.
func (fs *SftpServer) removeDir(absPath string) error {
	if err := fs.requireEntry(absPath, true); err != nil {
		return err
	}
	return fs.deleteEntry(absPath, false)
}

// requireEntry fails unless absPath exists and is a directory exactly when
// isDir is set (rm takes files, rmdir directories), with the errors OpenSSH's
// sftp-server gives: no such file for a missing path or rmdir of a file.
func (fs *SftpServer) requireEntry(absPath string, isDir bool) error {
	entry, err := fs.getEntry(absPath)
	if err != nil {
		return err
	}
	if isDir && !entry.IsDirectory {
		return os.ErrNotExist
	}
	if !isDir && entry.IsDirectory {
		return fmt.Errorf("%s is a directory", absPath)
	}
	return nil
}

// putFile uploads the file, then sets the owner to user and applies stats,
// the attributes a client set while the upload buffered.
func (fs *SftpServer) putFile(filepath string, reader io.Reader, principal user.Principal, mode os.FileMode, stats []fileStat) error {
	// Escape the path so a "?" in the filename cannot inject filer query commands like cp.from/mv.from.
	query := url.Values{"mode": {strconv.FormatUint(uint64(mode.Perm()), 8)}, "refuseObjectLocked": {"true"}}
	uploadUrl := (&url.URL{Scheme: "http", Host: fs.filerAddr.ToHttpAddress(), Path: filepath, RawQuery: query.Encode()}).String()
	// Let the global HTTP client normalize the scheme to https:// when TLS is configured
	normalizedUrl, err := util_http.NormalizeUrl(uploadUrl)
	if err != nil {
		return fmt.Errorf("normalize upload url %q: %w", uploadUrl, err)
	}
	uploadUrl = normalizedUrl

	// Compute MD5 while uploading
	hash := util.NewMd5()
	body := io.TeeReader(reader, hash)

	// We can skip ContentLength if unknown (chunked transfer encoding)
	req, err := http.NewRequest(http.MethodPut, uploadUrl, body)
	if err != nil {
		return fmt.Errorf("create request: %w", err)
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	if err := fs.applyBucketDefaultRetention(filepath, req.Header); err != nil {
		return err
	}

	uploadId := uuid.NewString()
	setsStat := principal != nil || len(stats) > 0
	if setsStat {
		req.Header.Set(extUploadIdKey, uploadId)
	}

	if jwt := util_http.JwtForFilerServer(true); jwt != "" {
		req.Header.Set("Authorization", security.BearerPrefix+jwt)
	}

	resp, err := util_http.Do(req)
	if err != nil {
		return fmt.Errorf("upload to filer: %w", err)
	}
	defer resp.Body.Close()

	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return fmt.Errorf("read response: %w", err)
	}

	if resp.StatusCode == http.StatusForbidden {
		glog.V(0).Infof("permission denied for user %s: the filer refuses to overwrite %s: %s", fs.principalName(), filepath, respBody)
		return errPermissionDenied
	}
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusCreated {
		return fmt.Errorf("upload failed with status %d: %s", resp.StatusCode, string(respBody))
	}

	var result weed_server.FilerPostResult
	if err := json.Unmarshal(respBody, &result); err != nil {
		return fmt.Errorf("parse response: %w", err)
	}
	if result.Error != "" {
		return fmt.Errorf("filer error: %s", result.Error)
	}
	if setsStat {
		err := fs.setUploadedStat(filepath, uploadId, principal, stats)
		if err != nil && len(stats) > 0 {
			return fmt.Errorf("set attributes of %s: %w", filepath, err)
		}
		if err != nil {
			// Log the error but don't fail the whole operation
			glog.Errorf("Failed to update file ownership for %s: %v", filepath, err)
		}
	}

	return nil
}

const setUploadedStatAttempts = 10

// extUploadIdKey marks the entry of an upload until its attributes are set. The
// filer stores headers that start with Seaweed-; one with ExtAmzPrefix would
// make the file an S3 object, whose TTL counts from its mtime.
const extUploadIdKey = needle.PairNamePrefix + "X-Sftp-Upload-Id"

// setUploadedStat sets the owner and the attributes of the upload uploadId that
// the filer has stored. The entry is written back whole, so it is read again if
// it changed since the read, by a legal hold for one. A file that replaced the
// upload is left alone; a filer that does not show the upload yet is asked again.
func (fs *SftpServer) setUploadedStat(absPath, uploadId string, principal user.Principal, stats []fileStat) error {
	dir, _ := util.FullPath(absPath).DirAndName()
	for attempt := 1; ; attempt++ {
		entry, err := fs.getEntry(absPath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return err
		}
		if err != nil || string(entry.Extended[extUploadIdKey]) != uploadId {
			stored, askErr := fs.ownerHoldsUpload(absPath, uploadId)
			if askErr != nil {
				return askErr
			}
			if !stored {
				return err
			}
			err = errUploadNotShown
		} else {
			read := proto.Clone(entry).(*filer_pb.Entry)
			delete(entry.Extended, extUploadIdKey)
			if principal != nil {
				entry.Attributes.Uid = principal.Uid()
				entry.Attributes.Gid = principal.Gid()
			}
			for _, st := range stats {
				applyFileStat(entry, st.flags, st.attrs)
			}
			if err = fs.updateEntry(dir, entry, read); !errors.Is(err, errEntryChanged) {
				return err
			}
		}
		if attempt == setUploadedStatAttempts {
			return err
		}
		time.Sleep(time.Duration(attempt) * 10 * time.Millisecond)
	}
}

var errUploadNotShown = errors.New("the filer does not show the upload yet")

// ownerHoldsUpload asks the filer that owns the writes of absPath whether the
// path still holds the upload. Another filer may not have replayed it yet.
func (fs *SftpServer) ownerHoldsUpload(absPath, uploadId string) (held bool, err error) {
	err = fs.callWithClient(false, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		resp, err := client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:  absPath,
			RouteKey: s3_constants.ObjectWriteRouteKeyPrefix + absPath,
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind:     filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL,
				ExtKey:   extUploadIdKey,
				ExtValue: uploadId,
			}}},
		})
		if err != nil {
			return err
		}
		held = resp.ErrorCode == filer_pb.FilerError_PRECONDITION_FAILED
		if resp.Error != "" && !held {
			return errors.New(resp.Error)
		}
		return nil
	})
	return held, err
}

// applyBucketDefaultRetention gives a new object its bucket's default Object
// Lock retention, as an S3 PutObject would.
func (fs *SftpServer) applyBucketDefaultRetention(absPath string, header http.Header) error {
	if fs.bucketsDir == "" {
		return nil
	}
	root := strings.TrimSuffix(path.Clean("/"+fs.bucketsDir), "/")
	rel, inBuckets := strings.CutPrefix(absPath, root+"/")
	bucket, _, isObject := strings.Cut(rel, "/")
	if !inBuckets || !isObject || bucket == "" {
		return nil
	}
	bucketEntry, err := fs.getEntry(root + "/" + bucket)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("read bucket %s: %w", bucket, err)
	}
	if mode, retainUntil, ok := s3_objectlock.DefaultRetention(bucketEntry, time.Now()); ok {
		header.Set(s3_constants.ExtObjectLockModeKey, mode)
		header.Set(s3_constants.ExtRetentionUntilDateKey, strconv.FormatInt(retainUntil.Unix(), 10))
	}
	return nil
}

// ==================== Common Arguments Helpers ====================

func FileInfoFromEntry(e *filer_pb.Entry) FileInfo {
	return FileInfo{name: e.Name, size: int64(e.Attributes.FileSize), mode: os.FileMode(e.Attributes.FileMode), modTime: time.Unix(e.Attributes.Mtime, 0), isDir: e.IsDirectory}
}

// checkedEntry looks up p and decides perm on the entry found there, so a
// symlink is judged as itself, wherever it points.
func (fs *SftpServer) checkedEntry(p string, perm string) (*filer_pb.Entry, error) {
	entry, err := fs.getEntry(p)
	if err == nil {
		err = fs.checkEntryPermission(p, entry, perm)
	} else if errors.Is(err, os.ErrNotExist) {
		if denied := fs.checkFilePermission(p, perm); denied != nil {
			err = denied
		}
	}
	return entry, err
}

func (fs *SftpServer) deleteEntry(p string, recursive bool) error {
	entry, err := fs.checkedEntry(p, "delete")
	if err != nil {
		return err
	}
	if err := fs.checkEntryProtected(p, entry); err != nil {
		return err
	}
	dir, name := util.FullPath(p).DirAndName()
	return fs.callWithClient(false, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		r, err := client.DeleteEntry(ctx, &filer_pb.DeleteEntryRequest{Directory: dir, Name: name, IsDeleteData: true, IsRecursive: recursive, ExpectedExtended: s3_objectlock.ObjectLockState(entry), RefuseObjectLocked: true})
		if status.Code(err) == codes.FailedPrecondition {
			// protected since it was looked up
			if entry, lookupErr := fs.getEntry(p); lookupErr == nil {
				if denied := fs.checkEntryProtected(p, entry); denied != nil {
					return denied
				}
			}
		}
		if err != nil {
			return err
		}
		if r.Error != "" {
			return fmt.Errorf("%s", r.Error)
		}
		return nil
	})
}

// checkEntryProtected refuses to change an entry that the S3 API or the filer
// HTTP API would refuse to change: one under an active Object Lock or WORM.
func (fs *SftpServer) checkEntryProtected(p string, entry *filer_pb.Entry) error {
	if string(entry.Extended[s3_constants.ExtDeleteMarkerKey]) != "true" && s3_objectlock.EntryHasActiveLock(entry, time.Now()) {
		glog.V(0).Infof("permission denied for user %s: %s is under Object Lock", fs.principalName(), p)
		return errPermissionDenied
	}
	if entry.WormEnforcedAtTsNs == 0 {
		return nil
	}
	fc, err := fs.readFilerConf()
	if err != nil {
		return err
	}
	if fc.WormEnforced(p, entry.WormEnforcedAtTsNs) {
		glog.V(0).Infof("permission denied for user %s: %s is write-once", fs.principalName(), p)
		return errPermissionDenied
	}
	return nil
}

// checkSubtreeProtected refuses to move a directory that a WORM rule covers
// or that holds an object under Object Lock, since every descendant moves.
func (fs *SftpServer) checkSubtreeProtected(dir string) error {
	fc, err := fs.readFilerConf()
	if err != nil {
		return err
	}
	if fc.IntersectsWorm(dir) {
		glog.V(0).Infof("permission denied for user %s: %s intersects a WORM rule", fs.principalName(), dir)
		return errPermissionDenied
	}
	var locked bool
	if err := fs.callWithClient(true, func(ctx context.Context, client filer_pb.SeaweedFilerClient) error {
		locked, err = s3_objectlock.HasObjectsWithActiveLocks(ctx, client, dir)
		return err
	}); err != nil {
		return err
	}
	if locked {
		glog.V(0).Infof("permission denied for user %s: %s holds objects under Object Lock", fs.principalName(), dir)
		return errPermissionDenied
	}
	return nil
}

func (fs *SftpServer) readFilerConf() (fc *filer.FilerConf, err error) {
	err = fs.withTimeoutContext(func(ctx context.Context) error {
		fc, err = filer.ReadFilerConfFromClient(ctx, fs, lookupFileIdFn(filer.LookupFn(fs)))
		return err
	})
	return fc, err
}

// ==================== Custom Types ====================

type EnhancedFileInfo struct {
	FileInfo
	uid uint32
	gid uint32
}

// Uid and Gid implement sftp.FileInfoUidGid, so stat and listings report the
// owner stored in the filer.
func (fi *EnhancedFileInfo) Uid() uint32 { return fi.uid }

func (fi *EnhancedFileInfo) Gid() uint32 { return fi.gid }

func (fs *SftpServer) checkFilePermission(filepath string, permissions string) error {
	return fs.CheckFilePermission(filepath, permissions)
}
