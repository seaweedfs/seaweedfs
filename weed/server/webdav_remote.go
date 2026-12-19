package weed_server

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"os"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

// isDroppedLocalCopy reports an entry whose content only its remote object
// holds, as SFTP's reader tells it apart. A truncate drops the local chunks
// too but moves the size off the object's, as filer.remote.sync tells them
// apart, and then reads as zeros.
func isDroppedLocalCopy(entry *filer_pb.Entry) bool {
	return !filer.HasData(entry) && entry.IsInRemoteOnly() && entry.GetAttributes().GetFileSize() == uint64(entry.RemoteEntry.RemoteSize)
}

// remoteCacheError marks a failure downloading a remote-only file during Read
// so a staged COPY can answer with remoteFailureStatus instead of a plain 500.
type remoteCacheError struct{ err error }

func (e remoteCacheError) Error() string { return e.err.Error() }
func (e remoteCacheError) Unwrap() error { return e.err }

// cacheRemoteContent has the filer copy content only a remote store holds
// into the cluster, as a mount's and SFTP's reads do, and returns the cached
// entry. Without it the entry has no chunks to read and reads as zeros.
func (fs *WebDavFileSystem) cacheRemoteContent(ctx context.Context, fullPath string, entry *filer_pb.Entry) (*filer_pb.Entry, error) {
	dir, name := util.FullPath(fullPath).DirAndName()
	var cached *filer_pb.Entry
	err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		resp, err := client.CacheRemoteObjectToLocalCluster(ctx, &filer_pb.CacheRemoteObjectToLocalClusterRequest{Directory: dir, Name: name})
		cached = resp.GetEntry()
		return err
	})
	if err != nil {
		return nil, remoteCacheError{fmt.Errorf("download %s from its remote store: %w", fullPath, err)}
	}
	if cached == nil {
		return nil, remoteCacheError{fmt.Errorf("content of %s is not readable", fullPath)}
	}
	// The filer returns the path's current entry, which S3 may have replaced
	// with an encrypted object since the lookup.
	if cached.SSEType() != filer_pb.SSEType_NONE {
		return nil, errEncryptedContent
	}
	if !filer.HasData(cached) {
		return nil, remoteCacheError{fmt.Errorf("content of %s is not readable", fullPath)}
	}
	// A newer remote object can have replaced the one looked up; its bytes
	// would not match the size and ETag already answered for this read.
	if !sameRemoteObject(entry, cached) || filer.FileSize(cached) != filer.FileSize(entry) {
		return nil, remoteCacheError{fmt.Errorf("%s changed while its content was downloaded", fullPath)}
	}
	return cached, nil
}

// sameRemoteObject reports whether two entries describe the same remote
// object generation, as the S3 gateway compares them.
func sameRemoteObject(src, cached *filer_pb.Entry) bool {
	srcRemote, cachedRemote := src.GetRemoteEntry(), cached.GetRemoteEntry()
	if srcRemote == nil || cachedRemote == nil {
		return srcRemote == cachedRemote
	}
	return srcRemote.RemoteETag == cachedRemote.RemoteETag &&
		srcRemote.RemoteMtime == cachedRemote.RemoteMtime &&
		srcRemote.RemoteSize == cachedRemote.RemoteSize
}

func isRemoteOnly(fi os.FileInfo) bool {
	info, ok := fi.(*FileInfo)
	return ok && info.remoteOnly
}

// cacheRemoteSource has the filer cache the files only a remote store holds
// before a COPY reads them: the file itself, or for a collection, every such
// file in it. webdav.Handler's COPY reads after it removed an existing
// destination, so a failed download is answered here, before that. A GET
// caches in contentTypeFS's OpenFile, before the 200; a read that still
// finds a file uncached caches it itself.
func (h copyMoveGuardHandler) cacheRemoteSource(w http.ResponseWriter, r *http.Request, fi os.FileInfo) bool {
	ctx := r.Context()
	var err error
	switch {
	case isRemoteOnly(fi):
		err = h.cacheRemoteFile(ctx, r.URL.Path)
	case fi.IsDir() && r.Method == "COPY" && r.Header.Get("Depth") != "0":
		_, err = walkFiles(ctx, h.fs, r.URL.Path, 0, func(name string, child os.FileInfo) (bool, error) {
			if !isRemoteOnly(child) {
				return false, nil
			}
			err := h.cacheRemoteFile(ctx, name)
			if isNotFound(err) {
				// removed, or pruned with its remote object, since it was
				// listed: the copy skips it as well
				return false, nil
			}
			return false, err
		})
	}
	if err == nil {
		return false
	}
	code := remoteFailureStatus(w, r, err)
	http.Error(w, http.StatusText(code), code)
	return true
}

func isNotFound(err error) bool {
	return errors.Is(err, filer_pb.ErrNotFound) || status.Code(err) == codes.NotFound
}

// remoteFailureStatus is the status that answers a failed download, and logs
// it: 404 when the remote object is gone, 403 when the path now holds an
// encrypted object, else 503 with Retry-After, as the filer keeps downloading
// after a failed wait and a retry can find the content cached.
func remoteFailureStatus(w http.ResponseWriter, r *http.Request, err error) int {
	ctx := r.Context()
	switch {
	case ctx.Err() != nil:
		// the client is gone; the filer keeps downloading for the next read
		glog.V(1).InfofCtx(ctx, "%s %s: %v", r.Method, r.URL.Path, err)
		return http.StatusServiceUnavailable
	case errors.Is(err, errEncryptedContent):
		return http.StatusForbidden
	case isNotFound(err):
		return http.StatusNotFound
	}
	glog.WarningfCtx(ctx, "%s %s: %v", r.Method, r.URL.Path, err)
	w.Header().Set("Retry-After", "5")
	return http.StatusServiceUnavailable
}

// remoteFailureWriter answers a download that failed in contentTypeFS's
// OpenFile with its own status: webdav.Handler answers every OpenFile error
// with 404, and a sync client takes a 404 for a deleted file.
type remoteFailureWriter struct {
	http.ResponseWriter
	r         *http.Request
	failed    *error
	rewritten bool
}

func (w *remoteFailureWriter) WriteHeader(code int) {
	if code == http.StatusNotFound && *w.failed != nil {
		code = remoteFailureStatus(w.ResponseWriter, w.r, *w.failed)
		w.rewritten = true
		http.Error(w.ResponseWriter, http.StatusText(code), code)
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *remoteFailureWriter) Write(b []byte) (int, error) {
	if w.rewritten {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// cacheRemoteFile has the filer cache the file as a read of it would. A file
// removed since it was found is left to the request to skip or answer 404.
func (h copyMoveGuardHandler) cacheRemoteFile(ctx context.Context, name string) error {
	f, err := h.fs.OpenFile(ctx, name, os.O_RDONLY, 0)
	if os.IsNotExist(err) {
		return nil
	}
	if err != nil {
		return err
	}
	defer f.Close()
	wf, ok := f.(*WebDavFile)
	if !ok {
		return nil
	}
	if wf.name == "" {
		// OpenFile answers a failed lookup with a file that is not this one
		return fmt.Errorf("look up %s", name)
	}
	return wf.loadEntry()
}

// remoteObjectETag tags content only a remote store holds by the remote
// object's generation: with no chunks or content to tag, every such file
// would share one ETag, and a sync client comparing it would miss a newer
// remote object.
func remoteObjectETag(remote *filer_pb.RemoteEntry) string {
	return util.Md5String(fmt.Appendf(nil, "%s:%d:%d", remote.RemoteETag, remote.RemoteMtime, remote.RemoteSize))
}

func (h copyMoveGuardHandler) copyRefusedByOverwrite(r *http.Request) bool {
	if r.Header.Get("Overwrite") != "F" {
		return false
	}
	u, err := url.Parse(r.Header.Get("Destination"))
	if err != nil {
		return false
	}
	_, err = h.fs.Stat(r.Context(), u.Path)
	return err == nil
}
