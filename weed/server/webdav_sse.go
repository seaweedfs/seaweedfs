package weed_server

import (
	"context"
	"errors"
	"net/http"
	"os"
	"path"

	"golang.org/x/net/webdav"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// errEncryptedContent refuses the content of an object S3 stored with
// server-side encryption, as the filer would hand out ciphertext. When [s3.sse]
// is configured, WebDAV decrypts SSE-S3 objects for GET and HEAD; SSE-KMS and
// SSE-C objects stay refused, and so does a COPY of any encrypted object:
// WebDAV does not encrypt what it writes yet, so the copy would be stored as
// plaintext. A mount and SFTP refuse these reads too. HEAD is refused with
// GET, as it answers what GET would. PROPFIND, MOVE, DELETE and a PUT that
// replaces the object stay allowed.
var errEncryptedContent = errors.New("S3 server-side encrypted object: only S3 can access its content")

// sseTypeOf is how S3 encrypted the file; a directory has no content.
func sseTypeOf(entry *filer_pb.Entry) filer_pb.SSEType {
	if entry.IsDirectory {
		return filer_pb.SSEType_NONE
	}
	return entry.SSEType()
}

// sseReadable reports whether a read may serve a file S3 encrypted with t:
// a plain file, or with sse (WebDavOption.SSEKeyManager configured from
// [s3.sse]) an SSE-S3 one.
func sseReadable(t filer_pb.SSEType, sse bool) bool {
	return t == filer_pb.SSEType_NONE || t == filer_pb.SSEType_SSE_S3 && sse
}

func isEncrypted(fi os.FileInfo) bool {
	info, ok := fi.(*FileInfo)
	return ok && info.sseType != filer_pb.SSEType_NONE
}

// refuseEncryptedRead answers 403 to a GET, HEAD or POST of an encrypted
// file it may not decrypt. webdav.Handler only reads once http.ServeContent
// has sent 200, so a read error there would cut the body instead of failing
// the request. A failed lookup is a 500: the file may be encrypted.
func (h copyMoveGuardHandler) refuseEncryptedRead(w http.ResponseWriter, r *http.Request) bool {
	fi, err := h.fs.Stat(r.Context(), r.URL.Path)
	if os.IsNotExist(err) {
		return false
	}
	if err != nil {
		glog.WarningfCtx(r.Context(), "%s %s: look for encryption: %v", r.Method, r.URL.Path, err)
		w.WriteHeader(http.StatusInternalServerError)
		return true
	}
	if info, ok := fi.(*FileInfo); !ok || sseReadable(info.sseType, h.sse) {
		return false
	}
	http.Error(w, errEncryptedContent.Error(), http.StatusForbidden)
	return true
}

// refuseEncryptedCopy answers 403 to a COPY of an encrypted file, or of a
// collection holding one at any depth. webdav.Handler removes an existing
// destination first and copies the files listed before the encrypted one,
// so the copy is refused before it starts.
func (h copyMoveGuardHandler) refuseEncryptedCopy(w http.ResponseWriter, r *http.Request, fi os.FileInfo) bool {
	refused := isEncrypted(fi)
	if !refused && fi.IsDir() && r.Header.Get("Depth") != "0" {
		var err error
		if refused, err = encryptedBelow(r.Context(), h.fs, r.URL.Path, 0); err != nil {
			glog.WarningfCtx(r.Context(), "COPY %s: look for encrypted files: %v", r.URL.Path, err)
			w.WriteHeader(http.StatusInternalServerError)
			return true
		}
	}
	if refused {
		http.Error(w, errEncryptedContent.Error(), http.StatusForbidden)
	}
	return refused
}

// maxCopyWalkDepth is where webdav.Handler's copy gives up as well
const maxCopyWalkDepth = 1000

// encryptedBelow reports whether the collection holds an encrypted file at
// any depth.
func encryptedBelow(ctx context.Context, fs webdav.FileSystem, name string, depth int) (bool, error) {
	return walkFiles(ctx, fs, name, depth, func(_ string, fi os.FileInfo) (bool, error) {
		return isEncrypted(fi), nil
	})
}

// walkFiles visits the files of the collection at any depth, as a copy would
// read them, until visit stops it. Entries removed while it walks are
// skipped, as the copy would skip them.
func walkFiles(ctx context.Context, fs webdav.FileSystem, name string, depth int, visit func(name string, fi os.FileInfo) (stop bool, err error)) (bool, error) {
	if depth >= maxCopyWalkDepth {
		return false, nil
	}
	dir, err := fs.OpenFile(ctx, name, os.O_RDONLY, 0)
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	defer dir.Close()
	// OpenFile answers a failed lookup with a file that is not this
	// collection, which Readdir would list as the root
	fi, err := dir.Stat()
	if os.IsNotExist(err) {
		return false, nil
	}
	if err != nil {
		return false, err
	}
	if !fi.IsDir() {
		return visit(name, fi)
	}
	children, err := dir.Readdir(-1)
	if err != nil {
		return false, err
	}
	for _, child := range children {
		childName := path.Join(name, child.Name())
		var stop bool
		if child.IsDir() {
			stop, err = walkFiles(ctx, fs, childName, depth+1, visit)
		} else {
			stop, err = visit(childName, child)
		}
		if stop || err != nil {
			return stop, err
		}
	}
	return false, nil
}

// sseEnabled reports whether WebDavOption.SSEKeyManager is configured; a file
// system without options or key manager decrypts nothing.
func (fs *WebDavFileSystem) sseEnabled() bool {
	return fs.option != nil && fs.option.SSEKeyManager != nil && fs.option.SSEKeyManager.IsConfigured()
}
