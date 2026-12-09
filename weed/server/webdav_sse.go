package weed_server

import (
	"context"
	"errors"
	"mime"
	"net/http"
	"os"
	"path"

	"golang.org/x/net/webdav"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// errEncryptedContent refuses the content of an object S3 stored with
// server-side encryption: only the S3 gateway holds the keys, so the filer
// would hand out ciphertext. A mount and SFTP refuse these reads too.
// HEAD is refused with GET, as it answers what GET would. PROPFIND, MOVE,
// DELETE and a PUT that replaces the object stay allowed.
var errEncryptedContent = errors.New("S3 server-side encrypted object: only S3 can access its content")

func isEncrypted(fi os.FileInfo) bool {
	info, ok := fi.(*FileInfo)
	return ok && info.encrypted
}

// refuseEncryptedRead answers 403 to a GET, HEAD or POST of an encrypted
// file. webdav.Handler only reads once http.ServeContent has sent 200, so a
// read error there would cut the body instead of failing the request. A
// failed lookup is a 500: the file may be encrypted.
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
	if !isEncrypted(fi) {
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
// any depth. Entries removed while it walks are skipped, as the copy would
// skip them.
func encryptedBelow(ctx context.Context, fs webdav.FileSystem, name string, depth int) (bool, error) {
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
	if err != nil || !fi.IsDir() {
		return isEncrypted(fi), err
	}
	children, err := dir.Readdir(-1)
	if err != nil {
		return false, err
	}
	for _, child := range children {
		if isEncrypted(child) {
			return true, nil
		}
		if child.IsDir() {
			if found, err := encryptedBelow(ctx, fs, path.Join(name, child.Name()), depth+1); found || err != nil {
				return found, err
			}
		}
	}
	return false, nil
}

// ContentType names an encrypted file's type from its extension; without it
// webdav.Handler would read the file to sniff the type, and the refused read
// would fail the whole PROPFIND.
func (fi *FileInfo) ContentType(ctx context.Context) (string, error) {
	if !fi.encrypted {
		return "", webdav.ErrNotImplemented
	}
	if ctype := mime.TypeByExtension(path.Ext(fi.name)); ctype != "" {
		return ctype, nil
	}
	return "application/octet-stream", nil
}
