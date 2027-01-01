package weed_server

import (
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"hash"
	"io"
	"math"
	"mime"
	"net/http"
	"net/url"
	"os"
	"path"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/util/version"

	"github.com/seaweedfs/seaweedfs/weed/util/buffered_writer"
	"golang.org/x/net/webdav"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_objectlock"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_sse"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/seaweedfs/seaweedfs/weed/util/chunk_cache"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
)

type WebDavOption struct {
	Filer          pb.ServerAddress
	FilerRootPath  string
	DomainName     string
	BucketsPath    string
	GrpcDialOption grpc.DialOption
	Collection     string
	Replication    string
	DiskType       string
	Uid            uint32
	Gid            uint32
	Cipher         bool
	CacheDir       string
	CacheSizeMB    int64
	MaxMB          int
	BasicAuth      *security.BasicAuth
	// SSEKeyManager serves the plaintext of SSE-S3 objects when non-nil and
	// configured. It is private to this gateway; SSE-KMS and SSE-C objects
	// stay refused, and so does a COPY of any encrypted object.
	SSEKeyManager *s3_sse.SSES3KeyManager
}

type WebDavServer struct {
	option         *WebDavOption
	grpcDialOption grpc.DialOption
	Handler        http.Handler
}

func max(x, y int64) int64 {
	if x <= y {
		return y
	}
	return x
}

func NewWebDavServer(option *WebDavOption) (ws *WebDavServer, err error) {

	fs, _ := NewWebDavFileSystem(option)

	// Fix no set filer.path , accessing "/" returns "//"
	if option.FilerRootPath == "/" {
		option.FilerRootPath = ""
	}
	// filer.path non "/" option means we are accessing filer's sub-folders
	if option.FilerRootPath != "" {
		option.FilerRootPath = path.Clean(option.FilerRootPath)
		fs = NewWrappedFs(fs, option.FilerRootPath)
	}

	var handler http.Handler = listedEntriesHandler{
		next: copyMoveGuardHandler{
			fs:  fs,
			sse: option.SSEKeyManager != nil && option.SSEKeyManager.IsConfigured(),
			next: &webdav.Handler{
				FileSystem: fs,
				LockSystem: webdav.NewMemLS(),
			},
		},
	}
	if option.BasicAuth != nil {
		handler = basicAuthHandler{auth: option.BasicAuth, next: handler}
	}

	ws = &WebDavServer{
		option:         option,
		grpcDialOption: security.LoadClientTLS(util.GetViper(), "grpc.filer"),
		Handler:        handler,
	}

	return ws, nil
}

type basicAuthHandler struct {
	auth *security.BasicAuth
	next http.Handler
}

func (h basicAuthHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if !h.auth.Allows(r) {
		w.Header().Set("WWW-Authenticate", `Basic realm="SeaweedFS WebDAV", charset="UTF-8"`)
		http.Error(w, http.StatusText(http.StatusUnauthorized), http.StatusUnauthorized)
		return
	}
	h.next.ServeHTTP(w, r)
}

// putOutcomeKey carries the putOutcome the WebDavFileSystem calls of a PUT,
// a COPY or a DELETE fill
type putOutcomeKey struct{}

// putOutcome records whether the PUT replaced an existing entry (decided by
// the create that stores the file at Close, or by the create at open when
// Close stores nothing over it), so the PUT
// can answer 204 instead of 201, and the ETag of what Close committed:
// webdav.Handler takes the ETag from a Stat made before Close
type putOutcome struct {
	replaced  bool
	committed bool
	etag      string
	// mtime is the modification time the client sent in X-OC-Mtime (Unix
	// seconds), 0 when it sent none; it replaces the upload time
	mtime int64
	// bodyErr is what cut the request body short: webdav.Handler closes the
	// file even then, and Close must not take the upload for a finished one
	bodyErr error
	// copying marks a COPY, whose files are written like a PUT: each is
	// stored only at Close, and a failed read of the source is its bodyErr
	copying bool
	// noOverwrite is a COPY's "Overwrite: F", which binds the create at Close,
	// or a PUT's "If-None-Match: *", which binds the create at open
	noOverwrite bool
	// ifMatch and ifNoneMatch are the PUT's or DELETE's If-Match and
	// If-None-Match, checked again against the file it replaces or deletes;
	// checked is the file a PUT replaces, which the replace at Close requires
	// to be unchanged
	ifMatch, ifNoneMatch string
	checked              *filer_pb.Entry
	// refused is a precondition that failed at the write: the name was taken,
	// or the file changed since it was checked
	refused bool
	// sourceIsDir is what the COPY last found its source to be
	sourceIsDir bool
}

// putBody records in its outcome a request body that ended early
type putBody struct {
	io.ReadCloser
	outcome *putOutcome
}

func (b putBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	if err != nil && err != io.EOF {
		b.outcome.bodyErr = err
	}
	return n, err
}

// sizedBody cuts short a body that does not end at the length it declared
type sizedBody struct {
	io.ReadCloser
	left int64
}

func (b *sizedBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.left -= int64(n)
	if b.left < 0 || err == io.EOF && b.left > 0 {
		return n, io.ErrUnexpectedEOF
	}
	return n, err
}

// putMtime is the X-OC-Mtime of the PUT behind ctx, or now when there is none
func putMtime(ctx context.Context) int64 {
	if outcome, ok := ctx.Value(putOutcomeKey{}).(*putOutcome); ok && outcome.mtime > 0 {
		return outcome.mtime
	}
	return time.Now().Unix()
}

// parseOCMtime reads X-OC-Mtime as ownCloud and Nextcloud clients send it:
// Unix seconds, possibly with a fraction; anything else is ignored
func parseOCMtime(v string) int64 {
	if v == "" {
		return 0
	}
	f, err := strconv.ParseFloat(strings.TrimSpace(v), 64)
	if err != nil || !(f > 0 && f <= math.MaxInt32*4) {
		return 0
	}
	return int64(f)
}

// putOutcomeWriter turns the 201 of a PUT that replaced a file into 204,
// swallows the status text webdav.Handler writes after it, and sends the
// committed content's ETag
type putOutcomeWriter struct {
	http.ResponseWriter
	outcome   *putOutcome
	noContent bool
	deleting  bool
}

func (w *putOutcomeWriter) WriteHeader(code int) {
	// webdav.Handler answers a failed open with 404, and a failed Close with
	// 405; a DELETE answers 404 for a file removed after its If-Match held
	if w.outcome.refused || w.deleting && code == http.StatusNotFound && w.outcome.ifMatch != "" {
		code, w.noContent = http.StatusPreconditionFailed, true
	}
	// the X-OC-Mtime was applied when the entry was created or its content
	// committed; a COPY over an existing file answers 204
	if (code == http.StatusCreated || code == http.StatusNoContent) && w.outcome.mtime > 0 {
		w.Header().Set("X-OC-Mtime", "accepted")
	}
	if code == http.StatusCreated && w.outcome.committed {
		if w.outcome.etag != "" {
			w.Header().Set("ETag", `"`+w.outcome.etag+`"`)
		} else {
			w.Header().Del("ETag")
		}
	}
	if code == http.StatusCreated && w.outcome.replaced {
		code = http.StatusNoContent
		w.noContent = true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *putOutcomeWriter) Write(b []byte) (int, error) {
	if w.noContent {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// an overwriting MOVE or COPY removes the destination before reading the
// source, so a destination that contains the source removes it too; a
// destination under the source copies itself unless the copy is shallow.
// It also refuses PROPFIND Depth infinity on a collection, reads a missing
// PROPFIND Depth as 1, and fixes up PUT and MOVE defaults.
type copyMoveGuardHandler struct {
	fs   webdav.FileSystem
	sse  bool // true when WebDavOption.SSEKeyManager is configured
	next http.Handler
}

// deferredDeleteFS defers a destination's delete to the rename that follows
// it: x/net removes an existing MOVE destination before Rename, leaving it
// lost when the rename cannot complete. The filer's rename replaces the
// target in one transaction, so the delete is skipped here; a file vs.
// collection clash cannot merge in place and moves the target aside, which
// the refused rename then restores. A file COPY replaces a file at Close, so
// the delete before a COPY only runs when either side is a collection.
type deferredDeleteFS struct {
	webdav.FileSystem
	dst string
}

func (f deferredDeleteFS) RemoveAll(ctx context.Context, name string) error {
	if outcome, ok := ctx.Value(putOutcomeKey{}).(*putOutcome); ok && outcome.copying {
		// name is the destination, or a path under it in a collection COPY
		if !outcome.sourceIsDir {
			if fi, err := f.FileSystem.Stat(ctx, name); err != nil || !fi.IsDir() {
				return err
			}
		}
	} else if strings.TrimRight(name, "/") == strings.TrimRight(f.dst, "/") {
		return nil
	}
	return f.FileSystem.RemoveAll(ctx, name)
}

func (f deferredDeleteFS) Rename(ctx context.Context, oldName, newName string) error {
	// a file vs. collection clash cannot merge in place, and a collection
	// only replaces an empty one — those targets are moved aside rather
	// than deleted outright, as moveFiles would have done, so a refused
	// rename leaves the destination's contents to restore
	src, srcErr := f.FileSystem.Stat(ctx, oldName)
	dst, dstErr := f.FileSystem.Stat(ctx, newName)
	if srcErr == nil && dstErr == nil {
		clashing := src.IsDir() != dst.IsDir()
		if !clashing && dst.IsDir() {
			nonEmpty, err := nonEmptyDir(ctx, f.FileSystem, newName)
			if err != nil {
				return err
			}
			clashing = nonEmpty
		}
		if clashing {
			return renameOverTarget(ctx, f.FileSystem, oldName, newName)
		}
	}
	return f.FileSystem.Rename(ctx, oldName, newName)
}

// renameOverTarget parks a clashing rename target under a hidden sibling
// name so a refused rename can put it back; the parked entry is only
// removed once the move has landed.
func renameOverTarget(ctx context.Context, fs webdav.FileSystem, oldName, newName string) error {
	dir, base := path.Split(strings.TrimRight(newName, "/"))
	spare := fmt.Sprintf("%s.%s.webdav-moved-%x", dir, base, uint32(util.RandomInt32()))
	if err := fs.Rename(ctx, newName, spare); err != nil {
		return err
	}
	if err := fs.Rename(ctx, oldName, newName); err != nil {
		// a client disconnect cancels ctx mid-move; restoration gets its
		// own deadline, started after the move so its duration is not eaten
		restoreCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Minute)
		defer cancel()
		// newName may have been claimed while the target was parked; the
		// restore must refuse to replace it rather than clobber new data
		var backErr error
		if nrf, ok := fs.(interface {
			rename(context.Context, string, string, bool) error
		}); ok {
			backErr = nrf.rename(restoreCtx, spare, newName, true)
		} else {
			backErr = fs.Rename(restoreCtx, spare, newName)
		}
		if backErr != nil {
			glog.WarningfCtx(restoreCtx, "restore moved-aside %s to %s: %v", spare, newName, backErr)
		}
		return err
	}
	cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Minute)
	defer cancel()
	var removeErr error
	for attempt := 0; attempt < 3; attempt++ {
		if attempt > 0 {
			time.Sleep(2 * time.Second)
		}
		if removeErr = fs.RemoveAll(cleanupCtx, spare); removeErr == nil {
			return nil
		}
	}
	// the move is done, so it still reports success; the warning names the
	// parked sibling for recovery instead of leaving it hidden
	glog.WarningfCtx(cleanupCtx, "moved-aside %s remains parked after failed removes: %v", spare, removeErr)
	return nil
}

// nonEmptyDir reports whether a collection holds entries: the rename below
// replaces the target's own entry, which a non-empty collection refuses.
func nonEmptyDir(ctx context.Context, fs webdav.FileSystem, name string) (bool, error) {
	dir, err := fs.OpenFile(ctx, name, os.O_RDONLY, 0)
	if err != nil {
		return false, err
	}
	defer dir.Close()
	entries, err := dir.Readdir(1)
	if err == io.EOF {
		return false, nil
	}
	return len(entries) > 0, err
}

// moveHandler runs an overwriting MOVE or COPY against deferredDeleteFS, so
// the target survives a refused or failed one.
func (h copyMoveGuardHandler) moveHandler(r *http.Request) http.Handler {
	next, ok := h.next.(*webdav.Handler)
	if !ok || r.Header.Get("Overwrite") == "F" {
		return h.next
	}
	u, err := url.Parse(r.Header.Get("Destination"))
	if err != nil || u.Host != "" && u.Host != r.Host {
		return h.next
	}
	inner := *next
	inner.FileSystem = deferredDeleteFS{FileSystem: inner.FileSystem, dst: u.Path}
	return &inner
}

// contentTypeHandler answers a GET with the Content-Type PROPFIND reports as
// DAV:getcontenttype (RFC 4918 15.5); webdav.Handler leaves it to
// http.ServeContent, which guesses from the extension or the first bytes.
func (h copyMoveGuardHandler) contentTypeHandler(w http.ResponseWriter, r *http.Request) http.Handler {
	next, ok := h.next.(*webdav.Handler)
	if !ok {
		return h.next
	}
	inner := *next
	failed := new(error)
	inner.FileSystem = contentTypeFS{FileSystem: inner.FileSystem, header: w.Header(), read: r.Method != http.MethodHead, failed: failed}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inner.ServeHTTP(&remoteFailureWriter{ResponseWriter: w, r: r, failed: failed}, r)
	})
}

type contentTypeFS struct {
	webdav.FileSystem
	header http.Header
	read   bool   // the request reads the content, which may download it first
	failed *error // why that download failed
}

func (f contentTypeFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	file, err := f.FileSystem.OpenFile(ctx, name, flag, perm)
	wf, ok := file.(*WebDavFile)
	if !ok || wf.info == nil || wf.info.IsDir() {
		return file, err
	}
	// the entry Read serves, so the type, size and ETag belong to the bytes sent
	entry, _, _, err := filer_pb.GetEntry(ctx, wf.fs, util.FullPath(wf.name))
	if err != nil || entry == nil {
		wf.Close()
		if err == nil || err == filer_pb.ErrNotFound {
			return nil, os.ErrNotExist
		}
		return nil, err
	}
	wf.entry = entry
	// a file only its remote store holds is served as the entry the filer
	// cached; HEAD answers from the remote object without downloading it
	if f.read {
		if err := wf.loadEntry(); err != nil {
			wf.Close()
			*f.failed = err
			return nil, err
		}
		entry = wf.entry
	}
	served := servedFile{WebDavFile: wf, fi: toFileInfo(util.FullPath(wf.name), entry)}
	if !served.fi.IsDir() {
		contentType := served.fi.contentType()
		f.header.Set("Content-Type", contentType)
		f.header.Set("X-Content-Type-Options", "nosniff")
		// A browser runs no script of a stored page. A PDF cannot script the
		// page, so its viewer gets no sandbox.
		if mediaType, _, err := mime.ParseMediaType(contentType); err != nil || mediaType != "application/pdf" {
			f.header.Set("Content-Security-Policy", "sandbox")
		}
	}
	return served, nil
}

// servedFile answers Stat and Seek from the entry Read serves; WebDavFile
// looks the path up again for each.
type servedFile struct {
	*WebDavFile
	fi *FileInfo
}

func (f servedFile) Stat() (os.FileInfo, error) {
	return f.fi, nil
}

func (f servedFile) Seek(offset int64, whence int) (int64, error) {
	if whence == io.SeekEnd {
		f.off = f.fi.Size() + offset
		return f.off, nil
	}
	return f.WebDavFile.Seek(offset, whence)
}

// preconditionFailed answers a PUT or DELETE whose If-Match or If-None-Match
// does not hold (RFC 9110 13.1); webdav.Handler ignores both.
func (h copyMoveGuardHandler) preconditionFailed(w http.ResponseWriter, r *http.Request) bool {
	match := strings.Join(r.Header.Values("If-Match"), ",")
	noneMatch := strings.Join(r.Header.Values("If-None-Match"), ",")
	if match == "" && noneMatch == "" {
		return false
	}
	fi, err := h.fs.Stat(r.Context(), r.URL.Path)
	if err != nil && !os.IsNotExist(err) {
		glog.V(1).Infof("webdav %s %s: %v", r.Method, r.URL.Path, err)
		w.WriteHeader(http.StatusInternalServerError)
		return true
	}
	etag := ""
	if info, ok := fi.(*FileInfo); ok && !info.IsDir() {
		etag = info.etag
	}
	if !preconditionsHold(match, noneMatch, err == nil, etag) {
		w.WriteHeader(http.StatusPreconditionFailed)
		return true
	}
	// another client may write the file after this look
	if outcome, ok := r.Context().Value(putOutcomeKey{}).(*putOutcome); ok {
		outcome.ifMatch, outcome.ifNoneMatch = match, noneMatch
		outcome.noOverwrite = etagListHasWildcard(noneMatch)
	}
	return false
}

func preconditionsHold(match, noneMatch string, exists bool, etag string) bool {
	return (match == "" || exists && etagListMatches(match, etag, false)) &&
		(noneMatch == "" || !exists || !etagListMatches(noneMatch, etag, true))
}

// a folder has no entity tag, so only "*" matches it
func etagListMatches(list, etag string, weak bool) bool {
	return etagListHasWildcard(list) || etag != "" && util.ETagListMatches(list, etag, weak)
}

// a "*" in a list joined from several header lines counts as a lone one
func etagListHasWildcard(list string) bool {
	for _, tag := range util.SplitETagList(list) {
		if strings.TrimSpace(tag) == "*" {
			return true
		}
	}
	return false
}

// holdFor checks the request's If-Match and If-None-Match against entry, nil
// for a missing one
func (o *putOutcome) holdFor(entry *filer_pb.Entry) bool {
	if !o.conditional() {
		return true
	}
	etag := ""
	if entry != nil && !entry.IsDirectory {
		etag = contentETag(entry)
	}
	return preconditionsHold(o.ifMatch, o.ifNoneMatch, entry != nil, etag)
}

func (o *putOutcome) conditional() bool {
	return o != nil && (o.ifMatch != "" || o.ifNoneMatch != "")
}

func (h copyMoveGuardHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// a PUT that replaces a file answers 204 (RFC 9110 9.3.4); webdav.Handler
	// always answers 201, so OpenFile reports a replace on the request
	// context and the writer rewrites the status it sends; a DELETE reports a
	// precondition that failed at the delete the same way
	if r.Method == "PUT" || r.Method == "DELETE" {
		outcome := &putOutcome{}
		if r.Method == "PUT" {
			// partial PUT is not implemented, and storing the part as the file
			// would lose the rest (RFC 9110 14.5). A range that is the whole
			// file, as curl -C - sends, is an ordinary PUT
			if cr := r.Header.Get("Content-Range"); cr != "" {
				size := r.ContentLength
				chunked := size < 0
				if chunked { // a chunked body has no length to compare with
					_, total, _ := strings.Cut(cr, "/")
					var err error
					size, err = strconv.ParseInt(total, 10, 64)
					if err != nil {
						http.Error(w, "partial PUT is not supported", http.StatusBadRequest)
						return
					}
				}
				if size < 0 || cr != fmt.Sprintf("bytes 0-%d/%d", size-1, size) {
					http.Error(w, "partial PUT is not supported", http.StatusBadRequest)
					return
				}
				if chunked {
					r.Body = &sizedBody{ReadCloser: r.Body, left: size}
				}
			}
			outcome.mtime = parseOCMtime(r.Header.Get("X-OC-Mtime"))
			r.Body = putBody{ReadCloser: r.Body, outcome: outcome}
		}
		w = &putOutcomeWriter{ResponseWriter: w, outcome: outcome, deleting: r.Method == "DELETE"}
		r = r.WithContext(context.WithValue(r.Context(), putOutcomeKey{}, outcome))
	}
	// RFC 4918 10.6: a missing Overwrite header means T, but webdav.Handler
	// only overwrites on MOVE when it is set (golang/go#66059)
	if r.Method == "MOVE" && len(r.Header.Values("Overwrite")) == 0 {
		r.Header.Set("Overwrite", "T")
	}
	// webdav.Handler answers Depth infinity, and a PROPFIND without Depth,
	// with the whole subtree in one response. Refuse infinity on a
	// collection as RFC 4918 9.1 allows; a missing Depth, infinity in the
	// RFC, lists one level instead so clients that leave it out keep working
	if r.Method == "PROPFIND" {
		switch r.Header.Get("Depth") {
		case "infinity":
			fi, err := h.fs.Stat(r.Context(), r.URL.Path)
			if err == nil && fi.IsDir() {
				w.Header().Set("Content-Type", "application/xml; charset=utf-8")
				w.WriteHeader(http.StatusForbidden)
				io.WriteString(w, `<?xml version="1.0" encoding="utf-8"?>`+"\n"+`<D:error xmlns:D="DAV:"><D:propfind-finite-depth/></D:error>`)
				return
			}
			if err != nil && !os.IsNotExist(err) {
				glog.V(1).Infof("webdav PROPFIND %s: %v", r.URL.Path, err)
				w.WriteHeader(http.StatusInternalServerError)
				return
			}
			// infinity on a file is Depth 0; never pass infinity on, in case
			// the path has become a collection since the Stat above
			r.Header.Set("Depth", "0")
		case "":
			r.Header.Set("Depth", "1")
		}
	}
	if (r.Method == "PUT" || r.Method == "DELETE") && h.preconditionFailed(w, r) {
		return
	}
	switch r.Method {
	case http.MethodGet, http.MethodHead, http.MethodPost:
		if h.refuseEncryptedRead(w, r) {
			return
		}
	}
	next := h.next
	if r.Method == "MOVE" {
		next = h.moveHandler(r)
	}
	if r.Method == "GET" || r.Method == "HEAD" || r.Method == "POST" {
		next = h.contentTypeHandler(w, r)
	}
	if r.Method == "MOVE" || r.Method == "COPY" {
		// a foreign-host Destination is another server's problem: the webdav
		// handler answers 502, so the local checks below do not apply
		if u, err := url.Parse(r.Header.Get("Destination")); err == nil && u.Host != "" && u.Host != r.Host {
			next.ServeHTTP(w, r)
			return
		}
		if u, err := url.Parse(r.Header.Get("Destination")); err == nil {
			src := strings.Trim(path.Clean(r.URL.Path), "/")
			dst := strings.Trim(path.Clean(u.Path), "/")
			above := dst == "" || src == dst || strings.HasPrefix(src, dst+"/")
			below := src == "" || strings.HasPrefix(dst, src+"/")
			if above || below && (r.Method == "MOVE" || r.Header.Get("Depth") != "0") {
				w.WriteHeader(http.StatusForbidden)
				return
			}
		}
		// a source that cannot be read makes the operation fail after the
		// destination is already gone — reject it before that
		fi, err := h.fs.Stat(r.Context(), r.URL.Path)
		if err != nil {
			if os.IsNotExist(err) {
				w.WriteHeader(http.StatusNotFound)
			} else {
				w.WriteHeader(http.StatusInternalServerError)
			}
			return
		}
		if r.Method == "COPY" && h.refuseEncryptedCopy(w, r, fi) {
			return
		}
		// a file copied onto a collection URL ("dir/") is created without the
		// slash; OpenFile refuses a file name ending in "/" only after the
		// overwritten collection has been removed
		if u, err := url.Parse(r.Header.Get("Destination")); err == nil && !fi.IsDir() && strings.HasSuffix(u.Path, "/") {
			if p := strings.TrimRight(u.Path, "/"); p != "" {
				u.Path = p
				u.RawPath = ""
				r.Header.Set("Destination", u.String())
			}
		}
		// the destination's parent collection must exist; Mkdir and Rename
		// errors surface as 403 below, not the 409 a missing parent requires
		if u, err := url.Parse(r.Header.Get("Destination")); err == nil {
			if dst := path.Clean(u.Path); strings.HasPrefix(dst, "/") && dst != "/" {
				if parent := path.Dir(dst); parent != "/" {
					if pfi, err := h.fs.Stat(r.Context(), parent); err != nil {
						if os.IsNotExist(err) {
							w.WriteHeader(http.StatusConflict)
						} else {
							w.WriteHeader(http.StatusInternalServerError)
						}
						return
					} else if !pfi.IsDir() {
						w.WriteHeader(http.StatusConflict)
						return
					}
				}
			}
		}
		// a COPY that will not overwrite an existing destination answers 412,
		// and one with a Depth other than 0 or infinity 400, without reading
		// the source
		if d := r.Header.Get("Depth"); r.Method == "COPY" && (d == "" || d == "0" || d == "infinity") && !h.copyRefusedByOverwrite(r) && h.cacheRemoteSource(w, r, fi) {
			return
		}
		// webdav.Handler removes an existing destination before it reads
		// the source, so a failed read would lose it: a file is copied as a
		// PUT replaces one, and an existing file destination stays until
		// Close commits the copy
		if r.Method == "COPY" {
			outcome := &putOutcome{
				copying:     true,
				noOverwrite: r.Header.Get("Overwrite") == "F",
			}
			// ownCloud clients send the source file's mtime for the copy
			if !fi.IsDir() {
				if outcome.mtime = parseOCMtime(r.Header.Get("X-OC-Mtime")); outcome.mtime > 0 {
					w = &putOutcomeWriter{ResponseWriter: w, outcome: outcome}
				}
			}
			r = r.WithContext(context.WithValue(r.Context(), putOutcomeKey{}, outcome))
			next = h.moveHandler(r)
		}
	}
	next.ServeHTTP(w, r)
}

// adapted from https://github.com/mattn/davfs/blob/master/plugin/mysql/mysql.go

type WebDavFileSystem struct {
	option      *WebDavOption
	chunkCache  *chunk_cache.TieredChunkCache
	readerCache *filer.ReaderCache
	filerClient *wdclient.FilerClient
	signature   int32
}

type FileInfo struct {
	name         string
	size         int64
	mode         os.FileMode
	modifiedTime time.Time
	etag         string
	md5          []byte // content MD5 when the filer has it
	mimeType     string // Content-Type stored by S3 or filer uploads
	isDirectory  bool
	sseType      filer_pb.SSEType // how S3 encrypted the file: its stored bytes are ciphertext
	remoteOnly   bool             // only a remote store holds the content; a read downloads it
}

func (fi *FileInfo) Name() string       { return fi.name }
func (fi *FileInfo) Size() int64        { return fi.size }
func (fi *FileInfo) Mode() os.FileMode  { return fi.mode }
func (fi *FileInfo) ModTime() time.Time { return fi.modifiedTime }
func (fi *FileInfo) IsDir() bool        { return fi.isDirectory }
func (fi *FileInfo) Sys() interface{}   { return nil }

func (fi *FileInfo) ETag(ctx context.Context) (string, error) {
	if fi.etag == "" {
		// an empty DAV:getetag is not a valid entity-tag; let webdav derive one
		return "", webdav.ErrNotImplemented
	}
	return `"` + fi.etag + `"`, nil
}

// contentType picks Content-Type the way filer GET does.
func (fi *FileInfo) contentType() string {
	if fi.mimeType != "" {
		return fi.mimeType
	}
	if ctype := mime.TypeByExtension(path.Ext(fi.name)); ctype != "" {
		return ctype
	}
	return "application/octet-stream"
}

// ContentType is DAV:getcontenttype. Without it, webdav reads the first 512
// bytes of every listed file whose extension it does not know, to sniff a
// type. webdav puts the value into the PROPFIND XML as is, and the stored type
// is whatever header the uploader sent, so it comes back XML-escaped.
func (fi *FileInfo) ContentType(ctx context.Context) (string, error) {
	var escaped strings.Builder
	if err := xml.EscapeText(&escaped, []byte(fi.contentType())); err != nil {
		return "", err
	}
	return escaped.String(), nil
}

type WebDavFile struct {
	fs               *WebDavFileSystem
	name             string
	isDirectory      bool
	off              int64
	entry            *filer_pb.Entry
	visibleIntervals *filer.IntervalList[*filer.VisibleInterval]
	reader           *filer.ChunkReadAt
	plain            *s3_sse.ReaderAt // decrypts an SSE-S3 file, reading through reader
	bufWriter        *buffered_writer.BufferedWriteCloser
	ctx              context.Context
	info             *FileInfo       // what OpenFile found, for DeadProps; nil for created files
	created          bool            // this open created the entry, so a failed upload removes it
	replacing        bool            // Close replaces the file this open found with entry
	createdTsNs      int64           // commit stamp of that entry; a failed or cut-short upload keeps a version another writer stored since
	placeholder      *filer_pb.Entry // immutable copy of the placeholder created at open, for conditional cleanup on failure
	// entry is what this open's create stored, and Close stores the upload
	// with a create, as for a replace, so the last writer wins
	createdEntry bool
	// a file this open created or replaces, written front to back, is hashed
	// as it is written, so its content MD5 can be stored; any other write
	// leaves the MD5 unknown
	hasher     hash.Hash
	hashed     int64
	hashBroken bool
	writeErr   error                 // a write failed, so the upload is incomplete
	saved      []*filer_pb.FileChunk // chunks this open uploaded
	committing bool                  // Close got past its last flush
	keptOver   *filer_pb.Entry       // the placeholder a cut-short upload is kept over
}

func NewWebDavFileSystem(option *WebDavOption) (webdav.FileSystem, error) {

	cacheUniqueId := util.Md5String([]byte("webdav" + string(option.Filer) + version.Version()))[0:8]
	cacheDir := path.Join(option.CacheDir, cacheUniqueId)

	cacheSizeMB := option.CacheSizeMB
	if err := util.EnsurePrivateDir(cacheDir); err != nil {
		if cacheSizeMB > 0 {
			glog.Warningf("webdav: no cache on disk: %v; remove it or choose another cache directory", err)
		}
		cacheDir, cacheSizeMB = "", 0
	}
	chunkCache := chunk_cache.NewTieredChunkCache(256<<20, cacheDir, cacheSizeMB, 1024*1024, nil)
	t := &WebDavFileSystem{
		option:     option,
		chunkCache: chunkCache,
		signature:  util.RandomInt32(),
	}
	// FilerClient rather than filer.LookupFn: its cache is bounded, which the
	// LookupFn doc asks long-running processes to prefer, and it can invalidate
	// a volume's locations, so a read that failed against every cached location
	// looks the volume up again instead of retrying a server that has moved or
	// died.
	t.filerClient = wdclient.NewFilerClient([]pb.ServerAddress{option.Filer}, option.GrpcDialOption, "", &wdclient.FilerClientOption{
		FilerTokenSource: security.FilerAdminToken,
	})
	t.readerCache = filer.NewReaderCache(32, chunkCache, t.filerClient.GetLookupFileIdFunction(), t.filerClient)
	return t, nil
}

var _ = filer_pb.FilerClient(&WebDavFileSystem{})

func (fs *WebDavFileSystem) WithFilerClient(streamingMode bool, fn func(filer_pb.SeaweedFilerClient) error) error {

	return pb.WithGrpcClient(context.Background(), streamingMode, fs.signature, func(grpcConnection *grpc.ClientConn) error {
		client := filer_pb.NewSeaweedFilerClient(security.WithFilerClientAuth(grpcConnection, security.FilerAdminToken))
		return fn(client)
	}, fs.option.Filer.ToGrpcAddress(), false, fs.option.GrpcDialOption)

}
func (fs *WebDavFileSystem) AdjustedUrl(location *filer_pb.Location) string {
	return location.Url
}
func (fs *WebDavFileSystem) GetDataCenter() string {
	return ""
}

func clearName(name string) (string, error) {
	slashed := strings.HasSuffix(name, "/")
	name = path.Clean(name)
	if !strings.HasSuffix(name, "/") && slashed {
		name += "/"
	}
	if !strings.HasPrefix(name, "/") {
		return "", os.ErrInvalid
	}
	return name, nil
}

func (fs *WebDavFileSystem) Mkdir(ctx context.Context, fullDirPath string, perm os.FileMode) error {

	glog.V(2).Infof("WebDavFileSystem.Mkdir %v", fullDirPath)

	if !strings.HasSuffix(fullDirPath, "/") {
		fullDirPath += "/"
	}

	var err error
	if fullDirPath, err = clearName(fullDirPath); err != nil {
		return err
	}

	_, err = fs.stat(ctx, fullDirPath)
	if err == nil {
		return os.ErrExist
	}
	if err != os.ErrNotExist {
		return err
	}

	dir, name := util.NormalizePath(fullDirPath).DirAndName()
	if err := fs.checkParentDir(ctx, dir); err != nil {
		return err
	}

	return fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		request := &filer_pb.CreateEntryRequest{
			Directory: dir,
			Entry: &filer_pb.Entry{
				Name:        name,
				IsDirectory: true,
				Attributes: &filer_pb.FuseAttributes{
					Mtime:    time.Now().Unix(),
					Crtime:   time.Now().Unix(),
					FileMode: uint32(perm | os.ModeDir),
					Uid:      fs.option.Uid,
					Gid:      fs.option.Gid,
				},
			},
			Signatures: []int32{fs.signature},
		}

		glog.V(1).Infof("mkdir: %v", request)
		if err := filer_pb.CreateEntry(context.Background(), client, request); err != nil {
			return fmt.Errorf("mkdir %s/%s: %v", dir, name, err)
		}

		return nil
	})
}

// checkParentDir returns os.ErrNotExist, which x/net/webdav answers with 409
// Conflict, when dir is missing or is not a folder: RFC 4918 9.3 and 9.7.1
// forbid creating the intermediate collections of a MKCOL or PUT.
func (fs *WebDavFileSystem) checkParentDir(ctx context.Context, dir string) error {
	if dir == "/" {
		return nil
	}
	fi, err := fs.stat(ctx, dir)
	if err != nil {
		return err
	}
	if !fi.IsDir() {
		return os.ErrNotExist
	}
	return nil
}

// createRetriedKey marks an OpenFile that already found its create's name
// taken after a lookup saw it missing, so lookups and creates that keep
// disagreeing end in os.ErrExist instead of another retry
type createRetriedKey struct{}

func (fs *WebDavFileSystem) OpenFile(ctx context.Context, fullFilePath string, flag int, perm os.FileMode) (webdav.File, error) {
	glog.V(2).Infof("WebDavFileSystem.OpenFile %v %x", fullFilePath, flag)

	var err error
	if fullFilePath, err = clearName(fullFilePath); err != nil {
		return nil, err
	}

	if flag&os.O_CREATE != 0 {
		// file should not have / suffix.
		if strings.HasSuffix(fullFilePath, "/") {
			return nil, os.ErrInvalid
		}
		dir, name := util.FullPath(fullFilePath).DirAndName()
		if err := fs.checkParentDir(ctx, dir); err != nil {
			return nil, err
		}
		old, err := fs.getEntry(ctx, fullFilePath)
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			return nil, err
		}
		if old != nil && !old.IsDirectory {
			if err := fs.checkEntryProtected(ctx, fullFilePath, old); err != nil {
				return nil, err
			}
		}
		outcome, _ := ctx.Value(putOutcomeKey{}).(*putOutcome)
		if !outcome.holdFor(old) {
			outcome.refused = true
			return nil, os.ErrExist
		}
		entry := &filer_pb.Entry{
			Name:        name,
			IsDirectory: perm&os.ModeDir > 0,
			Attributes: &filer_pb.FuseAttributes{
				Mtime:    putMtime(ctx),
				Crtime:   time.Now().Unix(),
				FileMode: uint32(perm),
				Uid:      fs.option.Uid,
				Gid:      fs.option.Gid,
				TtlSec:   0,
			},
		}
		// a file is replaced only when Close stores its successor, so an
		// upload cut short leaves it as it was; a copy also creates a new
		// file only then, so a failed one leaves nothing behind
		exclusivePut := outcome != nil && outcome.noOverwrite && !outcome.copying
		if exclusivePut {
			flag |= os.O_EXCL
		}
		if old != nil && !old.IsDirectory && flag&(os.O_TRUNC|os.O_EXCL) == os.O_TRUNC || old == nil && outcome != nil && outcome.copying {
			if outcome.conditional() {
				outcome.checked = old
			}
			return &WebDavFile{
				fs:        fs,
				name:      fullFilePath,
				entry:     entry,
				bufWriter: buffered_writer.NewBufferedWriteCloser(fs.option.MaxMB * 1024 * 1024),
				ctx:       ctx,
				replacing: true,
			}, nil
		}

		var resp *filer_pb.CreateEntryResponse
		err = fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			var err error
			resp, err = filer_pb.CreateEntryWithResponse(context.Background(), client, &filer_pb.CreateEntryRequest{
				Directory: dir,
				Entry:     entry,
				// a file stored since the lookup is replaced at Close instead
				OExcl:      flag&os.O_EXCL != 0 || old == nil,
				Signatures: []int32{fs.signature},
			})
			return err
		})
		if old == nil && flag&os.O_EXCL == 0 && errors.Is(err, filer_pb.ErrEntryAlreadyExists) && ctx.Value(createRetriedKey{}) == nil {
			return fs.OpenFile(context.WithValue(ctx, createRetriedKey{}, true), fullFilePath, flag, perm)
		}
		if err != nil {
			// a taken name — an exclusive create, or a file landing on a
			// directory — is the os.ErrExist x/net/webdav answers 405 for
			if errors.Is(err, filer_pb.ErrEntryAlreadyExists) || errors.Is(err, filer_pb.ErrExistingIsDirectory) {
				if exclusivePut {
					outcome.refused = true
				}
				return nil, os.ErrExist
			}
			return nil, fmt.Errorf("create %s: %w", fullFilePath, err)
		}
		// the filer fills OldEntry under its path lock while writing, so the
		// outcome matches what the write did even against racing writers: a
		// PUT that landed on an entry answers 204, a fresh create answers 201
		// unless the create at Close lands on another writer's file
		if resp.GetMetadataEvent().GetEventNotification().GetOldEntry() != nil {
			if outcome, ok := ctx.Value(putOutcomeKey{}).(*putOutcome); ok {
				outcome.replaced = true
			}
		}
		f := &WebDavFile{
			fs:          fs,
			name:        fullFilePath,
			isDirectory: false,
			bufWriter:   buffered_writer.NewBufferedWriteCloser(fs.option.MaxMB * 1024 * 1024),
			ctx:         ctx,
			created:     true,
			createdTsNs: resp.GetMetadataEvent().GetEventNotification().GetNewEntry().GetCommitTsNs(),
		}
		// the upload goes into the entry this open created: looking the
		// path up at the first write could pick up another writer's file and
		// mix its chunks and size into this one
		if stored := resp.GetMetadataEvent().GetEventNotification().GetNewEntry(); stored.GetName() == name && stored.GetAttributes() != nil && stored.GetCommitTsNs() != 0 {
			f.entry = stored
			f.createdEntry = true
			f.placeholder = proto.Clone(stored).(*filer_pb.Entry)
		}
		return f, nil
	}

	fi, err := fs.stat(ctx, fullFilePath)
	if err != nil {
		if err == os.ErrNotExist {
			return nil, err
		}
		return &WebDavFile{fs: fs, ctx: ctx}, nil
	}
	if !strings.HasSuffix(fullFilePath, "/") && fi.IsDir() {
		fullFilePath += "/"
	}

	info, _ := fi.(*FileInfo)
	return &WebDavFile{
		fs:          fs,
		name:        fullFilePath,
		isDirectory: false,
		bufWriter:   buffered_writer.NewBufferedWriteCloser(fs.option.MaxMB * 1024 * 1024),
		ctx:         ctx,
		info:        info,
	}, nil

}

// deletePlaceholder removes the empty entry a failed PUT created, only if
// the path still holds that exact entry, so a file another writer stored
// meanwhile is kept; an entry without a commit stamp cannot be distinguished
// from a later recreate, so it is left alone.
func (fs *WebDavFileSystem) deletePlaceholder(ctx context.Context, fullPath util.FullPath, placeholder *filer_pb.Entry) error {
	if placeholder == nil || placeholder.GetCommitTsNs() == 0 {
		return nil
	}
	deleteCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := fs.checkEntryProtected(deleteCtx, string(fullPath), placeholder); err != nil {
		return err
	}
	err := fs.deleteUnchanged(deleteCtx, fullPath, placeholder)
	if errors.Is(err, filer_pb.ErrPreconditionFailed) {
		glog.V(2).Infof("bufWriter.Flush keeping %s: placeholder changed before cleanup", fullPath)
		return nil
	}
	return err
}

// deleteUnchanged deletes the file at fullPath while the path still holds
// expected, checked and deleted in one ObjectTransaction; it returns
// filer_pb.ErrPreconditionFailed when the path holds anything else.
func (fs *WebDavFileSystem) deleteUnchanged(ctx context.Context, fullPath util.FullPath, expected *filer_pb.Entry) error {
	dir, name := fullPath.DirAndName()
	var resp *filer_pb.ObjectTransactionResponse
	err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		var callErr error
		resp, callErr = client.ObjectTransaction(ctx, &filer_pb.ObjectTransactionRequest{
			LockKey:  string(fullPath),
			RouteKey: s3_constants.ObjectWriteRouteKeyPrefix + string(fullPath),
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
				ExpectedEntry: expected,
			}}},
			Mutations: []*filer_pb.ObjectMutation{{
				Type:         filer_pb.ObjectMutation_DELETE,
				Directory:    dir,
				Name:         name,
				IsDeleteData: true,
			}},
			Signatures: []int32{fs.signature},
		})
		return callErr
	})
	if err != nil {
		return err
	}
	if resp.GetErrorCode() == filer_pb.FilerError_PRECONDITION_FAILED {
		return filer_pb.ErrPreconditionFailed
	}
	if resp.GetError() != "" {
		return errors.New(resp.GetError())
	}
	return nil
}

func (fs *WebDavFileSystem) removeAll(ctx context.Context, fullFilePath string, recursive bool) error {
	var err error
	if fullFilePath, err = clearName(fullFilePath); err != nil {
		return err
	}

	fullpath := util.NormalizePath(fullFilePath)
	if fullpath == "/" {
		return os.ErrInvalid
	}
	entry, err := fs.getEntry(ctx, string(fullpath))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	outcome, _ := ctx.Value(putOutcomeKey{}).(*putOutcome)
	if !outcome.holdFor(entry) {
		outcome.refused = true
		return os.ErrPermission
	}
	if entry == nil {
		return nil
	}
	if err := fs.checkEntryProtected(ctx, string(fullpath), entry); err != nil {
		return err
	}
	if entry.IsDirectory && recursive {
		if err := fs.checkSubtreeProtected(ctx, string(fullpath)); err != nil {
			return err
		}
	}
	if outcome.conditional() && !entry.IsDirectory {
		// a DELETE with If-Match or If-None-Match deletes only the file it checked
		err := fs.deleteUnchanged(ctx, fullpath, entry)
		if errors.Is(err, filer_pb.ErrPreconditionFailed) {
			outcome.refused = true
		}
		return err
	}
	dir, name := fullpath.DirAndName()

	return fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.DoRemoveRequest(ctx, client, &filer_pb.DeleteEntryRequest{
			Directory:        dir,
			Name:             name,
			IsDeleteData:     true,
			IsRecursive:      recursive,
			Signatures:       []int32{fs.signature},
			ExpectedExtended: s3_objectlock.ObjectLockState(entry),
			// an object can be stored behind the check above
			RefuseObjectLocked: true,
		})
		return err
	})

}

func (fs *WebDavFileSystem) RemoveAll(ctx context.Context, name string) error {

	glog.V(2).Infof("WebDavFileSystem.RemoveAll %v", name)

	return fs.removeAll(ctx, name, true)
}

func (fs *WebDavFileSystem) Rename(ctx context.Context, oldName, newName string) error {
	return fs.rename(ctx, oldName, newName, false)
}

func (fs *WebDavFileSystem) rename(ctx context.Context, oldName, newName string, failIfExists bool) error {

	glog.V(2).Infof("WebDavFileSystem.Rename %v to %v", oldName, newName)

	var err error
	if oldName, err = clearName(oldName); err != nil {
		return err
	}
	if newName, err = clearName(newName); err != nil {
		return err
	}

	if _, err = fs.stat(ctx, oldName); err != nil {
		return err
	}
	oldName = string(util.NormalizePath(oldName))
	newName = string(util.NormalizePath(newName))
	if oldName == "/" || newName == "/" {
		return os.ErrInvalid
	}

	// an existing target is replaced inside the rename's transaction; a
	// failed lookup aborts the move here
	if oldName != newName {
		if err := fs.checkRenameProtected(ctx, oldName, newName); err != nil {
			return err
		}
	} else if _, err = fs.stat(ctx, newName); err != nil && err != os.ErrNotExist {
		return err
	}

	oldDir, oldBaseName := util.FullPath(oldName).DirAndName()
	newDir, newBaseName := util.FullPath(newName).DirAndName()

	if err := fs.checkParentDir(ctx, newDir); err != nil {
		return err
	}

	return fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {

		request := &filer_pb.AtomicRenameEntryRequest{
			OldDirectory:       oldDir,
			OldName:            oldBaseName,
			NewDirectory:       newDir,
			NewName:            newBaseName,
			FailIfTargetExists: failIfExists,
			RefuseObjectLocked: true,
		}

		_, err := client.AtomicRenameEntry(ctx, request)
		if err != nil {
			return fmt.Errorf("renaming %s/%s => %s/%s: %v", oldDir, oldBaseName, newDir, newBaseName, err)
		}

		return nil

	})
}

func (fs *WebDavFileSystem) stat(ctx context.Context, fullFilePath string) (os.FileInfo, error) {
	var err error
	if fullFilePath, err = clearName(fullFilePath); err != nil {
		return nil, err
	}

	fullpath := util.FullPath(fullFilePath)

	if listedFi := listedEntriesFrom(ctx).get(string(fullpath)); listedFi != nil {
		return listedFi, nil
	}

	entry, _, _, err := filer_pb.GetEntry(ctx, fs, fullpath)
	if err != nil && err != filer_pb.ErrNotFound {
		return nil, err
	}
	if err != nil || entry == nil {
		if listedEntryKey(string(fullpath)) != fs.option.FilerRootPath {
			return nil, os.ErrNotExist
		}
		// the folder served as the root need not exist yet: it reads as
		// empty, and the filer creates it with the first entry stored in it
		entry = &filer_pb.Entry{IsDirectory: true, Attributes: &filer_pb.FuseAttributes{FileMode: uint32(os.ModeDir | 0755)}}
	}

	return toFileInfo(fullpath, entry), nil
}

// contentETag is the filer ETag when it tells contents apart: one built from
// chunks stored without a digest is shared by every file with as many chunks,
// and one for inline content by every inline file, so those are tagged by the
// inline bytes or by where the chunks are stored. Inline content of another
// size than the file (an SFTP setstat changes only the size) is tagged with
// the size as well, which changes what is read; an MD5 stored with it may be
// of the content alone.
func contentETag(entry *filer_pb.Entry) string {
	if isDroppedLocalCopy(entry) {
		return remoteObjectETag(entry.RemoteEntry)
	}
	if inlineContentResized(entry) {
		h := util.NewMd5()
		fmt.Fprintf(h, "%d;", filer.FileSize(entry))
		h.Write(entry.Content)
		return fmt.Sprintf("resized-%x", h.Sum(nil))
	}
	if entry.Attributes == nil || entry.Attributes.Md5 == nil {
		if len(entry.Content) > 0 {
			return util.Md5String(entry.Content)
		}
		for _, chunk := range entry.GetChunks() {
			if chunk.ETag == "" {
				return chunkLayoutETag(entry.GetChunks())
			}
		}
	}
	return filer.ETag(entry)
}

// inlineContentResized reports whether entry is a file stored inline whose
// size is not its content's: it reads cut, or followed by zeros.
func inlineContentResized(entry *filer_pb.Entry) bool {
	return len(entry.Content) > 0 && len(entry.GetChunks()) == 0 && filer.FileSize(entry) != uint64(len(entry.Content))
}

// chunkLayoutETag tags chunks by their file ids and placement: rewritten
// content is stored in new chunks, and entries sharing chunks share content.
func chunkLayoutETag(chunks []*filer_pb.FileChunk) string {
	h := util.NewMd5()
	for _, chunk := range chunks {
		fmt.Fprintf(h, "%s,%d,%d,%d;", chunk.GetFileIdString(), chunk.Offset, chunk.Size, chunk.ModifiedTsNs)
	}
	return fmt.Sprintf("%x", h.Sum(nil))
}

func toFileInfo(fullpath util.FullPath, entry *filer_pb.Entry) *FileInfo {
	// Name is what WebDAV publishes as DAV:displayname; clients that build a
	// child URL from it reach nothing when it carries the whole path.
	fp := util.FullPath(listedEntryKey(string(fullpath)))
	fi := &FileInfo{
		size:         int64(filer.FileSize(entry)),
		name:         fp.Name(),
		mode:         os.FileMode(entry.Attributes.FileMode),
		modifiedTime: time.Unix(entry.Attributes.Mtime, 0),
		etag:         contentETag(entry),
		md5:          contentMd5(entry),
		mimeType:     entry.Attributes.Mime,
		isDirectory:  entry.IsDirectory,
		sseType:      sseTypeOf(entry),
		remoteOnly:   !entry.IsDirectory && isDroppedLocalCopy(entry),
	}

	if fp == "/" {
		fi.modifiedTime = time.Now()
		fi.isDirectory = true
	}
	return fi
}

func (fs *WebDavFileSystem) Stat(ctx context.Context, name string) (os.FileInfo, error) {
	glog.V(2).Infof("WebDavFileSystem.Stat %v", name)

	return fs.stat(ctx, name)
}

func (f *WebDavFile) saveDataAsChunk(reader io.Reader, name string, offset int64, tsNs int64, cipher bool) (chunk *filer_pb.FileChunk, err error) {
	// Delegate to the shared filer-gateway helper so WebDAV, NFS, and
	// any future filer-backed protocols go through one implementation of
	// AssignVolume + volume-server upload.
	chunk, err = filer.SaveGatewayDataAsChunk(filer.GatewayChunkUploadRequest{
		FilerClient: f.fs,
		Reader:      reader,
		FullPath:    name,
		Filename:    f.name,
		Offset:      offset,
		TsNs:        tsNs,
		Collection:  f.fs.option.Collection,
		Replication: f.fs.option.Replication,
		DiskType:    f.fs.option.DiskType,
		Cipher:      cipher,
	})
	if err != nil {
		glog.V(0).Infof("upload data %v: %v", f.name, err)
		return nil, err
	}
	return chunk, nil
}

func (f *WebDavFile) Write(buf []byte) (int, error) {

	glog.V(2).Infof("WebDavFileSystem.Write %v", f.name)
	if f.writeErr != nil {
		// the upload this write belongs to failed: flushing the buffer
		// again would leave a gap where the failed write's bytes belong
		return 0, f.writeErr
	}

	fullPath := util.FullPath(f.name)
	dir, _ := fullPath.DirAndName()

	var getErr error
	ctx := context.Background()
	if f.entry == nil {
		f.entry, _, _, getErr = filer_pb.GetEntry(context.Background(), f.fs, fullPath)
	}

	if f.entry == nil {
		return 0, getErr
	}
	if getErr != nil {
		return 0, getErr
	}

	if f.bufWriter.FlushFunc == nil {
		f.bufWriter.FlushFunc = func(data []byte, offset int64) (flushErr error) {

			var chunk *filer_pb.FileChunk
			chunk, flushErr = f.saveDataAsChunk(util.NewBytesReader(data), f.name, offset, time.Now().UnixNano(), f.fs.option.Cipher)

			if flushErr != nil {
				if f.created {
					if err := f.fs.deletePlaceholder(ctx, fullPath, f.placeholder); err != nil {
						glog.Errorf("bufWriter.Flush remove file %s: %v", f.name, err)
					}
				}
				return fmt.Errorf("%s upload result: %v", f.name, flushErr)
			}

			f.entry.Content = nil
			f.entry.Chunks = append(f.entry.GetChunks(), chunk)
			f.saved = append(f.saved, chunk)

			return flushErr
		}
		f.bufWriter.CloseFunc = func() error {
			f.committing = true

			outcome, _ := f.requestContext().Value(putOutcomeKey{}).(*putOutcome)
			if f.created && f.placeholder == nil && f.keptOver == nil && outcome.conditional() {
				// the create at open came back without the entry it stored,
				// so a file stored over it since cannot be told apart from it
				outcome.refused = true
				f.fs.deleteChunks(f.saved)
				return fmt.Errorf("update %s: %w", f.name, filer_pb.ErrPreconditionFailed)
			}

			var manifests []*filer_pb.FileChunk
			cipher := f.fs.option.Cipher || filer.HasCipherKey(f.entry.GetChunks())
			saveManifest := func(reader io.Reader, name string, offset int64, tsNs int64, _ uint64) (*filer_pb.FileChunk, error) {
				chunk, err := f.saveDataAsChunk(reader, name, offset, tsNs, cipher)
				if err == nil {
					manifests = append(manifests, chunk)
				}
				return chunk, err
			}
			// no chunk deleter here: a failed fold reports the blobs it saved
			manifestedChunks, manifestErr := filer.MaybeManifestize(saveManifest, nil, f.entry.GetChunks())
			if manifestErr != nil {
				// not good, but should be ok
				glog.V(0).Infof("file %s close MaybeManifestize: %v", f.name, manifestErr)
			} else {
				f.entry.Chunks = manifestedChunks
			}

			// a cut-short upload is kept only over its own placeholder
			byCreate := f.replacing || f.createdEntry && f.keptOver == nil
			// checked after the manifest uploads, so a lock taken during
			// them still refuses the commit
			stored, err := f.fs.checkWritable(ctx, f.name)
			if err == nil && byCreate {
				// the create below would bring back a folder deleted meanwhile
				err = f.fs.checkParentDir(ctx, dir)
			}
			if err == nil {
				err = f.fs.applyDefaultRetention(ctx, f.name, f.entry)
			}
			if err == nil && f.keptOver != nil && f.entry.Extended[s3_constants.ExtRetentionUntilDateKey] != nil {
				err = errPartRetained // the default came after closeCutShort looked
			}
			if err != nil {
				f.fs.deleteChunks(append(f.saved, manifests...))
				return err
			}
			// like open(2) on an existing file, a PUT keeps the mode and
			// owner of the file it replaces, as they are now; a zero mode is
			// an entry written without one. A COPY stores the file a copy to
			// a new path would, as if webdav.Handler had deleted the old one
			if attr := stored.GetAttributes(); f.replacing && attr != nil && (outcome == nil || !outcome.copying) {
				if mode := os.FileMode(attr.FileMode).Perm(); mode != 0 {
					f.entry.Attributes.FileMode = uint32(mode)
				}
				f.entry.Attributes.Uid, f.entry.Attributes.Gid = attr.Uid, attr.Gid
			}

			flushErr := f.fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
				f.entry.Attributes.Mtime = putMtime(f.requestContext())
				f.entry.Attributes.Md5 = f.contentMd5()

				if byCreate {
					if f.createdEntry {
						// the placeholder's inode stays with it, even when
						// it was moved away meanwhile: the filer gives a
						// new one, and an entry still at the path keeps
						// its own
						f.entry.Attributes.Inode = 0
						f.entry.Attributes.Crtime = max(time.Now().Unix(), f.entry.Attributes.Crtime+1)
					}
					// as the create at open would have: the filer decides
					// under its path lock whether this replaced a file
					request := &filer_pb.CreateEntryRequest{
						Directory:  dir,
						Entry:      f.entry,
						Signatures: []int32{f.fs.signature},
						Condition:  notLockedCondition(),
					}
					if outcome != nil && outcome.copying {
						request.OExcl = outcome.noOverwrite
					}
					// a conditional PUT stores only over the file it checked,
					// or over the placeholder it created
					var expected *filer_pb.Entry
					if f.replacing && outcome != nil {
						expected = outcome.checked
					} else if f.createdEntry && outcome.conditional() {
						expected = f.placeholder
					}
					checked := expected != nil
					if checked {
						request.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
							Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
							ExpectedEntry: expected,
						}}}
					}
					resp, err := filer_pb.CreateEntryWithResponse(ctx, client, request)
					if err != nil {
						if filer_pb.IsFilerVerdict(err) {
							// refused before anything was stored
							f.fs.deleteChunks(append(f.saved, manifests...))
						}
						if checked && errors.Is(err, filer_pb.ErrPreconditionFailed) {
							outcome.refused = true
						}
						return fmt.Errorf("create %s: %w", f.name, err)
					}
					if outcome != nil {
						// storing over this open's own placeholder replaces nothing
						old := resp.GetMetadataEvent().GetEventNotification().GetOldEntry()
						outcome.replaced = old != nil && !(f.created && old.GetCommitTsNs() == f.createdTsNs)
					}
					return nil
				}

				request := &filer_pb.UpdateEntryRequest{
					Directory:  dir,
					Entry:      f.entry,
					Signatures: []int32{f.fs.signature},
					Condition:  notLockedCondition(),
				}

				if f.keptOver != nil {
					// a file stored over the placeholder since the check is not overwritten
					request.Condition = &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
						Kind:          filer_pb.WriteCondition_IF_ENTRY_EQUAL,
						ExpectedEntry: f.keptOver,
					}}}
				}
				if _, err := client.UpdateEntry(ctx, request); err != nil {
					switch status.Code(err) {
					case codes.FailedPrecondition, codes.NotFound:
						f.fs.deleteChunks(append(f.saved, manifests...))
					}
					return fmt.Errorf("update %s: %v", f.name, err)
				}

				return nil
			})
			return flushErr
		}
	}

	f.hashWrite(buf)
	written, err := f.bufWriter.Write(buf)
	if err != nil || written != len(buf) {
		f.hashBroken = true
		f.writeErr = err
	}

	if err == nil {
		f.entry.Attributes.FileSize = uint64(max(f.off+int64(written), int64(f.entry.Attributes.FileSize)))
		glog.V(3).Infof("WebDavFileSystem.Write %v: written [%d,%d)", f.name, f.off, f.off+int64(len(buf)))
		f.off += int64(written)
	}

	return written, err
}

func (f *WebDavFile) Close() error {

	glog.V(2).Infof("WebDavFileSystem.Close %v", f.name)
	if f.reader != nil {
		f.reader.ReleaseStream()
	}
	if f.bufWriter == nil {
		return nil
	}
	outcome, _ := f.requestContext().Value(putOutcomeKey{}).(*putOutcome)
	if f.writeErr != nil || (f.created || f.replacing) && outcome != nil && outcome.bodyErr != nil {
		return f.closeCutShort(outcome)
	}
	if f.replacing {
		// sets up the upload when nothing was written: an empty body
		// replaces the file too
		if _, err := f.Write(nil); err != nil {
			return err
		}
	}
	err := f.closeUpload()

	if f.entry != nil {
		if outcome != nil && err == nil {
			outcome.committed = true
			outcome.etag = contentETag(f.entry)
		}
		f.entry = nil
		f.visibleIntervals = nil
	}

	return err
}

// errPartRetained refuses to store a part of a file under a default retention,
// which would refuse the retry.
var errPartRetained = errors.New("the bucket has a default retention")

// closeCutShort ends a PUT whose body did not arrive or could not be stored
// in full. A PUT truncates, so a file it replaces is kept as it was. A failed
// upload keeps nothing: the flush removed the file this open created, and
// committing would store over whatever another writer put at the path since.
// A file it created whose body ended early keeps the bytes that arrived (a
// body arrives in order, so they have no gap) unless another writer stored
// over it since, and without the client's X-OC-Mtime, which describes the
// finished file. Where the bucket has a default retention it keeps nothing, as
// the retention of a part would refuse the retry.
func (f *WebDavFile) closeCutShort(outcome *putOutcome) error {
	cause := f.writeErr
	if cause == nil {
		cause = outcome.bodyErr
	}
	if f.replacing {
		method := "PUT"
		if outcome != nil && outcome.copying {
			method = "COPY"
		}
		glog.Warningf("webdav: %s %s ended after %d bytes (%v): leaving the path as it was", method, f.name, f.off, cause)
		f.fs.deleteChunks(f.saved)
		return cause
	}
	if f.writeErr != nil {
		glog.Warningf("webdav: PUT %s ended after %d bytes (%v): keeping nothing of it", f.name, f.off, cause)
		f.fs.deleteChunks(f.saved)
		return cause
	}
	stored, err := f.fs.getEntry(context.Background(), f.name)
	if err != nil || stored.CommitTsNs != f.createdTsNs {
		glog.Warningf("webdav: PUT %s ended after %d bytes (%v): the path changed meanwhile, keeping it as it is", f.name, f.off, cause)
		f.fs.deleteChunks(f.saved)
		return cause
	}
	if retention, err := s3_objectlock.NewObjectRetention(context.Background(), f.fs, f.fs.option.BucketsPath, f.name); err != nil || retention != nil {
		glog.Warningf("webdav: PUT %s ended after %d bytes (%v): keeping nothing of it under the bucket's default retention", f.name, f.off, cause)
		f.fs.deleteChunks(f.saved)
		if err := f.fs.deletePlaceholder(context.Background(), util.FullPath(f.name), stored); err != nil {
			glog.Errorf("webdav: remove %s: %v", f.name, err)
		}
		return cause
	}
	outcome.mtime = 0
	f.keptOver = stored
	_, err = f.Write(nil) // sets up the upload when nothing arrived
	if err == nil {
		err = f.closeUpload()
	}
	if err != nil {
		glog.Errorf("webdav: PUT %s ended after %d bytes (%v): keeping them failed: %v", f.name, f.off, cause, err)
		if errors.Is(err, errPartRetained) {
			if err := f.fs.deletePlaceholder(context.Background(), util.FullPath(f.name), stored); err != nil {
				glog.Errorf("webdav: remove %s: %v", f.name, err)
			}
		}
	} else {
		glog.Warningf("webdav: PUT %s ended after %d bytes (%v): keeping them", f.name, f.off, cause)
	}
	return cause
}

// closeUpload flushes what is buffered and commits the upload; a flush that
// fails leaves the chunks this open saved to no entry
func (f *WebDavFile) closeUpload() error {
	err := f.bufWriter.Close()
	if err != nil && !f.committing {
		f.fs.deleteChunks(f.saved)
	}
	return err
}

// deleteChunks removes chunks an upload saved that no entry refers to
func (fs *WebDavFileSystem) deleteChunks(chunks []*filer_pb.FileChunk) {
	var fileIds []string
	for _, chunk := range chunks {
		fileIds = append(fileIds, chunk.GetFileIdString())
	}
	if len(fileIds) == 0 {
		return
	}
	// the request may be gone, but Close holds the path's lock meanwhile
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	lookup := func(vids []string) (map[string]*operation.LookupResult, error) {
		results := make(map[string]*operation.LookupResult)
		err := fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
			resp, err := client.LookupVolume(ctx, &filer_pb.LookupVolumeRequest{VolumeIds: vids})
			if err != nil {
				return err
			}
			for vid, locs := range resp.LocationsMap {
				result := &operation.LookupResult{VolumeOrFileId: vid}
				for _, loc := range locs.Locations {
					result.Locations = append(result.Locations, operation.Location{
						Url:        loc.Url,
						PublicUrl:  loc.PublicUrl,
						DataCenter: loc.DataCenter,
						GrpcPort:   int(loc.GrpcPort),
					})
				}
				results[vid] = result
			}
			return nil
		})
		return results, err
	}
	for _, result := range operation.DeleteFileIdsWithLookupVolumeId(ctx, fs.option.GrpcDialOption, fileIds, false, lookup) {
		if result.Error != "" {
			glog.Warningf("webdav: delete unstored chunk %s: %s", result.FileId, result.Error)
		}
	}
}

func (f *WebDavFile) Read(p []byte) (readSize int, err error) {

	glog.V(2).Infof("WebDavFileSystem.Read %v", f.name)
	defer func() {
		// a COPY whose source read fails is cut short like a PUT's body
		if outcome, ok := f.requestContext().Value(putOutcomeKey{}).(*putOutcome); ok && outcome.copying && err != nil && err != io.EOF {
			outcome.bodyErr = err
		}
	}()

	if err = f.loadEntry(); err != nil {
		return 0, err
	}
	fileSize := int64(filer.FileSize(f.entry))
	if f.off >= fileSize {
		return 0, io.EOF
	}
	// loadEntry refused every other encrypted file
	if f.entry.SSEType() == filer_pb.SSEType_SSE_S3 {
		return f.readDecrypted(p)
	}
	// Inline content is the file's first bytes, up to its size (a size-only
	// shrink leaves the content); a larger size reads as zeros after it, from
	// the chunk reader below.
	if content := f.entry.Content; f.off < int64(len(content)) {
		readSize = copy(p, content[f.off:min(int64(len(content)), fileSize)])
		f.off += int64(readSize)
		return readSize, nil
	} else if len(content) > 0 && len(f.entry.GetChunks()) > 0 {
		// Content next to chunks means different things to different
		// writers: the chunks after it (a mount), or stale chunks a rewrite
		// of the content left behind (filer.SaveInsideFiler). Serve the
		// content alone, as before.
		return 0, io.EOF
	}
	if f.visibleIntervals == nil {
		f.visibleIntervals, err = filer.NonOverlappingVisibleIntervals(f.ctx, f.fs.filerClient.GetLookupFileIdFunction(), f.entry.GetChunks(), 0, fileSize)
		if err != nil {
			return 0, err
		}
		f.reader = nil
	}
	if f.reader == nil {
		chunkViews := filer.ViewFromVisibleIntervals(f.visibleIntervals, 0, fileSize)
		f.reader = filer.NewChunkReaderAtFromClient(f.ctx, f.fs.readerCache, chunkViews, fileSize, filer.DefaultPrefetchCount)
	}

	readSize, err = f.reader.ReadAt(p, f.off)

	glog.V(3).Infof("WebDavFileSystem.Read %v: [%d,%d)", f.name, f.off, f.off+int64(readSize))
	f.off += int64(readSize)

	if err != nil && err != io.EOF {
		glog.Errorf("file read %s: %v", f.name, err)
	}

	return

}

// loadEntry looks up the entry a read serves, refusing an encrypted one it
// may not decrypt, and has the filer cache content only a remote store holds.
func (f *WebDavFile) loadEntry() (err error) {
	if f.entry == nil {
		f.entry, _, _, err = filer_pb.GetEntry(context.Background(), f.fs, util.FullPath(f.name))
	}
	if f.entry == nil {
		return err
	}
	if err != nil {
		return err
	}
	if err := f.checkReadable(f.entry); err != nil {
		return err
	}
	if isDroppedLocalCopy(f.entry) {
		cached, err := f.fs.cacheRemoteContent(f.requestContext(), f.name, f.entry)
		if err != nil {
			return err
		}
		if err := f.checkReadable(cached); err != nil {
			return err
		}
		f.entry = cached
	}
	return nil
}

// checkReadable refuses an encrypted file, except an SSE-S3 one when SSE-S3
// is enabled from [s3.sse]. A COPY reads no encrypted file at all, even one
// S3 wrote after the COPY checked its source: it would store the plaintext as
// the copy.
func (f *WebDavFile) checkReadable(entry *filer_pb.Entry) error {
	t := sseTypeOf(entry)
	if outcome, ok := f.requestContext().Value(putOutcomeKey{}).(*putOutcome); ok && outcome.copying && t != filer_pb.SSEType_NONE {
		return errEncryptedContent
	}
	if !sseReadable(t, f.fs.sseEnabled()) {
		return errEncryptedContent
	}
	return nil
}

// readDecrypted reads the plaintext of an SSE-S3 file. The stored bytes come
// through the shared reader cache like any file's; each read decrypts only
// the range it returns, so a Range GET starts where it asks.
func (f *WebDavFile) readDecrypted(p []byte) (int, error) {
	if f.plain == nil {
		ctx := f.requestContext()
		var chunks []*filer_pb.FileChunk
		var reader *filer.ChunkReadAt
		var stored io.ReaderAt
		if len(f.entry.GetChunks()) > 0 {
			lookup := f.fs.filerClient.GetLookupFileIdFunction()
			var err error
			if chunks, _, err = filer.ResolveChunkManifest(ctx, lookup, f.entry.GetChunks(), 0, math.MaxInt64, f.fs.filerClient, true); err != nil {
				return 0, err
			}
			fileSize := int64(filer.FileSize(f.entry))
			visibles, err := filer.NonOverlappingVisibleIntervals(ctx, lookup, chunks, 0, fileSize)
			if err != nil {
				return 0, err
			}
			reader = filer.NewChunkReaderAtFromClient(ctx, f.fs.readerCache, filer.ViewFromVisibleIntervals(visibles, 0, fileSize), fileSize, filer.DefaultPrefetchCount)
			// only ReadAt: closing the reader would destroy the shared
			// cache; Close releases its stream instead
			stored = struct{ io.ReaderAt }{reader}
		}
		plain, err := s3_sse.NewReaderAt(f.entry, chunks, stored, f.fs.option.SSEKeyManager)
		if err != nil {
			if reader != nil {
				reader.ReleaseStream()
			}
			return 0, err
		}
		f.reader = reader
		f.plain = plain
	}
	n, err := f.plain.ReadAt(p, f.off)
	f.off += int64(n)
	if err != nil && err != io.EOF {
		glog.Errorf("file read %s: %v", f.name, err)
	}
	return n, err
}

func (f *WebDavFile) Readdir(count int) (ret []os.FileInfo, err error) {

	glog.V(2).Infof("WebDavFileSystem.Readdir %v count %d", f.name, count)

	dir, _ := util.FullPath(f.name).DirAndName()

	ctx := f.requestContext()
	listed := listedEntriesFrom(ctx)

	err = filer_pb.ReadDirAllEntries(ctx, f.fs, util.FullPath(dir), "", func(entry *filer_pb.Entry, isLast bool) error {
		childPath := util.NewFullPath(dir, entry.Name)
		fi := toFileInfo(childPath, entry)

		glog.V(4).Infof("entry: %v", fi.name)

		listed.put(string(childPath), fi)

		ret = append(ret, fi)
		return nil
	})
	if err != nil {
		return nil, err
	}

	old := f.off
	if old >= int64(len(ret)) {
		if count > 0 {
			return nil, io.EOF
		}
		return nil, nil
	}
	if count > 0 {
		f.off += int64(count)
		if f.off > int64(len(ret)) {
			f.off = int64(len(ret))
		}
	} else {
		f.off = int64(len(ret))
		old = 0
	}

	return ret[old:f.off], nil
}

func (f *WebDavFile) Seek(offset int64, whence int) (int64, error) {

	glog.V(2).Infof("WebDavFile.Seek %v %v %v", f.name, offset, whence)

	ctx := f.requestContext()

	base := f.off
	switch whence {
	case io.SeekStart:
		base = 0
	case io.SeekCurrent:
	case io.SeekEnd:
		fi, err := f.fs.stat(ctx, f.name)
		if err != nil {
			return f.off, err
		}
		base = fi.Size()
	default:
		return f.off, fmt.Errorf("seek %s: invalid whence %d", f.name, whence)
	}
	if base < 0 || offset < -base || offset > math.MaxInt64-base {
		return f.off, fmt.Errorf("seek %s: position %d%+d is out of range", f.name, base, offset)
	}
	f.off = base + offset
	return f.off, nil
}

func (f *WebDavFile) Stat() (os.FileInfo, error) {

	glog.V(2).Infof("WebDavFile.Stat %v", f.name)

	if (f.replacing || f.createdEntry) && f.entry != nil {
		// what Close stores, whether or not the file it replaces is still there
		return toFileInfo(util.FullPath(f.name), f.entry), nil
	}
	fi, err := f.fs.stat(f.requestContext(), f.name)
	if outcome, ok := f.requestContext().Value(putOutcomeKey{}).(*putOutcome); ok && err == nil {
		outcome.sourceIsDir = fi.IsDir()
		// the X-OC-Mtime of a COPY is for the file it was sent with
		if outcome.copying && fi.IsDir() {
			outcome.mtime = 0
		}
	}
	return fi, err
}

// the context of the request that opened the file, or a bare one for files
// opened outside a request
func (f *WebDavFile) requestContext() context.Context {
	if f.ctx != nil {
		return f.ctx
	}
	return context.Background()
}
