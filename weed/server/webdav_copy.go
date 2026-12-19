package weed_server

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"time"

	"golang.org/x/net/webdav"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

type copyFileKey struct{}

// errReplaceDirWithFile signals CloseFunc to swap an overwriting single-file
// COPY into place after parking the existing directory aside.
var errReplaceDirWithFile = errors.New("replace directory with copied file")

type copyFileState struct {
	overwrite bool
	readErr   error
	err       error
}

func isWebDavFS(fs webdav.FileSystem) bool {
	for {
		switch t := fs.(type) {
		case wrappedFs:
			fs = t.FileSystem
		case *WebDavFileSystem:
			return true
		default:
			return false
		}
	}
}

// copyFileHandler keeps single-file COPY destinations untouched until Close
// commits the upload, so a source read failure leaves no partial file behind.
func (h copyMoveGuardHandler) copyFileHandler(r *http.Request) http.Handler {
	next, ok := h.next.(*webdav.Handler)
	if !ok || !isWebDavFS(next.FileSystem) {
		return h.next
	}
	u, err := url.Parse(r.Header.Get("Destination"))
	if err != nil || u.Host != "" && u.Host != r.Host {
		return h.next
	}
	dstClean := path.Clean("/" + u.Path)
	if dstClean == "/" {
		return h.next
	}
	state := &copyFileState{overwrite: r.Header.Get("Overwrite") != "F"}
	inner := *next
	inner.FileSystem = copyFileFS{FileSystem: next.FileSystem, dst: dstClean, state: state}
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		inner.ServeHTTP(&copyFileWriter{ResponseWriter: w, r: r, state: state}, r)
	})
}

type copyFileFS struct {
	webdav.FileSystem
	dst   string
	state *copyFileState
}

func (f copyFileFS) RemoveAll(ctx context.Context, name string) error {
	if path.Clean("/"+name) == f.dst {
		// Protection is checked in WebDavFileSystem.OpenFile before writing.
		return nil
	}
	return f.FileSystem.RemoveAll(ctx, name)
}

func (f copyFileFS) OpenFile(ctx context.Context, name string, flag int, perm os.FileMode) (webdav.File, error) {
	if flag&os.O_CREATE != 0 {
		return f.FileSystem.OpenFile(context.WithValue(ctx, copyFileKey{}, f.state), name, flag, perm)
	}
	file, err := f.FileSystem.OpenFile(ctx, name, flag, perm)
	if err != nil {
		return nil, err
	}
	return copyReadFile{File: file, state: f.state}, nil
}

type copyReadFile struct {
	webdav.File
	state *copyFileState
}

func (f copyReadFile) Read(p []byte) (int, error) {
	n, err := f.File.Read(p)
	if err != nil && err != io.EOF && f.state.readErr == nil {
		f.state.readErr = err
	}
	return n, err
}

type copyFileWriter struct {
	http.ResponseWriter
	r         *http.Request
	state     *copyFileState
	rewritten bool
}

func (w *copyFileWriter) WriteHeader(code int) {
	if code == http.StatusInternalServerError {
		var rce remoteCacheError
		switch {
		case errors.Is(w.state.readErr, errEncryptedContent):
			code = http.StatusForbidden
		case errors.As(w.state.readErr, &rce):
			code = remoteFailureStatus(w.ResponseWriter, w.r, w.state.readErr)
		case errors.Is(w.state.err, os.ErrExist):
			code = http.StatusPreconditionFailed
		case errors.Is(w.state.err, os.ErrPermission):
			code = http.StatusForbidden
		default:
			w.ResponseWriter.WriteHeader(code)
			return
		}
		w.rewritten = true
		http.Error(w.ResponseWriter, http.StatusText(code), code)
		return
	}
	if code == http.StatusForbidden && !w.state.overwrite && errors.Is(w.state.err, os.ErrExist) {
		w.rewritten = true
		http.Error(w.ResponseWriter, http.StatusText(http.StatusPreconditionFailed), http.StatusPreconditionFailed)
		return
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *copyFileWriter) Write(b []byte) (int, error) {
	if w.rewritten {
		return len(b), nil
	}
	return w.ResponseWriter.Write(b)
}

// replaceDirectoryWithEntry commits an overwriting single-file COPY onto a
// directory by creating a sibling entry first and swapping it into place with
// renameOverTarget, so the directory survives if anything fails.
func (f *WebDavFile) replaceDirectoryWithEntry(ctx context.Context, dir string, chunks []*filer_pb.FileChunk) error {
	stageName := fmt.Sprintf(".webdav-copy-%08x%08x", uint32(util.RandomInt32()), uint32(util.RandomInt32()))
	stagePath := string(util.NewFullPath(dir, stageName))
	stagedEntry := proto.Clone(f.entry).(*filer_pb.Entry)
	stagedEntry.Name = stageName
	err := f.fs.WithFilerClient(false, func(client filer_pb.SeaweedFilerClient) error {
		_, err := filer_pb.CreateEntryWithResponse(ctx, client, &filer_pb.CreateEntryRequest{
			Directory:  dir,
			Entry:      stagedEntry,
			OExcl:      true,
			Signatures: []int32{f.fs.signature},
		})
		return err
	})
	if err != nil {
		f.fs.deleteChunks(chunks)
		return fmt.Errorf("create staged copy %s: %w", stagePath, err)
	}
	if err := renameOverTarget(ctx, f.fs, stagePath, f.name); err != nil {
		cleanupCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Minute)
		defer cancel()
		if removeErr := f.fs.RemoveAll(cleanupCtx, stagePath); removeErr != nil && !os.IsNotExist(removeErr) {
			glog.WarningfCtx(cleanupCtx, "staged COPY %s remains after failed remove: %v", stagePath, removeErr)
		}
		return err
	}
	return nil
}
