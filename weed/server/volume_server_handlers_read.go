package weed_server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"mime"
	"net/http"
	"net/url"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"github.com/seaweedfs/seaweedfs/weed/util/mem"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/images"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const reqIsProxied = "proxied"

// respVolumeNotLocal marks a volume-level 404 from this server: the 404 says
// nothing about the file. util_http.VolumeNoLocationValue means the master
// listed no other server holding the volume; util_http.VolumeNotLocalValue
// means only that this server did not answer it from a local volume.
const respVolumeNotLocal = util_http.VolumeNotLocalHeader

func NotFound(w http.ResponseWriter) {
	stats.VolumeServerFileReadFailures.Inc()
	stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorGetNotFound).Inc()
	w.WriteHeader(http.StatusNotFound)
}

func InternalError(w http.ResponseWriter, r *http.Request, err error) {
	stats.VolumeServerFileReadFailures.Inc()
	stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorGetInternal).Inc()
	if err == nil {
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	if r.Method == http.MethodHead {
		glog.V(0).Infof("response method:%s URL:%s with httpStatus:%d and error:%v",
			r.Method, redactedURL(r), http.StatusInternalServerError, err)
		w.WriteHeader(http.StatusInternalServerError)
		return
	}
	writeJsonError(w, r, http.StatusInternalServerError, err)
}

// hopByHopHeaders names the fields that describe a single hop and must not
// be relayed: the fixed hop-by-hop set plus every field the header's own
// Connection values nominate (RFC 9110 7.6.1).
func hopByHopHeaders(h http.Header, extra ...string) map[string]bool {
	drop := map[string]bool{
		"Connection": true, "Keep-Alive": true, "Te": true, "Trailer": true,
		"Upgrade": true, "Proxy-Connection": true, "Proxy-Authenticate": true, "Proxy-Authorization": true,
	}
	for _, v := range h.Values("Connection") {
		for _, token := range strings.Split(v, ",") {
			if name := http.CanonicalHeaderKey(strings.TrimSpace(token)); name != "" {
				drop[name] = true
			}
		}
	}
	for _, name := range extra {
		drop[http.CanonicalHeaderKey(name)] = true
	}
	return drop
}

// proxyReqToTargetServer answers a read of a volume that is not here.
func (vs *VolumeServer) proxyReqToTargetServer(w http.ResponseWriter, r *http.Request) {
	vid, _, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		glog.V(2).Infof("parsing vid %s: %v", r.URL.Path, err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	answered, err, noLocation := vs.forwardRead(w, r, volumeId)
	switch {
	case answered:
	case err != nil && vs.ReadMode == "proxy":
		InternalError(w, r, nil)
	default:
		if err == nil && noLocation && !vs.hasVolume(volumeId) {
			// No other server has the volume: like a forwarded read the 404
			// says nothing about the file, and no other server holds it.
			// Re-check local presence: the volume can be mounted after
			// GetOrHeadHandler found it absent, and then it is not missing
			// anywhere.
			w.Header().Set(respVolumeNotLocal, util_http.VolumeNoLocationValue)
		} else {
			// A volume-level 404 that does not confirm the volume is missing:
			// a lookup that failed in redirect mode, listed servers that only
			// answered marked 404s, or a volume mounted here after
			// GetOrHeadHandler found it absent. Mark it not-local (another
			// server may hold the volume) so it is not taken for a missing
			// needle.
			w.Header().Set(respVolumeNotLocal, util_http.VolumeNotLocalValue)
		}
		stats.VolumeServerFileReadInvalidNeedles.Inc()
		NotFound(w)
	}
}

// forwardRead lets another server that has the volume answer the read, by proxy
// or redirect. The locations are cached for minutes, so when they turn out to be
// old, a server being down or without the volume, the master is asked again. A
// redirect does not show that, so it takes no cached ones. It returns whether the
// read is answered, or its client gone. If not, err is what failed last: the file
// can be on a server that is down, although the master lists none. It is nil when
// no other server has the volume. noLocation reports whether the master listed
// no other usable server for the volume; it is false when listed servers were
// exhausted with marked 404s (the volume's location is still unknown) or the
// lookup failed.
func (vs *VolumeServer) forwardRead(w http.ResponseWriter, r *http.Request, volumeId needle.VolumeId) (answered bool, err error, noLocation bool) {
	asked := make(map[string]bool)
	for stale, round := true, 0; stale && round < 2; round++ {
		targets, listed, lookupErr := vs.lookupReadTargets(r.Context(), volumeId)
		if r.Context().Err() != nil {
			return true, nil, false
		}
		if lookupErr != nil {
			glog.V(0).InfofCtx(r.Context(), "lookup error: %v %s", lookupErr, r.URL.Path)
			return false, lookupErr, false
		}
		stale = listed && !vs.hasVolume(volumeId)
		noLocation = len(targets) == 0
		for _, target := range targets {
			if vs.ReadMode != "proxy" {
				stats.VolumeServerHandlerCounter.WithLabelValues(stats.ReadRedirectReq).Inc()
				http.Redirect(w, r, forwardedURL(r, target).String(), http.StatusMovedPermanently)
				return true, nil, false
			}
			if asked[target.Host] {
				stale = true // it failed, whatever the master says
				continue
			}
			if len(asked) == 0 {
				stats.VolumeServerHandlerCounter.WithLabelValues(stats.ReadProxyReq).Inc()
			}
			asked[target.Host] = true
			response, proxyErr := vs.proxyRead(r, target)
			if r.Context().Err() != nil {
				util_http.CloseResponse(response)
				return true, nil, false
			}
			if proxyErr != nil {
				stale, err = true, proxyErr
				continue
			}
			if response.StatusCode == http.StatusNotFound && response.Header.Get(respVolumeNotLocal) != "" {
				stale, noLocation = true, false
				util_http.CloseResponse(response)
				continue
			}
			relayResponse(w, response)
			return true, nil, false
		}
		if stale {
			operation.InvalidateVolumeIdLocationCache(volumeId.String())
		}
	}
	return false, err, noLocation && err == nil
}

func (vs *VolumeServer) hasVolume(volumeId needle.VolumeId) bool {
	_, hasEcVolume := vs.store.FindEcVolume(volumeId)
	return hasEcVolume || vs.store.HasVolume(volumeId)
}

// lookupReadTargets returns the other servers that have the volume, in random
// order, and whether this one is listed too.
func (vs *VolumeServer) lookupReadTargets(ctx context.Context, volumeId needle.VolumeId) (targets []*url.URL, listed bool, err error) {
	lookupResults, err := operation.LookupVolumeIdsWithContext(ctx, vs.GetMaster, vs.grpcDialOption, []string{volumeId.String()}, vs.ReadMode == "proxy")
	lookupResult := lookupResults[volumeId.String()]
	if err != nil || lookupResult == nil {
		return nil, false, err
	}
	location := util.JoinHostPort(vs.store.Ip, vs.store.Port)
	for _, loc := range lookupResult.Locations {
		if pb.ServerAddress(loc.Url).ToHttpAddress() == location {
			listed = true
			continue
		}
		rawURL, normalizeErr := util_http.NormalizeUrl(loc.Url)
		if normalizeErr != nil {
			continue
		}
		if target, parseErr := url.Parse(rawURL); parseErr == nil && target.Host != "" {
			targets = append(targets, target)
		}
	}
	if len(lookupResult.Locations) > 0 && len(targets) == 0 {
		stats.VolumeServerHandlerCounter.WithLabelValues(stats.EmptyReadProxyLoc).Inc()
		glog.V(0).Infof("no other server has volume %d: %+v, %s", volumeId, lookupResult.Locations, location)
	}
	rand.Shuffle(len(targets), func(i, j int) { targets[i], targets[j] = targets[j], targets[i] })
	return targets, listed, nil
}

// forwardedURL is the address of what r asks for on target: the path and query
// are kept, jwt and resizing included.
func forwardedURL(r *http.Request, target *url.URL) *url.URL {
	forwarded := *r.URL
	forwarded.Scheme, forwarded.Host = target.Scheme, target.Host
	query := r.URL.Query()
	query.Set(reqIsProxied, "true")
	forwarded.RawQuery = query.Encode()
	return &forwarded
}

// proxyRead sends the read to target.
func (vs *VolumeServer) proxyRead(r *http.Request, target *url.URL) (*http.Response, error) {
	request, err := http.NewRequestWithContext(r.Context(), r.Method, forwardedURL(r, target).String(), nil)
	if err != nil {
		glog.V(0).Infof("failed to instance http request of url %s: %v", redactedURL(r), err)
		return nil, err
	}
	// the proxied request carries no body, so it must not forward this
	// hop's framing either
	hopByHop := hopByHopHeaders(r.Header, "Host", "Content-Length", "Transfer-Encoding")
	for k, vv := range r.Header {
		if hopByHop[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vv {
			request.Header.Add(k, v)
		}
	}

	response, err := util_http.GetGlobalHttpClient().Do(request)
	if err != nil && r.Context().Err() == nil {
		stats.VolumeServerHandlerCounter.WithLabelValues(stats.FailedReadProxyReq).Inc()
		glog.V(0).Infof("request remote url %s: %v", redactedURL(request), err)
	}
	return response, err
}

// relayResponse sends the target's answer to the client.
func relayResponse(w http.ResponseWriter, response *http.Response) {
	defer util_http.CloseResponse(response)
	respHopByHop := hopByHopHeaders(response.Header)
	for k, vv := range response.Header {
		if k == "Server" || respHopByHop[http.CanonicalHeaderKey(k)] {
			continue
		}
		for _, v := range vv {
			w.Header().Add(k, v)
		}
	}
	w.WriteHeader(response.StatusCode)
	buf := mem.Allocate(128 * 1024)
	defer mem.Free(buf)
	if _, err := io.CopyBuffer(w, response.Body, buf); err != nil && response.Request.Context().Err() == nil {
		// Without a Content-Length, as of an answer decompressed on the way, the
		// client would take what it got for all of it.
		glog.V(0).Infof("relay the answer to %s: %v", redactedURL(response.Request), err)
		panic(http.ErrAbortHandler)
	}
}

// notModified checks If-Modified-Since only when there is no If-None-Match
// (RFC 9110 13.2.2).
func notModified(r *http.Request, etag string, lastModified uint64) bool {
	if inm := r.Header.Values("If-None-Match"); len(inm) != 0 {
		return util.ETagListMatches(strings.Join(inm, ","), etag, true)
	}
	ims := r.Header.Get("If-Modified-Since")
	if ims == "" || lastModified == 0 {
		return false
	}
	t, err := time.Parse(http.TimeFormat, ims)
	return err == nil && t.Unix() >= int64(lastModified)
}

func (vs *VolumeServer) GetOrHeadHandler(w http.ResponseWriter, r *http.Request) {
	n := new(needle.Needle)
	vid, fid, filename, ext, _ := parseURLPath(r.URL.Path)

	if !vs.maybeCheckJwtAuthorization(r, vid, fid, false) {
		writeJsonError(w, r, http.StatusUnauthorized, errors.New("wrong jwt"))
		return
	}

	volumeId, err := needle.NewVolumeId(vid)
	if err != nil {
		glog.V(2).Infof("parsing vid %s: %v", r.URL.Path, err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}
	err = n.ParsePath(fid)
	if err != nil {
		glog.V(2).Infof("parsing fid %s: %v", r.URL.Path, err)
		w.WriteHeader(http.StatusBadRequest)
		return
	}

	// glog.V(4).Infoln("volume", volumeId, "reading", n)
	hasVolume := vs.store.HasVolume(volumeId)
	_, hasEcVolume := vs.store.FindEcVolume(volumeId)
	if !hasVolume && !hasEcVolume {
		if vs.ReadMode == "local" || r.URL.Query().Get(reqIsProxied) == "true" {
			stats.VolumeServerFileReadInvalidNeedles.Inc()
			glog.V(0).Infoln("volume is not local:", err, r.URL.Path)
			w.Header().Set(respVolumeNotLocal, util_http.VolumeNotLocalValue)
			NotFound(w)
			return
		}
		vs.proxyReqToTargetServer(w, r)
		return
	}
	cookie := n.Cookie

	readOption := &storage.ReadOption{
		ReadDeleted:    r.FormValue("readDeleted") == "true",
		HasSlowRead:    vs.hasSlowRead,
		ReadBufferSize: vs.readBufferSizeMB * 1024 * 1024,
	}

	var count int
	var memoryCost types.Size
	readOption.AttemptMetaOnly, readOption.MustMetaOnly, readOption.HasRange = shouldAttemptStreamWrite(hasVolume, ext, r)
	reservation := downloadReservationOf(r.Context())
	onReadSizeFn := func(size types.Size) {
		if reservation != nil {
			// handleGetRequest reserved this read's size before it started.
			vs.chargeReservedRead(reservation, int64(size))
			return
		}
		memoryCost = size
		atomic.AddInt64(&vs.inFlightDownloadDataSize, int64(memoryCost))
	}

	if hasVolume {
		count, err = vs.store.ReadVolumeNeedle(volumeId, n, readOption, onReadSizeFn)
	} else if hasEcVolume {
		count, err = vs.store.ReadEcShardNeedle(volumeId, n, onReadSizeFn)
	}

	defer func() {
		atomic.AddInt64(&vs.inFlightDownloadDataSize, -int64(memoryCost))
		if vs.concurrentDownloadLimit != 0 {
			vs.inFlightDownloadDataLimitCond.L.Lock()
			vs.inFlightDownloadDataLimitCond.Broadcast()
			vs.inFlightDownloadDataLimitCond.L.Unlock()
		}
	}()

	if err != nil && hasVolume && !vs.store.HasVolume(volumeId) {
		// The volume left meanwhile. ec.encode leaves its shards here or on other servers.
		vs.GetOrHeadHandler(w, r)
		return
	}
	if err != nil && err != storage.ErrorDeleted && hasVolume {
		glog.V(4).Infof("read needle: %v", err)
		// start to fix it from other replicas, if not deleted and hasVolume and is not a replicated request
	}
	// glog.V(4).Infoln("read bytes", count, "error", err)
	if err != nil || count < 0 {
		glog.V(3).Infof("read %s isNormalVolume %v error: %v", r.URL.Path, hasVolume, err)
		invalid_needle := err == storage.ErrorNotFound || errors.Is(err, erasure_coding.NotFoundError)
		if invalid_needle {
			stats.VolumeServerFileReadInvalidNeedles.Inc()
		}
		if invalid_needle || err == storage.ErrorDeleted {
			NotFound(w)
		} else {
			InternalError(w, r, err)
		}
		return
	}
	if n.Cookie != cookie {
		// A meta-only read ended the request; record its success.
		if readOption.IsMetaOnly {
			if v := vs.store.GetVolume(volumeId); v != nil {
				v.NoteMetaOnlySuccess()
			}
		}
		glog.V(0).Infof("request %s with cookie:%x expected:%x from %s agent %s", r.URL.Path, cookie, n.Cookie, r.RemoteAddr, r.UserAgent())
		NotFound(w)
		return
	}
	if hasVolume && r.Method == http.MethodGet {
		// Looked up after the read, so a remount in between credits the
		// volume that serves it now.
		if v := vs.store.GetVolume(volumeId); v != nil {
			v.NoteClientRead()
		}
	}
	if n.LastModified != 0 {
		w.Header().Set("Last-Modified", time.Unix(int64(n.LastModified), 0).UTC().Format(http.TimeFormat))
	}
	SetEtag(w, n.Etag())
	if notModified(r, n.Etag(), n.LastModified) {
		if readOption.IsMetaOnly {
			if v := vs.store.GetVolume(volumeId); v != nil {
				v.NoteMetaOnlySuccess()
			}
		}
		w.WriteHeader(http.StatusNotModified)
		return
	}

	if n.HasPairs() {
		pairMap := make(map[string]string)
		err = json.Unmarshal(n.Pairs, &pairMap)
		if err != nil {
			glog.V(0).Infoln("Unmarshal pairs error:", err)
		}
		for k, v := range pairMap {
			if !needle.IsFramingPair(k) {
				w.Header().Set(k, v)
			}
		}
	}

	if vs.tryHandleChunkedFile(n, filename, ext, w, r) {
		return
	}

	if n.NameSize > 0 && filename == "" {
		filename = string(n.Name)
		if ext == "" {
			ext = filepath.Ext(filename)
		}
	}
	mtype := ""
	if n.MimeSize > 0 {
		mt := string(n.Mime)
		if !strings.HasPrefix(mt, "application/octet-stream") {
			mtype = mt
		}
	}

	if n.IsCompressed() {
		_, _, _, shouldResize := shouldResizeImages(ext, r)
		_, _, _, _, shouldCrop := shouldCropImages(ext, r)
		if shouldResize || shouldCrop {
			if data, err := util.DecompressData(n.Data); errors.Is(err, util.ErrOverSizeLimit) {
				writeJsonError(w, r, http.StatusRequestEntityTooLarge, err)
				return
			} else if err != nil {
				glog.V(0).Infoln("ungzip error:", err, r.URL.Path)
			} else {
				n.Data = data
			}
			// } else if strings.Contains(r.Header.Get("Accept-Encoding"), "zstd") && util.IsZstdContent(n.Data) {
			//	w.Header().Set("Content-Encoding", "zstd")
		} else if r.Header.Get("Range") == "" && strings.Contains(r.Header.Get("Accept-Encoding"), "gzip") && util.IsGzippedContent(n.Data) {
			// A range is over the decoded bytes, so only a whole read passes gzip through.
			w.Header().Set("Content-Encoding", "gzip")
		} else {
			// data that does not decompress is served as stored
			if data, err := util.DecompressData(n.Data); errors.Is(err, util.ErrOverSizeLimit) {
				writeJsonError(w, r, http.StatusRequestEntityTooLarge, err)
				return
			} else if err != nil {
				glog.V(0).Infoln("uncompress error:", err, r.URL.Path)
			} else {
				n.Data = data
			}
		}
	}

	if !readOption.IsMetaOnly {
		rs := conditionallyCropImages(bytes.NewReader(n.Data), ext, r)
		rs = conditionallyResizeImages(rs, ext, r)
		if e := writeResponseContent(filename, mtype, rs, w, r); e != nil {
			glog.V(2).Infoln("response write error:", e)
		}
	} else {
		vs.streamWriteResponseContent(filename, mtype, volumeId, n, w, r, readOption)
	}
}

// shouldAttemptStreamWrite picks the ReadOption flags that let a GET or HEAD
// skip the payload read: AttemptMetaOnly, MustMetaOnly and HasRange.
func shouldAttemptStreamWrite(hasLocalVolume bool, ext string, r *http.Request) (shouldAttempt bool, mustMetaOnly bool, hasRange bool) {
	if !hasLocalVolume {
		return false, false, false
	}
	if len(ext) > 0 {
		ext = strings.ToLower(ext)
	}
	_, _, _, shouldResize := shouldResizeImages(ext, r)
	_, _, _, _, shouldCrop := shouldCropImages(ext, r)
	if shouldResize || shouldCrop {
		// A transformed image's length is not the needle's; the payload is
		// needed to answer — also true for HEAD, which reports it.
		return false, false, false
	}
	if r.Method == http.MethodHead {
		// Attempt only, so a needle up to PagedReadLimit is still read whole:
		// on a spinning disk one read is cheaper than a header read followed
		// by a trailer read.
		return true, false, false
	}
	if ext == "" {
		// The stored name may still make this an image to resize or crop,
		// which needs the payload.
		_, _, _, resizeIfImage := shouldResizeImages(".jpg", r)
		_, _, _, _, cropIfImage := shouldCropImages(".jpg", r)
		if resizeIfImage || cropIfImage {
			return true, false, false
		}
	}
	// A range streams only its bytes, so a small needle is not read whole.
	return true, false, r.Header.Get("Range") != ""
}

func (vs *VolumeServer) tryHandleChunkedFile(n *needle.Needle, fileName string, ext string, w http.ResponseWriter, r *http.Request) (processed bool) {
	if !n.IsChunkedManifest() || r.URL.Query().Get("cm") == "false" {
		return false
	}

	chunkManifest, e := operation.LoadChunkManifest(n.Data, n.IsCompressed())
	if e != nil {
		glog.V(0).Infof("load chunked manifest (%s) error: %v", r.URL.Path, e)
		return false
	}
	// The chunks are read with GETs that may come back to this server and
	// reserve their own sizes. Were the manifest's reservation held while
	// they wait for budget, a manifest could keep its own chunks waiting until
	// they time out, so it is given back now that the manifest is read.
	if reservation := downloadReservationOf(r.Context()); reservation != nil {
		vs.releaseReservedRead(reservation)
	}
	if fileName == "" && chunkManifest.Name != "" {
		fileName = chunkManifest.Name
	}

	if ext == "" {
		ext = filepath.Ext(fileName)
	}

	mType := ""
	if chunkManifest.Mime != "" {
		mt := chunkManifest.Mime
		if !strings.HasPrefix(mt, "application/octet-stream") {
			mType = mt
		}
	}

	w.Header().Set("X-File-Store", "chunked")

	chunkedFileReader := operation.NewChunkedFileReader(chunkManifest.Chunks, vs.GetMaster(context.Background()), vs.grpcDialOption)
	defer chunkedFileReader.Close()
	// The request was authorized for the manifest; its chunks are read with
	// this server's own token for each.
	chunkedFileReader.ReadJwt = func(fileId string) string {
		return string(security.GenJwtForVolumeServer(vs.guard.ReadSigningKey(), vs.guard.ReadExpiresAfterSec(), fileId))
	}

	rs := conditionallyCropImages(chunkedFileReader, ext, r)
	rs = conditionallyResizeImages(rs, ext, r)

	if e := writeResponseContent(fileName, mType, rs, w, r); e != nil {
		glog.V(2).Infoln("response write error:", e)
	}
	return true
}

func conditionallyResizeImages(originalDataReaderSeeker io.ReadSeeker, ext string, r *http.Request) io.ReadSeeker {
	rs := originalDataReaderSeeker
	if len(ext) > 0 {
		ext = strings.ToLower(ext)
	}
	width, height, mode, shouldResize := shouldResizeImages(ext, r)
	if shouldResize {
		rs, _, _ = images.Resized(r.Context(), ext, originalDataReaderSeeker, width, height, mode)
	}
	return rs
}

func shouldResizeImages(ext string, r *http.Request) (width, height int, mode string, shouldResize bool) {
	if ext == ".png" || ext == ".jpg" || ext == ".jpeg" || ext == ".gif" || ext == ".webp" {
		if r.FormValue("width") != "" {
			width, _ = strconv.Atoi(r.FormValue("width"))
		}
		if r.FormValue("height") != "" {
			height, _ = strconv.Atoi(r.FormValue("height"))
		}
	}
	mode = r.FormValue("mode")
	shouldResize = width > 0 || height > 0
	return
}

func conditionallyCropImages(originalDataReaderSeeker io.ReadSeeker, ext string, r *http.Request) io.ReadSeeker {
	rs := originalDataReaderSeeker
	if len(ext) > 0 {
		ext = strings.ToLower(ext)
	}
	x1, y1, x2, y2, shouldCrop := shouldCropImages(ext, r)
	if shouldCrop {
		var err error
		rs, err = images.Cropped(r.Context(), ext, rs, x1, y1, x2, y2)
		if err != nil {
			glog.Errorf("Cropping images error: %s", err)
		}
	}
	return rs
}

func shouldCropImages(ext string, r *http.Request) (x1, y1, x2, y2 int, shouldCrop bool) {
	if ext == ".png" || ext == ".jpg" || ext == ".jpeg" || ext == ".gif" {
		if r.FormValue("crop_x1") != "" {
			x1, _ = strconv.Atoi(r.FormValue("crop_x1"))
		}
		if r.FormValue("crop_y1") != "" {
			y1, _ = strconv.Atoi(r.FormValue("crop_y1"))
		}
		if r.FormValue("crop_x2") != "" {
			x2, _ = strconv.Atoi(r.FormValue("crop_x2"))
		}
		if r.FormValue("crop_y2") != "" {
			y2, _ = strconv.Atoi(r.FormValue("crop_y2"))
		}
	}
	shouldCrop = x1 >= 0 && y1 >= 0 && x2 > x1 && y2 > y1
	return
}

func writeResponseContent(filename, mimeType string, rs io.ReadSeeker, w http.ResponseWriter, r *http.Request) error {
	totalSize, e := rs.Seek(0, 2)
	if mimeType == "" {
		if ext := filepath.Ext(filename); ext != "" {
			mimeType = mime.TypeByExtension(ext)
		}
	}
	if mimeType != "" {
		w.Header().Set("Content-Type", mimeType)
	}
	w.Header().Set("Accept-Ranges", "bytes")

	AdjustPassthroughHeaders(w, r, filename)

	if r.Method == http.MethodHead {
		w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
		return nil
	}

	return ProcessRangeRequest(r, w, totalSize, mimeType, func(offset int64, size int64) (filer.DoStreamContent, error) {
		return func(writer io.Writer) error {
			if _, e = rs.Seek(offset, 0); e != nil {
				return e
			}
			_, e = io.CopyN(writer, rs, size)
			return e
		}, nil
	})
}

func (vs *VolumeServer) streamWriteResponseContent(filename string, mimeType string, volumeId needle.VolumeId, n *needle.Needle, w http.ResponseWriter, r *http.Request, readOption *storage.ReadOption) {
	totalSize := int64(n.DataSize)
	if mimeType == "" {
		if ext := filepath.Ext(filename); ext != "" {
			mimeType = mime.TypeByExtension(ext)
		}
	}
	if mimeType != "" {
		w.Header().Set("Content-Type", mimeType)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	AdjustPassthroughHeaders(w, r, filename)

	if r.Method == http.MethodHead {
		// HEAD ends at the metadata read; record its success.
		if v := vs.store.GetVolume(volumeId); v != nil {
			v.NoteMetaOnlySuccess()
		}
		w.Header().Set("Content-Length", strconv.FormatInt(totalSize, 10))
		return
	}

	var encoded *needle.Needle // for the ranges that follow
	ProcessRangeRequest(r, w, totalSize, mimeType, func(offset int64, size int64) (filer.DoStreamContent, error) {
		return func(writer io.Writer) error {
			var sent sentBytes
			err := vs.store.ReadVolumeNeedleDataInto(volumeId, n, readOption, io.MultiWriter(writer, &sent), offset, size)
			if err != nil && r.Context().Err() == nil && !vs.store.HasVolume(volumeId) && vs.hasVolume(volumeId) {
				if encoded == nil {
					if encoded, err = vs.readFromEcShards(volumeId, n); err != nil {
						return err
					}
				}
				part := encoded.Data[offset : offset+size]
				if needle.NewCRC(part[:sent.size]) != sent.crc {
					return fmt.Errorf("volume %d needle %s: the first %d bytes sent were damaged", volumeId, n.Id, sent.size)
				}
				_, err = writer.Write(part[sent.size:])
			}
			return err
		}, nil
	})

}

// sentBytes counts and sums the bytes written to it.
type sentBytes struct {
	size int64
	crc  needle.CRC
}

func (s *sentBytes) Write(p []byte) (int, error) {
	s.size += int64(len(p))
	s.crc = s.crc.Update(p)
	return len(p), nil
}

// readFromEcShards reads n again, whose volume ec.encode has deleted since.
func (vs *VolumeServer) readFromEcShards(volumeId needle.VolumeId, n *needle.Needle) (*needle.Needle, error) {
	encoded := &needle.Needle{Id: n.Id}
	if _, err := vs.store.ReadEcShardNeedle(volumeId, encoded, nil); err != nil {
		return nil, err
	}
	// The metadata read keeps a pre-3.09 checksum as it is stored.
	sameChecksum := encoded.Checksum == n.Checksum || encoded.Checksum.Value() == uint32(n.Checksum)
	if encoded.Cookie != n.Cookie || !sameChecksum || len(encoded.Data) != int(n.DataSize) {
		return nil, storage.ErrorNotFound
	}
	return encoded, nil
}
