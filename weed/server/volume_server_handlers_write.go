package weed_server

import (
	"bytes"
	"context"
	"crypto/fips140"
	"crypto/md5"
	"encoding/base64"
	"errors"
	"fmt"
	"mime"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/erasure_coding"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/topology"
	"github.com/seaweedfs/seaweedfs/weed/util/buffer_pool"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
)

var jpegStart = []byte{0xFF, 0xD8, 0xFF}

// replicaContentMd5 drops the client's digest once the orientation fix has
// rewritten the JPEG: replicas check it against the bytes they are sent.
func (vs *VolumeServer) replicaContentMd5(n *needle.Needle, contentMd5 string) string {
	if !vs.FixJpgOrientation || contentMd5 == "" || !bytes.HasPrefix(n.Data, jpegStart) {
		return contentMd5
	}
	if fips140.Enforced() {
		return ""
	}
	if sum := md5.Sum(n.Data); base64.StdEncoding.EncodeToString(sum[:]) != contentMd5 {
		return ""
	}
	return contentMd5
}

// replicaContentCrc32c is the client's needle.ContentCrc32cHeader, or once
// the orientation fix may have rewritten the JPEG, the checksum of the bytes
// replicas are sent.
func (vs *VolumeServer) replicaContentCrc32c(n *needle.Needle, contentCrc32c string) string {
	if !vs.FixJpgOrientation || contentCrc32c == "" || !bytes.HasPrefix(n.Data, jpegStart) {
		return contentCrc32c
	}
	return needle.ContentCrc32c(n.Data)
}

// replicaJwt returns the source of the write JWT a replica forward carries,
// called right before each replica request. Reading the body can outlast the
// incoming JWT, so with a signing key every forward gets a fresh JWT for the
// base file ID, which the request was already authorized for. Without a
// signing key the incoming JWT passes through unchanged.
func (vs *VolumeServer) replicaJwt(r *http.Request, vid, fid string, isChunkManifest bool, signingKey security.SigningKey) func() security.EncodedJwt {
	genJwt, expiresAfterSec := security.GenJwtForVolumeServer, vs.guard.ExpiresAfterSec()
	if isChunkManifest {
		genJwt = security.GenJwtForChunkManifest
		signingKey, _, expiresAfterSec = vs.guard.ChunkManifestKeys()
	}
	if len(signingKey) == 0 {
		incoming := security.GetJwt(r)
		return func() security.EncodedJwt { return incoming }
	}
	fileId := vid + "," + baseFid(fid)
	return func() security.EncodedJwt {
		// Minting unconditionally, rather than forwarding a still-valid incoming
		// JWT, keeps a forward from carrying one that expires in flight. The cost
		// falls on key rotation: replicas verify a JWT signed with the key current
		// on this server, so a new write signing key must be present as
		// previous_key (verify-only) on every volume server before any volume
		// server makes the new key current.
		return genJwt(signingKey, expiresAfterSec, fileId)
	}
}

// checkUploadJwt answers 401 and returns false when the upload carries no JWT
// for fid.
func (vs *VolumeServer) checkUploadJwt(w http.ResponseWriter, r *http.Request, vid, fid string, signingKey, previousSigningKey security.SigningKey) bool {
	if vs.checkJwtAuthorizationWithKey(r, vid, fid, signingKey, previousSigningKey) {
		return true
	}
	// ParseForm does not read multipart bodies, so only they get the retry marker.
	contentType, _, typeErr := mime.ParseMediaType(r.Header.Get("Content-Type"))
	if typeErr == nil && contentType == "multipart/form-data" {
		if security.IsExpiredVolumeJwt(signingKey, security.GetJwt(r), vid+","+baseFid(fid), previousSigningKey) {
			w.Header().Set(util_http.WriteOutcomeHeader, util_http.WriteOutcomeExpiredJwtBeforeAppend)
		}
	}
	writeJsonError(w, r, http.StatusUnauthorized, errors.New("wrong jwt"))
	return false
}

// volumeUploadResponse is the HTTP 201 body. Size is the original byte count,
// including zero for empty files. HTTP 204 has no body and errors use writeJsonError.
type volumeUploadResponse struct {
	Name       string `json:"name,omitempty"`
	Size       uint32 `json:"size"`
	ETag       string `json:"eTag,omitempty"`
	Mime       string `json:"mime,omitempty"`
	ContentMd5 string `json:"contentMd5,omitempty"`
}

// uploadNeedle returns the needle that an upload's path names. fid is what the
// request is authorized for, and it has to be what CreateNeedleFromRequest, here
// and on the replicas, finds in the path.
func uploadNeedle(urlPath, fid string) (*needle.Needle, error) {
	n, named := new(needle.Needle), new(needle.Needle)
	if err := n.ParsePath(fid); err != nil {
		return nil, err
	}
	if err := named.ParseUploadPath(urlPath); err != nil || named.Id != n.Id || named.Cookie != n.Cookie {
		return nil, fmt.Errorf("ambiguous file id in path %s", urlPath)
	}
	return n, nil
}

// PostHandler stores an upload that handleUploadRequest has checked.
func (vs *VolumeServer) PostHandler(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	// The body is file data whatever its Content-Type: keep ParseForm, which
	// would consume a urlencoded one, to the URL's parameters.
	r.PostForm = url.Values{}
	if e := r.ParseForm(); e != nil {
		glog.V(0).InfolnCtx(ctx, "form parse error:", e)
		writeJsonError(w, r, http.StatusBadRequest, e)
		return
	}

	vid, fid, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, ve := needle.NewVolumeId(vid)
	if ve != nil {
		glog.V(0).InfolnCtx(ctx, "NewVolumeId error:", ve)
		stats.VolumeServerFileWriteFailures.Inc()
		writeJsonError(w, r, http.StatusBadRequest, ve)
		return
	}

	// Snapshot the write signing keys once, so the authorization check and the
	// expired-JWT classification below read the same keys even if they rotate.
	writeSigningKey, previousWriteSigningKey := vs.guard.VerificationKeys(true)
	if !vs.checkUploadJwt(w, r, vid, fid, writeSigningKey, previousWriteSigningKey) {
		return
	}
	authorizedAt := time.Now()

	intake := vs.enterUploadIntake(ctx, r, volumeId)
	defer intake.done()
	// Memory may have run short while the upload waited.
	if intake != nil && vs.refuseUploadForMemoryPressure(w, r) {
		return
	}

	bytesBuffer := buffer_pool.SyncPoolGetBuffer()
	defer buffer_pool.SyncPoolPutBuffer(bytesBuffer)

	reqNeedle, originalSize, contentMd5, ne := needle.CreateNeedleFromRequest(r, vs.FixJpgOrientation, vs.fileSizeLimitBytes, bytesBuffer)
	intake.bodyRead()
	if ne != nil {
		stats.VolumeServerFileWriteFailures.Inc()
		writeJsonError(w, r, http.StatusBadRequest, ne)
		return
	}

	if reqNeedle.IsChunkedManifest() {
		signingKey, previousSigningKey, _ := vs.guard.ChunkManifestKeys()
		// Reading the body can outlast the JWT.
		if !security.AllowsChunkManifest(signingKey, security.GetJwt(r), vid+","+baseFid(fid), authorizedAt, previousSigningKey) {
			stats.VolumeServerFileWriteFailures.Inc()
			writeJsonError(w, r, http.StatusUnauthorized, errors.New("jwt does not allow a chunk manifest"))
			return
		}
	}

	// a version 1 record has no flag to tell that its data is compressed
	if v := vs.store.GetVolume(volumeId); v != nil && v.Version() == needle.Version1 && reqNeedle.IsCompressed() {
		if ne = reqNeedle.Decompress(vs.FixJpgOrientation, vs.fileSizeLimitBytes); ne != nil {
			stats.VolumeServerFileWriteFailures.Inc()
			writeJsonError(w, r, http.StatusBadRequest, ne)
			return
		}
	}

	// use context.WithoutCancel to avoid context cancellation when the client connection is closed
	isUnchanged, writeError := topology.ReplicatedWrite(context.WithoutCancel(ctx), vs.GetMaster, vs.grpcDialOption, vs.store, volumeId, reqNeedle, r, vs.replicaJwt(r, vid, fid, reqNeedle.IsChunkedManifest(), writeSigningKey), vs.replicaContentMd5(reqNeedle, contentMd5), vs.replicaContentCrc32c(reqNeedle, r.Header.Get(needle.ContentCrc32cHeader)))
	if writeError != nil {
		stats.VolumeServerFileWriteFailures.Inc()
		writeJsonError(w, r, replicatedWriteFailure(w, writeError), writeError)
		return
	}

	// http 204 status code does not allow body
	if writeError == nil && isUnchanged {
		SetEtag(w, reqNeedle.Etag())
		w.Header().Set("Content-MD5", contentMd5)
		w.WriteHeader(http.StatusNoContent)
		return
	}

	ret := volumeUploadResponse{}
	if reqNeedle.HasName() {
		ret.Name = string(reqNeedle.Name)
	}
	ret.Size = uint32(originalSize)
	ret.ETag = reqNeedle.Etag()
	ret.Mime = string(reqNeedle.Mime)
	ret.ContentMd5 = contentMd5
	SetEtag(w, ret.ETag)
	w.Header().Set("Content-MD5", contentMd5)
	writeJsonQuiet(w, r, http.StatusCreated, ret)
}

func (vs *VolumeServer) DeleteHandler(w http.ResponseWriter, r *http.Request) {
	n := new(needle.Needle)
	vid, fid, _, _, _ := parseURLPath(r.URL.Path)
	volumeId, vidErr := needle.NewVolumeId(vid)
	if vidErr != nil {
		writeJsonError(w, r, http.StatusBadRequest, vidErr)
		return
	}
	if err := n.ParsePath(fid); err != nil {
		writeJsonError(w, r, http.StatusBadRequest, err)
		return
	}

	if !vs.maybeCheckJwtAuthorization(r, vid, fid, true) {
		writeJsonError(w, r, http.StatusUnauthorized, errors.New("wrong jwt"))
		return
	}

	// glog.V(2).Infof("volume %s deleting %s", vid, n)

	cookie := n.Cookie

	ecVolume, hasEcVolume := vs.store.FindEcVolume(volumeId)

	if hasEcVolume {
		var count int64
		_, err := vs.store.DeleteEcShardNeedle(ecVolume, n, func() error {
			var ok bool
			if count, ok = vs.prepareDelete(w, r, n, cookie); !ok {
				return errDeleteRefused
			}
			return nil
		})
		if errors.Is(err, errDeleteRefused) {
			return
		}
		if errors.Is(err, storage.ErrorDeleted) || errors.Is(err, erasure_coding.NotFoundError) {
			// Already gone or never there. The non-EC path below answers 404
			// from its ReadVolumeNeedle pre-check rather than counting a write
			// failure, and callers fold that 404 into success.
			m := make(map[string]uint32)
			m["size"] = 0
			writeJsonQuiet(w, r, http.StatusNotFound, m)
			return
		}
		writeDeleteResult(err, count, w, r)
		return
	}

	isReplicate := r.FormValue("type") == "replicate"
	v := vs.store.GetVolume(volumeId)
	replicated := v != nil && v.ReplicaPlacement.GetCopyCount() > 1
	// Looked up before the delete cancels or deletes anything, so a failed
	// lookup or a refused forward leaves every copy as it was.
	var remoteLocations []operation.Location
	if !isReplicate && replicated {
		var err error
		if remoteLocations, err = topology.GetRemoteReplications(vs.store, vs.grpcDialOption, volumeId, vs.GetMaster); err == nil {
			err = topology.DeleteAuthorizationRefusal(security.GetJwt(r), remoteLocations)
		}
		if err != nil {
			writeDeleteResult(err, 0, w, r)
			return
		}
	}
	_, ok := vs.store.ReadVolumeNeedle(volumeId, n, deleteReadOption(), nil)
	if ok != nil && v != nil && (isReplicate || replicated) {
		// the write this delete undoes can still be queued here
		v.CancelPendingWrites(n.Id, cookie)
		_, ok = vs.store.ReadVolumeNeedle(volumeId, n, deleteReadOption(), nil)
	}
	if ok != nil {
		// 404 tells the forwarding replica the needle is gone here, so a read
		// that failed for any other reason must not answer it
		if v != nil && !errors.Is(ok, storage.ErrorNotFound) && !errors.Is(ok, storage.ErrorDeleted) {
			writeDeleteResult(ok, 0, w, r)
			return
		}
		// a retry of a delete whose replica fan-out failed finds nothing here,
		// but the other replicas may still hold the needle
		if !isReplicate && replicated {
			if _, err := topology.ReplicatedDelete(vs.store, volumeId, n, r, remoteLocations, true); err != nil {
				writeDeleteResult(err, 0, w, r)
				return
			}
		}
		m := make(map[string]uint32)
		m["size"] = 0
		writeJsonQuiet(w, r, http.StatusNotFound, m)
		return
	}

	count, prepared := vs.prepareDelete(w, r, n, cookie)
	if !prepared {
		return
	}
	// Deleting the chunks takes a while: a replica published meanwhile gets
	// the delete too. When the replicas cannot be looked up again, or the JWT
	// may not reach them, the delete fails after the rest, so a retry asks them.
	var unreached error
	if n.IsChunkedManifest() && !isReplicate && replicated {
		var locations []operation.Location
		if locations, unreached = topology.GetRemoteReplications(vs.store, vs.grpcDialOption, volumeId, vs.GetMaster); unreached == nil {
			if unreached = topology.DeleteAuthorizationRefusal(security.GetJwt(r), locations); unreached == nil {
				remoteLocations = locations
			}
		}
	}

	n.LastModified = uint64(time.Now().Unix())
	if len(r.FormValue("ts")) > 0 {
		modifiedTime, err := strconv.ParseInt(r.FormValue("ts"), 10, 64)
		if err == nil {
			n.LastModified = uint64(modifiedTime)
		}
	}

	_, err := topology.ReplicatedDelete(vs.store, volumeId, n, r, remoteLocations, false)
	if err == nil {
		err = unreached
	}

	writeDeleteResult(err, count, w, r)

}

var errDeleteRefused = errors.New("delete refused")

// prepareDelete checks the cookie of the needle read into n and deletes the
// chunks of a manifest. It returns the size the delete answers with, or false
// after answering the failure.
func (vs *VolumeServer) prepareDelete(w http.ResponseWriter, r *http.Request, n *needle.Needle, cookie types.Cookie) (int64, bool) {
	if n.Cookie != cookie {
		glog.V(0).Infoln("delete", r.URL.Path, "with unmaching cookie from ", r.RemoteAddr, "agent", r.UserAgent())
		writeJsonError(w, r, http.StatusBadRequest, errors.New("File Random Cookie does not match."))
		return 0, false
	}

	count := int64(n.Size)

	if n.IsChunkedManifest() {
		chunkManifest, e := operation.LoadChunkManifest(n.Data, n.IsCompressed())
		if e != nil {
			stats.VolumeServerFileWriteFailures.Inc()
			writeJsonError(w, r, http.StatusInternalServerError, fmt.Errorf("Load chunks manifest error: %v", e))
			return 0, false
		}
		// make sure all chunks had deleted before delete manifest
		if e := chunkManifest.DeleteChunks(vs.GetMaster, false, vs.grpcDialOption); e != nil {
			stats.VolumeServerFileWriteFailures.Inc()
			writeJsonError(w, r, http.StatusInternalServerError, fmt.Errorf("Delete chunks error: %v", e))
			return 0, false
		}
		count = chunkManifest.Size
	}

	return count, true
}

// deleteReadOption returns the read option used by deletes: read only the
// needle's header and trailer.
//
// A delete needs to know that the needle exists, what its cookie is, and
// whether it is a chunk manifest. None of that requires the payload. If the
// needle turns out to be a chunk manifest, the read loads its data as well,
// because the delete needs the manifest to delete the chunks.
func deleteReadOption() *storage.ReadOption {
	return &storage.ReadOption{AttemptMetaOnly: true, MustMetaOnly: true}
}

func writeDeleteResult(err error, count int64, w http.ResponseWriter, r *http.Request) {
	if err == nil {
		m := make(map[string]int64)
		m["size"] = count
		writeJsonQuiet(w, r, http.StatusAccepted, m)
	} else {
		stats.VolumeServerFileWriteFailures.Inc()
		writeJsonError(w, r, http.StatusInternalServerError, fmt.Errorf("Deletion Failed: %w", err))
	}
}

func SetEtag(w http.ResponseWriter, etag string) {
	if etag != "" {
		if strings.HasPrefix(etag, "\"") {
			w.Header().Set("ETag", etag)
		} else {
			w.Header().Set("ETag", "\""+etag+"\"")
		}
	}
}

// replicatedWriteFailure sets the headers for a failed ReplicatedWrite and
// returns its status: 409 for a read-only volume, 503 with Retry-After for a
// replica that is behind or refused its forward, 500 otherwise; a refusal before anything was
// appended also says so (util_http.WriteOutcomeHeader).
func replicatedWriteFailure(w http.ResponseWriter, writeError error) int {
	status := http.StatusInternalServerError
	switch {
	case errors.Is(writeError, storage.ErrorReadOnly):
		status = http.StatusConflict
	case operation.IsUploadOverloaded(writeError):
		// A replica refused its forward for lack of upload budget. The
		// client gets the same 503 a refusal here would give it, so it
		// backs off and retries on a fresh assignment instead of taking a
		// server fault. The local copy may have landed already, as it is
		// written alongside the forwards: the outcome header stays unset.
		status = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", "1")
	}
	if errors.Is(writeError, topology.ErrorWriteRefused) {
		w.Header().Set(util_http.WriteOutcomeHeader, util_http.WriteOutcomeRefusedBeforeAppend)
	}
	var behind *topology.ReplicaQueueError
	if errors.As(writeError, &behind) {
		status = http.StatusServiceUnavailable
		w.Header().Set("Retry-After", retryAfterSeconds(behind.Wait))
	}
	return status
}
