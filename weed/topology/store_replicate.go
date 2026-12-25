package topology

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/stats"
	"github.com/seaweedfs/seaweedfs/weed/storage"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/storage/types"
	"github.com/seaweedfs/seaweedfs/weed/util"
	util_http "github.com/seaweedfs/seaweedfs/weed/util/http"
	"google.golang.org/grpc"
)

var ErrorWriteRefused = errors.New("write refused before append")

// ReplicatedWrite writes a needle to the local volume and fans it out to all
// remote replica locations. When type=replicate is set, the request is itself
// a forwarded replication and no further remote lookups are performed.
// replicaJwt supplies the write JWT of each replica forward and is called right
// before that forward, after the master lookup; nil sends no JWT.
// contentMd5 and contentCrc32c are the checked client digests replicas verify
// again; empty sends none.
// Returns isUnchanged=true when the local write determined the needle content
// was already present.
func ReplicatedWrite(ctx context.Context, masterFn operation.GetMasterFn, grpcDialOption grpc.DialOption, s *storage.Store, volumeId needle.VolumeId, n *needle.Needle, r *http.Request, replicaJwt func() security.EncodedJwt, contentMd5, contentCrc32c string) (isUnchanged bool, err error) {

	// check whether this is a replicated write request
	var remoteLocations []operation.Location
	if r.FormValue("type") != "replicate" {
		// this is the initial request
		remoteLocations, err = GetWritableRemoteReplications(s, grpcDialOption, volumeId, masterFn)
		if err != nil {
			glog.V(0).Infoln(err)
			return
		}
	}

	// with no local volume and no replica to forward to, the write would be acknowledged without being stored
	vol := s.GetVolume(volumeId)
	if vol == nil && len(remoteLocations) == 0 {
		err = fmt.Errorf("volume %d not found on %s:%d", volumeId, s.Ip, s.Port)
		glog.V(0).Infoln(err)
		return
	}

	if !storage.BindPendingWrite(ctx, vol, n) {
		err = fmt.Errorf("volume %d was mounted or unmounted during the write", volumeId)
		glog.V(0).Infoln(err)
		return
	}

	// read fsync value
	fsync := false
	if r.FormValue("fsync") == "true" {
		fsync = true
	}

	// localWriteFailure is the error of a refused or failed local write. A
	// read-only refusal with no replica and no fsync is proof nothing was appended.
	localWriteFailure := func(localErr error) error {
		if errors.Is(localErr, storage.ErrorReadOnly) && len(remoteLocations) == 0 && !fsync && r.FormValue("type") != "replicate" {
			localErr = fmt.Errorf("%w: %w", ErrorWriteRefused, localErr)
		}
		return localErr
	}

	// A local volume that already refuses writes would fail the local leg while
	// the replicas, running concurrently, kept a needle nothing references. Refuse
	// before the fan-out starts. A replicate request is the primary's forward and
	// goes on to the write, which refuses the same way. A write whose needle was
	// deleted while its body came in is refused here for the same reason.
	if vol != nil && r.FormValue("type") != "replicate" {
		start := time.Now()
		refusal := vol.CheckWritable()
		if refusal == nil {
			refusal = vol.CheckCancelledWrite(n)
		}
		if refusal != nil {
			// Counted like the local write it replaces, which observed the
			// refusal in the request histogram and the error counter.
			stats.VolumeServerRequestHistogram.WithLabelValues(stats.WriteToLocalDisk).Observe(time.Since(start).Seconds())
			stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorWriteToLocalDisk).Inc()
			refusal = fmt.Errorf("failed to write to local disk: %w", refusal)
			glog.V(0).Infoln(refusal)
			return false, localWriteFailure(refusal)
		}
	}

	// A replica that is behind would hold this write past the client's own
	// deadline; refuse it before anything is appended (replicaQueues). Only a
	// primary has remote locations. A replica decides itself when it reports
	// being behind, so this holds whatever this server's own flags; it marks a
	// silent replica only with its own -concurrentUploadLimitMB.
	probes, refusal := admitToReplicas(remoteLocations, time.Now())
	if refusal != nil {
		stats.VolumeServerHandlerCounter.WithLabelValues(stats.ReplicaQueueRefused).Inc()
		glog.V(1).Infof("refuse write to volume %d: %v", volumeId, refusal)
		return false, refusal
	}
	defer endProbes(probes)

	replicaCount := len(remoteLocations)

	if replicaCount > 0 {
		// Record replication duration histogram for the overall write operation
		defer func(t time.Time) {
			stats.VolumeServerReplicationHistogram.WithLabelValues(stats.ReplicationOpWrite).Observe(time.Since(t).Seconds())
		}(time.Now())
	}

	// Snapshot the fields the fan-out reads before the concurrent local write
	// mutates the needle (it stamps the volume TTL and flags), so the two cannot
	// race; the fan-out then touches only these locals plus read-only n.Data.
	replicaTtl := n.Ttl
	if vol != nil && replicaTtl == needle.EMPTY_TTL && vol.Ttl != needle.EMPTY_TTL {
		replicaTtl = vol.Ttl
	}
	replicaLastModified := n.LastModified
	replicaIsChunked := n.IsChunkedManifest()
	replicaIsCompressed := n.IsCompressed()
	replicaName := string(n.Name)
	replicaMime := string(n.Mime)
	replicaData := n.Data
	replicaPairMap := make(map[string]string)
	if replicaCount > 0 && n.HasPairs() {
		tmpMap := make(map[string]string)
		if pe := json.Unmarshal(n.Pairs, &tmpMap); pe != nil {
			stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorUnmarshalPairs).Inc()
			glog.V(0).Infoln("Unmarshal pairs error:", pe)
		}
		for k, v := range tmpMap {
			replicaPairMap[needle.PairNamePrefix+k] = v
		}
	}

	// Observe replication targets histogram for all operations (including zero)
	stats.VolumeServerReplicationTargets.Observe(float64(replicaCount))

	// Run the local disk write and the replica fan-out concurrently against the
	// buffered needle (latency max(local, replicas), not the sum); ack after both.
	var wg sync.WaitGroup
	var localErr, remoteErr error
	var localIsUnchanged bool

	if vol != nil {
		// Stands until the write returns: a panic in it still runs wg.Done, and
		// the answer can go out before the process dies.
		localErr = errors.New("local write did not finish")
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			inFlightGauge := stats.VolumeServerInFlightRequestsGauge.WithLabelValues(stats.WriteToLocalDisk)
			inFlightGauge.Inc()
			defer inFlightGauge.Dec()

			localIsUnchanged, localErr = s.WriteNeedle(vol, n, true, fsync)
			stats.VolumeServerRequestHistogram.WithLabelValues(stats.WriteToLocalDisk).Observe(time.Since(start).Seconds())
			if localErr != nil {
				stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorWriteToLocalDisk).Inc()
				localErr = fmt.Errorf("failed to write to local disk: %w", localErr)
				glog.V(0).Infoln(localErr)
			}
		}()
	}

	if replicaCount > 0 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			start := time.Now()
			inFlightGauge := stats.VolumeServerInFlightRequestsGauge.WithLabelValues(stats.WriteToReplicas)
			inFlightGauge.Inc()
			defer inFlightGauge.Dec()

			var forwards sync.WaitGroup
			forwards.Add(replicaCount)
			remoteErr = DistributedOperation(ctx, remoteLocations, func(ctx context.Context, location operation.Location) error {
				defer forwards.Done()
				u := url.URL{
					Scheme: "http",
					Host:   location.Url,
					Path:   r.URL.Path,
				}
				q := url.Values{
					"type": {"replicate"},
					"ttl":  {replicaTtl.String()},
				}
				if fsync {
					q.Set("fsync", "true")
				}
				if replicaLastModified > 0 {
					q.Set("ts", strconv.FormatUint(replicaLastModified, 10))
				}
				if replicaIsChunked {
					q.Set("cm", "true")
				}
				u.RawQuery = q.Encode()

				var jwt security.EncodedJwt
				if replicaJwt != nil {
					jwt = replicaJwt()
				}

				// volume server do not know about encryption
				uploadOption := &operation.UploadOption{
					UploadUrl:         u.String(),
					Filename:          replicaName,
					Cipher:            false,
					IsInputCompressed: replicaIsCompressed,
					IsReplication:     true,
					MimeType:          replicaMime,
					PairMap:           replicaPairMap,
					Jwt:               jwt,
					Md5:               contentMd5,
					ContentCrc32c:     contentCrc32c,
					MaxAttempts:       1, // fail fast on a dead replica; the client write retries
				}

				uploader, uploaderErr := operation.NewUploader()
				if uploaderErr != nil {
					glog.Errorf("replication-UploadData, err:%v, url:%s", uploaderErr, u.String())
					return uploaderErr
				}
				uploadErr := replicateTo(ctx, uploader, location.Url, probes[location.Url], replicaData, uploadOption)
				if uploadErr != nil {
					glog.Errorf("replication-UploadData, err:%v, url:%s", uploadErr, u.String())
				}
				return uploadErr
			})
			// The first failure cancels the other forwards without waiting for
			// them, and each sends n.Data, which the caller reuses after the
			// write, until it returns.
			forwards.Wait()
			stats.VolumeServerRequestHistogram.WithLabelValues(stats.WriteToReplicas).Observe(time.Since(start).Seconds())
			if remoteErr != nil {
				stats.VolumeServerHandlerCounter.WithLabelValues(stats.ErrorWriteToReplicas).Inc()
				stats.VolumeServerReplicationCounter.WithLabelValues(stats.ReplicationOpWrite, stats.ReplicationFailure).Inc()
				reason := classifyReplicationError(remoteErr)
				stats.VolumeServerReplicationFailures.WithLabelValues(stats.ReplicationOpWrite, reason).Inc()
				// %w keeps the replica's status reachable: the handler answers a
				// replica's upload-limit refusal with 503, not 500.
				remoteErr = fmt.Errorf("failed to write to replicas for volume %d: %w", volumeId, remoteErr)
				glog.V(0).Infoln(remoteErr)
			} else {
				stats.VolumeServerReplicationCounter.WithLabelValues(stats.ReplicationOpWrite, stats.ReplicationSuccess).Inc()
			}
		}()
	}

	wg.Wait()

	if localErr != nil {
		return false, localWriteFailure(localErr)
	}
	if remoteErr != nil {
		return false, remoteErr
	}
	return localIsUnchanged, nil
}

// replicaRequestTimeout bounds one replica forward with no body, from connect
// to the end of the response, so a silently partitioned peer cannot hold the
// write. Mirrors the Rust volume server's REPLICA_REQUEST_TIMEOUT.
var replicaRequestTimeout = 10 * time.Second

// replicaMinBytesPerSec is the slowest link a forward's body may cross within
// its bound, so a large write is not cut off on a link slower than a LAN.
const replicaMinBytesPerSec = 1 << 20

func replicaRequestBound(size int) time.Duration {
	return replicaRequestTimeout + time.Duration(int64(size)*1000/replicaMinBytesPerSec)*time.Millisecond
}

// replicateTo forwards data to the replica at replica within its bound, and
// remembers how far behind the replica said it is, or that it did not answer
// (replicaQueues). probe is set when the write is the replica's probe.
func replicateTo(ctx context.Context, uploader *operation.Uploader, replica string, probe *replicaProbe, data []byte, option *operation.UploadOption) error {
	bound := replicaRequestBound(len(data))
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	result, err := uploader.UploadData(ctx, data, option)
	switch {
	case err == nil:
		noteReplicaAnswer(replica, time.Now(), result.ReplicaBehind)
	case operation.IsUploadAnswered(err):
		noteReplicaAnswer(replica, time.Now(), operation.ReplicaBehind(err))
	case errors.Is(ctx.Err(), context.DeadlineExceeded), operation.IsUploadUnanswered(err):
		noteReplicaSilent(replica, time.Now(), probe)
	}
	return replicaDeadlineError(ctx, bound, err)
}

// replicaDeadlineError reports the failure of a forward that ran into its
// bound as a deadline, also when the transport words it otherwise.
func replicaDeadlineError(ctx context.Context, bound time.Duration, err error) error {
	if err != nil && errors.Is(ctx.Err(), context.DeadlineExceeded) && !errors.Is(err, context.DeadlineExceeded) {
		return fmt.Errorf("%w after %v: %v", context.DeadlineExceeded, bound, err)
	}
	return err
}

// DeleteAuthorizationRefusal refuses a client delete whose JWT would go to a
// remote replica of volumeId without verified HTTPS, before the delete cancels
// or deletes anything.
func DeleteAuthorizationRefusal(masterFn operation.GetMasterFn, grpcDialOption grpc.DialOption, store *storage.Store, volumeId needle.VolumeId, r *http.Request) error {
	jwt := security.GetJwt(r)
	if jwt == "" || util_http.GetGlobalHttpClient().IsTLSVerified() {
		return nil
	}
	remoteLocations, err := GetRemoteReplications(store, grpcDialOption, volumeId, masterFn)
	if err != nil {
		return err
	}
	return deleteAuthorizationRefusal(jwt, remoteLocations)
}

func deleteAuthorizationRefusal(jwt security.EncodedJwt, remoteLocations []operation.Location) error {
	if jwt == "" || len(remoteLocations) == 0 || util_http.GetGlobalHttpClient().IsTLSVerified() {
		return nil
	}
	return fmt.Errorf("refusing to forward delete authorization to %s without HTTPS", remoteLocations[0].Url)
}

// ReplicatedDelete deletes a needle from the local volume and sends delete
// requests to all remote replica locations; with alreadyDeleted the needle is
// already gone here and only the replicas are asked. Replica deletes use
// context.Background() so that a client disconnect does not orphan replica
// deletes.
func ReplicatedDelete(masterFn operation.GetMasterFn, grpcDialOption grpc.DialOption, store *storage.Store, volumeId needle.VolumeId, n *needle.Needle, r *http.Request, alreadyDeleted bool) (size types.Size, err error) {

	//check JWT
	jwt := security.GetJwt(r)

	var remoteLocations []operation.Location
	if r.FormValue("type") != "replicate" {
		remoteLocations, err = GetRemoteReplications(store, grpcDialOption, volumeId, masterFn)
		if err != nil {
			glog.V(0).Infoln(err)
			return
		}
	}

	replicaCount := len(remoteLocations)

	if replicaCount > 0 {
		// Record replication duration and operation counter for delete
		defer func(t time.Time) {
			stats.VolumeServerReplicationHistogram.WithLabelValues(stats.ReplicationOpDelete).Observe(time.Since(t).Seconds())
			if err != nil {
				stats.VolumeServerReplicationCounter.WithLabelValues(stats.ReplicationOpDelete, stats.ReplicationFailure).Inc()
			} else {
				stats.VolumeServerReplicationCounter.WithLabelValues(stats.ReplicationOpDelete, stats.ReplicationSuccess).Inc()
			}
		}(time.Now())
	}

	// Refused before the local delete, so a forward that cannot be sent fails
	// the delete while every copy is still there.
	if err = deleteAuthorizationRefusal(jwt, remoteLocations); err != nil {
		return
	}

	fsync := r.FormValue("fsync") == "true"
	if !alreadyDeleted {
		size, err = store.DeleteVolumeNeedle(volumeId, n, fsync)
		if err != nil {
			glog.V(0).Infoln("delete error:", err)
			return
		}
	}

	// Observe replication targets histogram for all operations (including zero)
	stats.VolumeServerReplicationTargets.Observe(float64(replicaCount))

	if replicaCount > 0 { //send to other replica locations
		bound := replicaRequestTimeout
		// background, not r.Context(): a client disconnect must not orphan replica deletes
		if err = DistributedOperation(context.Background(), remoteLocations, func(_ context.Context, location operation.Location) error {
			query := "?type=replicate"
			if fsync {
				query += "&fsync=true"
			}
			url, normalizeErr := util_http.GetGlobalHttpClient().NormalizeHttpScheme(location.Url + r.URL.Path + query)
			if normalizeErr != nil {
				return normalizeErr
			}
			// Bounded as a write forward is, so a peer that never answers
			// does not hold the delete for the transport's header timeout.
			// Not derived from DistributedOperation's context, which ends
			// when another replica fails: the needle is gone here already,
			// so each replica must still be asked to drop its copy.
			ctx, cancel := context.WithTimeout(context.Background(), bound)
			defer cancel()
			return replicaDeadlineError(ctx, bound, util_http.Delete(ctx, url, string(jwt)))
		}); err != nil {
			reason := classifyReplicationError(err)
			stats.VolumeServerReplicationFailures.WithLabelValues(stats.ReplicationOpDelete, reason).Inc()
			size = 0
		}
	}
	return
}

type DistributedOperationResult map[string]error

func (dr DistributedOperationResult) Error() error {
	var msgs []string
	var errs []error
	for k, v := range dr {
		if v != nil {
			msgs = append(msgs, fmt.Sprintf("[%s]: %v", k, v))
			errs = append(errs, v)
		}
	}
	if len(errs) == 0 {
		return nil
	}
	return &distributedOperationError{msg: strings.Join(msgs, "\n"), errs: errs}
}

// distributedOperationError keeps each replica's error reachable through
// errors.Is, so a forward that hit its bound is classified as a timeout.
type distributedOperationError struct {
	msg  string
	errs []error
}

func (e *distributedOperationError) Error() string   { return e.msg }
func (e *distributedOperationError) Unwrap() []error { return e.errs }

type RemoteResult struct {
	Host  string
	Error error
}

func DistributedOperation(ctx context.Context, locations []operation.Location, op func(ctx context.Context, location operation.Location) error) error {
	length := len(locations)
	if length == 0 {
		return nil
	}

	// cancel outstanding replica ops once the outcome is decided
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// buffered so a straggler (e.g. a replica stalled on a TCP dial timeout) can
	// still deliver its result and exit after we have already returned.
	resultCh := make(chan RemoteResult, length)
	for _, location := range locations {
		go func(location operation.Location) {
			resultCh <- RemoteResult{location.Url, op(ctx, location)}
		}(location)
	}

	ret := DistributedOperationResult(make(map[string]error))
	for i := 0; i < length; i++ {
		result := <-resultCh
		ret[result.Host] = result.Error
		if result.Error != nil {
			// fail fast on the first error instead of waiting for slow replicas
			return ret.Error()
		}
	}
	return ret.Error()
}

func GetRemoteReplications(s *storage.Store, grpcDialOption grpc.DialOption, volumeId needle.VolumeId, masterFn operation.GetMasterFn) ([]operation.Location, error) {
	return getRemoteReplications(s, grpcDialOption, volumeId, masterFn, false)
}

func GetWritableRemoteReplications(s *storage.Store, grpcDialOption grpc.DialOption, volumeId needle.VolumeId, masterFn operation.GetMasterFn) ([]operation.Location, error) {
	return getRemoteReplications(s, grpcDialOption, volumeId, masterFn, true)
}

func getRemoteReplications(s *storage.Store, grpcDialOption grpc.DialOption, volumeId needle.VolumeId, masterFn operation.GetMasterFn, writableOnly bool) (remoteLocations []operation.Location, err error) {

	v := s.GetVolume(volumeId)
	if v != nil && v.ReplicaPlacement.GetCopyCount() == 1 {
		return
	}

	// not on local store, or has replications
	lookupResults, lookupErr := operation.LookupVolumeIds(masterFn, grpcDialOption, []string{volumeId.String()}, false)
	lookupResult := lookupResults[volumeId.String()]
	writableLocations := 0
	if lookupErr == nil {
		if lookupResult == nil {
			err = fmt.Errorf("replicating lookup returned no result for %d", volumeId)
			return
		}
		selfUrl := util.JoinHostPort(s.Ip, s.Port)
		for _, location := range lookupResult.Locations {
			if writableOnly && location.ReadOnly {
				continue
			}
			if !writableOnly && location.ReadOnly && !location.ReadOnlyCanDelete {
				continue
			}
			writableLocations++
			if location.Url != selfUrl {
				remoteLocations = append(remoteLocations, location)
			}
		}
	} else {
		err = fmt.Errorf("replicating lookup failed for %d: %v", volumeId, lookupErr)
		return
	}

	if v != nil {
		// has one local and has remote replications
		copyCount := v.ReplicaPlacement.GetCopyCount()
		if n := lookupResult.MinWritableCopies; n > 0 && n < copyCount {
			// a degraded volume, writable with fewer copies
			copyCount = n
		}
		if writableLocations < copyCount {
			operation.InvalidateVolumeIdLocationCache(volumeId.String())
			label := "replication"
			if writableOnly {
				label = "writable replication"
			}
			err = fmt.Errorf("%s locations [%d] is less than volume %d replication copy count [%d]",
				label, writableLocations, volumeId, copyCount)
		}
	}

	return
}

// classifyReplicationError maps a Go error to a bounded-cardinality failure
// reason label for the replication_failures_total metric. Returns an empty
// string for nil errors.
func classifyReplicationError(err error) string {
	if err == nil {
		return ""
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return stats.FailureTimeout
	}
	if errors.Is(err, context.Canceled) {
		return stats.FailureContextCancelled
	}
	errStr := err.Error()
	if strings.Contains(errStr, "connection refused") {
		return stats.FailureConnectionRefused
	}
	return stats.FailureServerError
}
