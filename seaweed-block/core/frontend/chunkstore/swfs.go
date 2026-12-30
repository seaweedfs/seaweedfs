package chunkstore

import (
	"context"
	"errors"
	"fmt"
	"github.com/seaweedfs/seaweed-block/core/rpc/answer"
	"io"
	"net/http"
	"slices"
	"strings"
	"sync"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/filerpb"
	"github.com/seaweedfs/seaweed-block/core/rpc/link"
	"github.com/seaweedfs/seaweed-block/core/storage"
)

// SWFSConfig configures the minimal SeaweedFS client.
type SWFSConfig struct {
	FilerGRPC   string // filer gRPC address, host:port (default: filer HTTP port + 10000)
	Collection  string // collection for chunk needles (empty = filer default / storage rule)
	Replication string // replication for chunk needles (empty = filer default / storage rule)
	AssignPath  string // path passed to AssignVolume so filer storage rules (fsync, collection) apply
	// RequireStoreSync refuses an upload whose assign answer does not fsync
	// (a named volume's client): read at each write, before any byte is
	// posted. A legacy volume's client uploads as before.
	RequireStoreSync bool
	HTTPTimeout      time.Duration
	// TLS is the client identity toward a SeaweedFS cluster whose gRPC has
	// TLS on: the filer link and the masters the single-filer census asks
	// (link.SeaweedFSCredentials). Zero: plaintext.
	TLS link.TLSFiles
}

// SWFS is a minimal SeaweedFS client built for the chunkstore PoC:
//   - filer gRPC (vendored proto subset, package filerpb) for HEAD/snapshot
//     entries, AssignVolume and LookupVolume;
//   - plain HTTP to volume servers for needle upload (POST) and read (GET).
//
// It deliberately does not import the SeaweedFS module.
type SWFS struct {
	cfg  SWFSConfig
	conn *grpc.ClientConn
	fc   filerpb.SeaweedFilerClient
	tls  grpc.DialOption // the filer's and masters' transport; nil: plaintext
	http *http.Client

	mu       sync.Mutex
	vidCache map[string][]string  // volume id -> volume server urls
	late     map[string]time.Time // volume server url -> when a read last waited blobAnswerWait for it

	probeCleanupCancel context.CancelFunc
	probeCleanupDone   <-chan struct{}
}

// SetAssignPath sets the path the client's object writes assign under, so
// the filer's rules for that path (collection, replication, sync) govern
// them. A caller that dialed with only the filer's address sets it once,
// before the client's first write.
func (c *SWFS) SetAssignPath(p string) {
	c.cfg.AssignPath = p
}

// SetRequireStoreSync makes the client refuse an upload whose assign answer
// does not fsync (SWFSConfig.RequireStoreSync). Set once, before the
// client's first write.
func (c *SWFS) SetRequireStoreSync(on bool) {
	c.cfg.RequireStoreSync = on
}

// storeNotSynced is the refusal of one upload under a rule that does not
// fsync, with its cure. This object was not posted; objects posted earlier
// by the same cut or start may remain.
func storeNotSynced(path string) error {
	return catErr(CodeStoreNotSynced, true, storage.ErrChunkStoreNotSynced,
		"the filer's storage rule for %q does not fsync: a committed checkpoint could be lost by a power cut of a store node; this object was not posted; cure: weed shell fs.configure -locationPrefix=%s -fsync=true -apply, then only a cut that commits data clears it (an explicit cut bypasses the hold; an automatic one waits at least the cut timer); a refused named-start-from is run again", path, path)
}

// placementOnlyKey asks AssignVolume for the rule of a path alone: the filer
// answers without the master and without room, and gives out no file id
// (filer_pb.PlacementOnlyKey of SeaweedFS 4.58 and later; an
// older filer makes an assignment, whose file id is not used).
const placementOnlyKey = "weed-placement-only"

// recordSyncWait bounds the question of RecordSync.
const recordSyncWait = 5 * time.Second

// RecordSync asks the filer whether its rule for the record at p fsyncs. Only
// a clear yes is nil: a create, a claim and a restore promise a record that a
// power cut of the store must not take back.
func (c *SWFS) RecordSync(ctx context.Context, p string) error {
	ctx, cancel := context.WithTimeout(ctx, recordSyncWait)
	defer cancel()
	ar, err := c.fc.AssignVolume(metadata.AppendToOutgoingContext(ctx, placementOnlyKey, "true"), &filerpb.AssignVolumeRequest{
		Count:            1,
		Collection:       c.cfg.Collection,
		Replication:      c.cfg.Replication,
		Path:             p,
		ExpectedDataSize: 1, // an older filer's master keeps this much free, not its own estimate of 1 MiB
	})
	if err == nil && ar.GetError() != "" {
		err = errors.New(ar.GetError())
	}
	if err != nil {
		return catErr(CodeStoreSyncUnknown, true, err, "the filer did not say whether its storage rule for %q fsyncs; this try sent nothing; try again when the store answers", p)
	}
	if !ar.GetFsync() {
		return catErr(CodeStoreNotSynced, true, storage.ErrChunkStoreNotSynced,
			"the filer's storage rule for %q does not fsync: a power cut of a store node could take the volume's record back; this try sent nothing; cure: weed shell fs.configure -locationPrefix=%s -fsync=true -apply (a narrower rule that turns it off must go), then try again", p, c.cfg.AssignPath)
	}
	return nil
}

// recordSync asks f, a filer that can be asked, for the record at p.
func recordSync(ctx context.Context, f Filer, p string) error {
	if a, ok := f.(interface {
		RecordSync(context.Context, string) error
	}); ok {
		return a.RecordSync(ctx, p)
	}
	return nil // an in-memory filer has no storage rules
}

// filerNotFoundText is the text of seaweed-mono's filer_pb.ErrNotFound
// (pb/filer_pb/filer_pb_helper.go:261). LookupDirectoryEntry returns that raw
// sentinel, which crosses gRPC as codes.Unknown carrying only this text.
const filerNotFoundText = "no entry is found in filer store"

// DialSWFS connects to the filer's gRPC port. The connection is lazy.
func DialSWFS(cfg SWFSConfig) (*SWFS, error) {
	if cfg.FilerGRPC == "" {
		return nil, errors.New("chunkstore: filer gRPC address required")
	}
	if cfg.HTTPTimeout == 0 {
		cfg.HTTPTimeout = 60 * time.Second
	}
	var tls grpc.DialOption
	if cfg.TLS.Enabled() {
		var err error
		if tls, err = link.SeaweedFSCredentials(cfg.TLS); err != nil {
			return nil, fmt.Errorf("chunkstore: filer %s TLS: %w", cfg.FilerGRPC, err)
		}
	}
	conn, err := link.DialSeaweedFS(cfg.FilerGRPC, tls, link.FilerReconnect(),
		grpc.WithDefaultCallOptions(grpc.MaxCallRecvMsgSize(64<<20), grpc.MaxCallSendMsgSize(64<<20)))
	if err != nil {
		return nil, fmt.Errorf("chunkstore: dial filer %s: %w", cfg.FilerGRPC, err)
	}
	return &SWFS{
		cfg:      cfg,
		conn:     conn,
		fc:       filerpb.NewSeaweedFilerClient(conn),
		tls:      tls,
		http:     newBlobHTTPClient(cfg.HTTPTimeout),
		vidCache: map[string][]string{},
		late:     map[string]time.Time{},
	}, nil
}

// blobIdleConnsPerHost is the blob client's retention budget: how many idle
// connections it keeps per volume server for reuse. It is not a limit on
// requests in flight. Each worker pool (uploads, hydration fetches, deletes)
// runs at most 64 at once, but the pools can overlap, so above 64 in flight
// to one server a finished request's connection may still be closed; up to
// 64 it is kept and reused instead of replaced by a new one.
const blobIdleConnsPerHost = 64

// newBlobHTTPClient is the needle client's own transport. Go's shared
// default keeps only two idle connections per host: every request past two
// in flight to one volume server opened a new TCP connection and left a
// TIME_WAIT behind, enough to exhaust ephemeral ports at a high rate.
func newBlobHTTPClient(timeout time.Duration) *http.Client {
	tr := answer.NewHTTPTransport(answer.HTTPPool{MaxIdleConnsPerHost: blobIdleConnsPerHost, MaxIdleConns: 4 * blobIdleConnsPerHost})
	return &http.Client{Timeout: timeout, Transport: tr}
}

// Close releases the gRPC connection and the blob client's idle
// connections (the client owns its transport).
func (c *SWFS) Close() error {
	if c.probeCleanupCancel != nil {
		c.probeCleanupCancel()
		<-c.probeCleanupDone
	}
	if c.http != nil {
		c.http.CloseIdleConnections()
	}
	if c.conn == nil {
		return nil
	}
	return c.conn.Close()
}

// LookupEntry implements Filer.
func (c *SWFS) LookupEntry(ctx context.Context, dir, name string) (*filerpb.Entry, error) {
	return maintenanceCall(ctx, func(ctx context.Context) (*filerpb.Entry, error) {
		resp, err := c.fc.LookupDirectoryEntry(ctx, &filerpb.LookupDirectoryEntryRequest{Directory: dir, Name: name})
		if err != nil {
			if st, ok := status.FromError(err); ok {
				if st.Code() == codes.NotFound ||
					(st.Code() == codes.Unknown && strings.Contains(st.Message(), filerNotFoundText)) {
					return nil, ErrNotFound
				}
			}
			return nil, fmt.Errorf("chunkstore: lookup %s/%s: %w", dir, name, err)
		}
		if resp.GetEntry() == nil {
			return nil, ErrNotFound
		}
		return resp.Entry, nil
	})
}

// CreateEntry implements Filer. A failed o_excl or condition is reported by
// the filer in CreateEntryResponse.ErrorCode with a nil gRPC error.
func (c *SWFS) CreateEntry(ctx context.Context, dir string, e *filerpb.Entry, oExcl bool) error {
	return maintenanceError(ctx, func(ctx context.Context) error {
		resp, err := c.fc.CreateEntry(ctx, &filerpb.CreateEntryRequest{Directory: dir, Entry: e, OExcl: oExcl})
		if err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				return fmt.Errorf("%w: create %s/%s: %v", ErrPrecondition, dir, e.GetName(), err)
			}
			return fmt.Errorf("chunkstore: create %s/%s: %w", dir, e.GetName(), err)
		}
		switch resp.GetErrorCode() {
		case filerpb.FilerError_OK:
			if resp.GetError() != "" {
				return fmt.Errorf("chunkstore: create %s/%s: %s", dir, e.GetName(), resp.GetError())
			}
			return nil
		case filerpb.FilerError_ENTRY_ALREADY_EXISTS:
			return fmt.Errorf("%w: %s/%s", ErrExists, dir, e.GetName())
		case filerpb.FilerError_PRECONDITION_FAILED:
			return fmt.Errorf("%w: create %s/%s", ErrPrecondition, dir, e.GetName())
		default:
			return fmt.Errorf("chunkstore: create %s/%s: %s (%s)", dir, e.GetName(), resp.GetError(), resp.GetErrorCode())
		}
	})
}

// UpdateEntry implements Filer. A failed expected_extended comes back as gRPC
// FailedPrecondition. Any other error is ambiguous (the write may or may not
// have applied) and is returned unwrapped from the sentinels.
func (c *SWFS) UpdateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte) error {
	return c.updateEntry(ctx, dir, e, expected, nil)
}

// UpdateEntryIfChunks implements ChunkConditionFiler: UpdateEntry that also
// sends the filer's IF_CHUNKS_EQUAL condition with fids. A failed condition
// comes back as gRPC FailedPrecondition, like a failed expected_extended.
func (c *SWFS) UpdateEntryIfChunks(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, fids []string) error {
	return c.updateEntry(ctx, dir, e, expected, chunksEqual(fids))
}

func (c *SWFS) updateEntry(ctx context.Context, dir string, e *filerpb.Entry, expected map[string][]byte, cond *filerpb.WriteCondition) error {
	return maintenanceError(ctx, func(ctx context.Context) error {
		_, err := c.fc.UpdateEntry(ctx, &filerpb.UpdateEntryRequest{Directory: dir, Entry: e, ExpectedExtended: expected, Condition: cond})
		if err == nil {
			return nil
		}
		switch status.Code(err) {
		case codes.FailedPrecondition:
			return fmt.Errorf("%w: update %s/%s: %v", ErrPrecondition, dir, e.GetName(), err)
		case codes.NotFound:
			return fmt.Errorf("%w: update %s/%s", ErrNotFound, dir, e.GetName())
		}
		return fmt.Errorf("chunkstore: update %s/%s: %w", dir, e.GetName(), err)
	})
}

// ListEntries implements Filer: one ListEntries stream of at most limit
// entries. The filer's not-found styles (gRPC NotFound, or its raw sentinel
// crossing as Unknown) mean an empty listing; any other error fails it.
func (c *SWFS) ListEntries(ctx context.Context, dir, prefix, startAfter string, limit uint32) ([]*filerpb.Entry, error) {
	return maintenanceCall(ctx, func(ctx context.Context) ([]*filerpb.Entry, error) {
		stream, err := c.fc.ListEntries(ctx, &filerpb.ListEntriesRequest{
			Directory: dir, Prefix: prefix, StartFromFileName: startAfter, InclusiveStartFrom: false, Limit: limit,
		})
		if err != nil {
			if isFilerNotFound(err) {
				return nil, nil
			}
			return nil, fmt.Errorf("chunkstore: list %s: %w", dir, err)
		}
		var out []*filerpb.Entry
		for {
			resp, err := stream.Recv()
			if errors.Is(err, io.EOF) {
				return out, nil
			}
			if err != nil {
				if isFilerNotFound(err) && len(out) == 0 {
					return nil, nil
				}
				return nil, fmt.Errorf("chunkstore: list %s: %w", dir, err)
			}
			if resp.GetEntry() != nil {
				out = append(out, resp.Entry)
			}
		}
	})
}

// DeleteEntry implements Filer. The filer reclaims the file's chunks; the
// request never recurses. A failed
// expected_extended (including a missing entry) comes back as gRPC
// FailedPrecondition; other failures are a gRPC error or the response's
// Error string, and are returned unwrapped from the sentinels.
func (c *SWFS) DeleteEntry(ctx context.Context, dir, name string, expected map[string][]byte) error {
	return maintenanceError(ctx, func(ctx context.Context) error {
		resp, err := c.fc.DeleteEntry(ctx, &filerpb.DeleteEntryRequest{
			Directory: dir, Name: name, IsDeleteData: true, IsRecursive: false, ExpectedExtended: expected,
		})
		if err != nil {
			if status.Code(err) == codes.FailedPrecondition {
				return fmt.Errorf("%w: delete %s/%s: %v", ErrPrecondition, dir, name, err)
			}
			return fmt.Errorf("chunkstore: delete %s/%s: %w", dir, name, err)
		}
		if resp.GetError() != "" {
			return fmt.Errorf("chunkstore: delete %s/%s: %s", dir, name, resp.GetError())
		}
		return nil
	})
}

func isFilerNotFound(err error) bool {
	st, ok := status.FromError(err)
	return ok && (st.Code() == codes.NotFound || (st.Code() == codes.Unknown && strings.Contains(st.Message(), filerNotFoundText)))
}

// seaweedNoFreeVolumes is in SeaweedFS's assign answer when the collection
// has no writable volume and no free volume slot to grow one: the store is
// full until capacity is added.
const seaweedNoFreeVolumes = "no free volumes left"

// assignErr wraps a failed assign under prefix. A full store's answer is
// storage.ErrChunkRemoteFull; any other keeps only its cause.
func assignErr(prefix string, err error) error {
	if strings.Contains(strings.ToLower(err.Error()), seaweedNoFreeVolumes) {
		return fmt.Errorf("%w: %s: %w", storage.ErrChunkRemoteFull, prefix, err)
	}
	return fmt.Errorf("%s: %w", prefix, err)
}

// Put implements Blobs: filer AssignVolume, then a raw HTTP POST of data to
// the assigned volume server. The body is sent as application/octet-stream
// with no Content-Encoding, so the volume server stores it uncompressed (its
// auto-compress only fires for types it is sure about; octet-stream is
// cleared to "" first, storage/needle/needle_parse_upload.go:116-119).
func (c *SWFS) Put(ctx context.Context, data []byte) (string, error) {
	return maintenanceMutation(ctx, func(ctx context.Context) (string, error) {
		ar, err := c.fc.AssignVolume(ctx, &filerpb.AssignVolumeRequest{
			Count:            1,
			Collection:       c.cfg.Collection,
			Replication:      c.cfg.Replication,
			Path:             c.cfg.AssignPath,
			ExpectedDataSize: uint64(len(data)),
		})
		if err != nil {
			return "", assignErr("chunkstore: assign", err)
		}
		if ar.GetError() != "" {
			return "", assignErr("chunkstore: assign", errors.New(ar.GetError()))
		}
		if ar.GetFileId() == "" || ar.GetLocation().GetUrl() == "" {
			return "", fmt.Errorf("chunkstore: assign returned no fid/location")
		}
		if c.cfg.RequireStoreSync && !ar.GetFsync() {
			return "", storeNotSynced(c.cfg.AssignPath)
		}
		if err := c.upload(ctx, ar.Location.Url, ar.FileId, ar.GetAuth(), ar.GetFsync(), data); err != nil {
			return "", err
		}
		return ar.FileId, nil
	})
}

// Get implements Blobs: resolve the fid's volume through the filer, then GET
// the needle from each location until one answers. The needle is reported
// absent (ErrBlobNotFound) only when every location of a fresh lookup
// answers 404: cached locations can be stale after a volume moves, so their
// 404s are followed by one fresh lookup.
func (c *SWFS) Get(ctx context.Context, fid string) ([]byte, error) {
	return maintenanceCall(ctx, func(ctx context.Context) ([]byte, error) {
		vid, _, ok := strings.Cut(fid, ",")
		if !ok {
			return nil, fmt.Errorf("chunkstore: bad fid %q", fid)
		}
		urls, cached, err := c.lookupVolume(ctx, vid)
		if err != nil {
			return nil, err
		}
		b, allNotFound, lastErr := c.getFromAll(ctx, urls, fid)
		if lastErr == nil {
			return b, nil
		}
		c.mu.Lock()
		delete(c.vidCache, vid)
		c.mu.Unlock()
		if allNotFound && cached {
			if urls, _, err = c.lookupVolume(ctx, vid); err != nil {
				return nil, err
			}
			if b, allNotFound, lastErr = c.getFromAll(ctx, urls, fid); lastErr == nil {
				return b, nil
			}
			c.mu.Lock()
			delete(c.vidCache, vid)
			c.mu.Unlock()
		}
		if allNotFound {
			lastErr = &blobNotFoundError{lastErr}
		}
		return nil, fmt.Errorf("chunkstore: read %s: %w", fid, lastErr)
	})
}

// blobAnswerWait is how long a read waits for a location to start its answer
// before it asks the next one too. A location that hangs (a stalled disk, a
// one-way network fault) can stay registered with the master, and would
// otherwise use up the caller's whole time. It is short enough for a guest
// read to get the second location's answer within its own budget.
const blobAnswerWait = 2 * time.Second

// getFromAll asks the locations in turn, the next one when one has failed or
// has not started to answer within blobAnswerWait. A location that is late
// stays asked, and the first needle to arrive is the answer. On failure lastErr
// is the last answer's error, or a timeout if there was one, and allNotFound
// whether every location answered 404.
func (c *SWFS) getFromAll(ctx context.Context, urls []string, fid string) (b []byte, allNotFound bool, lastErr error) {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel() // ends what is still asked
	type reply struct {
		b   []byte
		err error
	}
	replies, late := make(chan reply, len(urls)), make(chan struct{}, len(urls))
	ask := func(host string) {
		wait := time.AfterFunc(blobAnswerWait, func() {
			c.mu.Lock()
			c.late[host] = time.Now()
			c.mu.Unlock()
			late <- struct{}{}
		})
		defer wait.Stop()
		b, err := c.getFrom(ctx, host, fid, wait)
		replies <- reply{b, err}
	}
	urls = c.lateLast(urls)
	allNotFound = true
	for asked, replied := 0, 0; replied < len(urls); {
		if asked < len(urls) {
			go ask(urls[asked])
			asked++
		}
		select {
		case <-late:
		case r := <-replies:
			if r.err == nil {
				return r.b, false, nil
			}
			replied++
			if !errors.Is(lastErr, context.DeadlineExceeded) { // maintenanceCall reads again after a timeout
				lastErr = r.err
			}
			var se *blobStatusError
			if !errors.As(r.err, &se) || se.code != http.StatusNotFound {
				allNotFound = false
			}
		}
	}
	return nil, allNotFound && lastErr != nil, lastErr
}

// lateLast is urls in the order to ask them: those that were never late as
// they come, then the others, the one that was late the longest ago first. A
// location that hangs so costs one wait, not one for every read.
func (c *SWFS) lateLast(urls []string) []string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.SortedStableFunc(slices.Values(urls), func(a, b string) int { return c.late[a].Compare(c.late[b]) })
}

// blobStatusError is a volume server's non-200 answer to a needle GET.
type blobStatusError struct {
	code int
	host string
}

func (e *blobStatusError) Error() string { return fmt.Sprintf("http %d from %s", e.code, e.host) }

// blobNotFoundError marks a read every location answered 404: it reads as
// the last location's error and matches ErrBlobNotFound.
type blobNotFoundError struct{ err error }

func (e *blobNotFoundError) Error() string        { return e.err.Error() }
func (e *blobNotFoundError) Unwrap() error        { return e.err }
func (e *blobNotFoundError) Is(target error) bool { return target == ErrBlobNotFound }

// getFrom reads a needle from host. It stops wait when the answer starts; a
// redirect is not one yet: the server that it names can hang.
func (c *SWFS) getFrom(ctx context.Context, host, fid string, wait *time.Timer) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+host+"/"+fid, nil)
	if err != nil {
		return nil, err
	}
	resp, err := answer.DoHTTP(c.http, req, answer.Unsent)
	if err != nil {
		return nil, err
	}
	wait.Stop()
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// Drain before close so the connection is reused: a 404 is an
		// ordinary answer while a restore target hydrates.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, answer.HTTPStatusFailure(resp.StatusCode, &blobStatusError{code: resp.StatusCode, host: host})
	}
	return io.ReadAll(resp.Body)
}

// lookupVolume returns vid's locations; cached reports that they came from
// the cache rather than a lookup made now.
func (c *SWFS) lookupVolume(ctx context.Context, vid string) (urls []string, cached bool, err error) {
	c.mu.Lock()
	urls, ok := c.vidCache[vid]
	c.mu.Unlock()
	if ok && len(urls) > 0 {
		return urls, true, nil
	}
	resp, err := c.fc.LookupVolume(ctx, &filerpb.LookupVolumeRequest{VolumeIds: []string{vid}})
	if err != nil {
		return nil, false, fmt.Errorf("chunkstore: lookup volume %s: %w", vid, err)
	}
	for _, l := range resp.GetLocationsMap()[vid].GetLocations() {
		if l.GetUrl() != "" {
			urls = append(urls, l.Url)
		}
	}
	if len(urls) == 0 {
		return nil, false, fmt.Errorf("chunkstore: volume %s has no locations", vid)
	}
	c.mu.Lock()
	c.vidCache[vid] = urls
	c.mu.Unlock()
	return urls, false, nil
}

var (
	_ Filer = (*SWFS)(nil)
	_ Blobs = (*SWFS)(nil)
)

// ErrBlobDeleteRejected identifies a definite per-object refusal (HTTP 400).
// It never proves the needle absent.
var ErrBlobDeleteRejected = errors.New("chunkstore: blob DELETE rejected")

// DeleteBlob removes an immutable needle from every resolved replica. A
// partial/unknown result is an error, so GC retains its binding tombstone
// and retries later; no response body is used to infer success.
// SeaweedFS writeDeleteResult returns 202 after ReplicatedDelete completes.
func (c *SWFS) DeleteBlob(ctx context.Context, fid string) error {
	return maintenanceError(ctx, func(ctx context.Context) error {
		vid, needle, ok := strings.Cut(fid, ",")
		if !ok || vid == "" || needle == "" || strings.ContainsAny(fid, "/\\?#% \r\n") {
			return fmt.Errorf("chunkstore: bad deletion fid %q", fid)
		}
		urls, _, err := c.lookupVolume(ctx, vid)
		if err != nil {
			return err
		}
		for _, host := range urls {
			req, err := http.NewRequestWithContext(ctx, http.MethodDelete, "http://"+host+"/"+fid, nil)
			if err != nil {
				return err
			}
			resp, err := answer.DoHTTP(c.http, req, answer.Unsent)
			if err != nil {
				return err
			}
			// Drain before close so the connection is reused.
			_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
			resp.Body.Close()
			if resp.StatusCode == http.StatusBadRequest {
				return answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("%w: delete %s: http %d", ErrBlobDeleteRejected, fid, resp.StatusCode))
			}
			if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted && resp.StatusCode != http.StatusNoContent && resp.StatusCode != http.StatusNotFound {
				return answer.HTTPStatusFailure(resp.StatusCode, fmt.Errorf("chunkstore: delete %s: http %d", fid, resp.StatusCode))
			}
		}
		return nil
	})
}
