package filer

import (
	"bytes"
	"context"
	"math"
	"math/bits"
	"math/rand/v2"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
)

// The filer draws file ids from the master in batches and hands them out one
// upload at a time. An upload then does not wait on the master for its file id,
// and uploads go on while the master cannot assign: through a leader change, a
// new leader assigns nothing until its warm-up (three heartbeats, 15 seconds)
// is over, on top of the election.
const (
	// At least assignPoolVolumes batches of a kind, each on the volume the
	// master picked for it, take turns, so uploads spread over volumes instead
	// of queueing on one. A busy kind with more writable volumes spreads over
	// up to assignPoolMaxVolumes batches.
	assignPoolVolumes    = 4
	assignPoolMaxVolumes = 32
	// The batches of a kind hold about assignPoolVolumes*assignPoolBatchTime
	// of its recent uploads together, and are refilled when they hold less
	// than half of that, so they keep about 30 seconds of uploads: the warm-up
	// and the election that comes before it.
	assignPoolBatchTime = 15 * time.Second
	assignPoolMinBatch  = 8
	assignPoolMaxBatch  = 1024
	// assignPoolBatchBytes bounds what a batch can add to its volume past the
	// size the master saw when it picked the volume, and so does an eighth of
	// the volume size limit: a volume picked just under its limit stays well
	// within the largest a volume can grow to.
	assignPoolBatchBytes = 1 << 30
	// assignPoolChunkSize is the upload size assumed when uploads do not say.
	assignPoolChunkSize = 8 << 20
	// assignPoolMaxAge is how long the ids of a batch are handed out: long
	// enough for its turns among the other batches of its kind.
	assignPoolMaxAge = 2 * time.Minute
	// assignPoolRetryAfter spaces the refills of a kind whose last one failed.
	assignPoolRetryAfter = time.Second
	// assignPoolLendAfter is how long an upload that another size class of its
	// kind can lend to waits on the master: about one failed attempt, where
	// operation.Assign would retry for 30 seconds.
	assignPoolLendAfter = time.Second
	// assignPoolRefillTimeout bounds a refill as operation.Assign bounds an
	// assignment.
	assignPoolRefillTimeout = 30 * time.Second
)

// InitAssignPool makes the pool Assign hands file ids out of. The master
// client tells it when a volume leaves a server or stops taking writes.
func (f *Filer) InitAssignPool() {
	f.assignPool = newAssignPool(func(ctx context.Context, grpcDialOption grpc.DialOption, requests ...*operation.VolumeAssignRequest) (*operation.AssignResult, error) {
		return operation.Assign(ctx, f.GetMaster, grpcDialOption, requests[0], requests[1:]...)
	}, func(vid uint32) ([]wdclient.Location, bool) {
		return f.MasterClient.GetLocations(vid)
	})
	f.MasterClient.SetOnVolumeLocationChangeFn(f.assignPool.volumeLocationChanged)
	f.MasterClient.SetOnVolumeWritableChangeFn(f.assignPool.volumeWritableChanged)
}

// Assign assigns the file id of one upload of the kind primary asks for,
// falling back to alternative as operation.Assign does, and reaching the
// master with grpcDialOption. It hands the id out of a batch the filer drew
// from the master when it can.
func (f *Filer) Assign(ctx context.Context, grpcDialOption grpc.DialOption, primary, alternative *operation.VolumeAssignRequest) (*operation.AssignResult, error) {
	if f.assignPool == nil {
		return operation.Assign(ctx, f.GetMaster, grpcDialOption, primary, alternative)
	}
	return f.assignPool.Assign(ctx, grpcDialOption, primary, alternative)
}

// SetVolumeSizeLimit tells Assign the masters' volume size limit, which bounds
// the uploads a batch holds.
func (f *Filer) SetVolumeSizeLimit(bytes uint64) {
	if f.assignPool != nil {
		f.assignPool.setVolumeSizeLimit(bytes)
	}
}

// SetVolumeGuard gives Assign the volume servers' signing key, if this filer
// has it: when the master signs uploads, an id handed out of a batch needs a
// token of its own.
func (f *Filer) SetVolumeGuard(guard *security.Guard) {
	if f.assignPool != nil {
		f.assignPool.setGuard(guard)
	}
}

// assignShape is what the master picks a volume by, and the size class of the
// uploads: the master counts each id of a batch as pending by the batch's
// upload size, so small uploads do not draw from batches sized for large ones.
type assignShape struct {
	sizeClass           int
	collection          string
	replication         string
	diskType            string
	dataCenter          string
	rack                string
	dataNode            string
	writableVolumeCount uint32
}

func shapeOf(r *operation.VolumeAssignRequest) assignShape {
	return assignShape{
		sizeClass:           (bits.Len64(uploadSizeOf(r)) + 1) / 2,
		collection:          r.Collection,
		replication:         r.Replication,
		diskType:            r.DiskType,
		dataCenter:          r.DataCenter,
		rack:                r.Rack,
		dataNode:            r.DataNode,
		writableVolumeCount: r.WritableVolumeCount,
	}
}

// assignBatch is count file ids the master handed out at once: needle ids
// first.Key up to first.Key+count-1 in volume first.VolumeId. Each id handed
// out gets a cookie of its own, so one upload's id does not tell the ids of
// its neighbours.
type assignBatch struct {
	first   needle.FileId
	count   uint64
	used    uint64
	result  operation.AssignResult // where the volume is: Url, PublicUrl, GrpcPort, Replicas
	signed  bool                   // the master signed the upload: sign each id handed out
	drawnAt time.Time
	// key is this filer's signing key when the batch was drawn; a reload that
	// changes it retires the batch
	key security.SigningKey
	// bytesLeft is what the uploads of its ids may still add to the volume, by
	// the sizes they say: a batch sized for small uploads hands out few ids to
	// large ones.
	bytesLeft uint64
}

func (b *assignBatch) servedBy(url string) bool {
	if b.result.Url == url {
		return true
	}
	for _, replica := range b.result.Replicas {
		if replica.Url == url {
			return true
		}
	}
	return false
}

type assignShapePool struct {
	batches   []*assignBatch
	next      int
	refilling bool
	retryAt   time.Time
	lastUsed  time.Time
	// uploadSize is the largest size the uploads of this kind said or were
	// assumed to have
	uploadSize uint64
	// rate is the uploads per second of this kind, counted over windows of a
	// second and smoothed
	rate        float64
	windowStart time.Time
	windowCount int
}

func (sp *assignShapePool) count(now time.Time) {
	sp.lastUsed = now
	sp.windowCount++
	if elapsed := now.Sub(sp.windowStart).Seconds(); elapsed >= 1 {
		// the rate before the window counts half as much for each second of it
		windowRate := float64(sp.windowCount) / elapsed
		sp.rate = windowRate + (sp.rate-windowRate)*math.Pow(0.5, elapsed)
		sp.windowStart, sp.windowCount = now, 0
	}
}

// batchSize is how many ids the next batch of sp asks for, holding at most
// batchBytes of uploads, and how many batches of sp take turns.
func (sp *assignShapePool) batchSize(batchBytes uint64) (size, batches uint64) {
	uploadSize := sp.uploadSize
	if uploadSize == 0 {
		uploadSize = assignPoolChunkSize
	}
	// this package's min and max take int64s
	limit := uint64(assignPoolMaxBatch)
	if byBytes := batchBytes / uploadSize; byBytes < limit {
		limit = byBytes
	}
	size = uint64(math.Ceil(sp.rate * assignPoolBatchTime.Seconds()))
	if size > limit {
		size = limit
	}
	if size < assignPoolMinBatch {
		size = assignPoolMinBatch
	}
	total := size * assignPoolVolumes
	batches = sp.fanOut(total / assignPoolMinBatch)
	size = (total + batches - 1) / batches
	if size < assignPoolMinBatch {
		size = assignPoolMinBatch
	}
	return size, batches
}

// fanOut is how many batches of sp take turns, at most limit. The master picks
// the volume of each batch among the writable volumes of the kind, so batches
// all on volumes of their own tell there may be more volumes to spread over,
// and batches sharing volumes tell there are few: sp keeps twice as many
// batches as it has volumes, which settles at about 1.6 batches per writable
// volume.
func (sp *assignShapePool) fanOut(limit uint64) uint64 {
	if limit > assignPoolMaxVolumes {
		limit = assignPoolMaxVolumes
	}
	if limit <= assignPoolVolumes {
		return assignPoolVolumes
	}
	var seen [assignPoolMaxVolumes / 2]needle.VolumeId
	volumes := seen[:0]
	for _, b := range sp.batches {
		if 2*uint64(len(volumes)) >= limit {
			return limit
		}
		if !slices.Contains(volumes, b.first.VolumeId) {
			volumes = append(volumes, b.first.VolumeId)
		}
	}
	n := 2 * uint64(len(volumes))
	if n > limit {
		n = limit
	}
	if n < assignPoolVolumes {
		n = assignPoolVolumes
	}
	return n
}

// uploadSizeOf is the size an upload says, or assignPoolChunkSize when it does
// not say.
func uploadSizeOf(r *operation.VolumeAssignRequest) uint64 {
	if r.ExpectedDataSize > 0 {
		return r.ExpectedDataSize
	}
	return assignPoolChunkSize
}

// remaining is how many more uploads of the kind's size its batches can take,
// by their ids and their bytes.
func (sp *assignShapePool) remaining() (n uint64) {
	for _, b := range sp.batches {
		ids := b.count - b.used
		if sp.uploadSize > 0 && b.bytesLeft/sp.uploadSize < ids {
			ids = b.bytesLeft / sp.uploadSize
		}
		n += ids
	}
	return n
}

type assignPool struct {
	// assign is operation.Assign against the filer's masters.
	assign func(ctx context.Context, grpcDialOption grpc.DialOption, requests ...*operation.VolumeAssignRequest) (*operation.AssignResult, error)
	// locations is what the master last said about where a volume is.
	locations func(vid uint32) ([]wdclient.Location, bool)
	now       func() time.Time
	// background runs a refill.
	background func(func())

	mu sync.Mutex
	// guard signs the uploads of the ids handed out when the master signs
	// uploads; it holds the volume servers' signing key, if this filer has it.
	guard *security.Guard
	// unsigned is set when the master signs uploads with a key this filer
	// does not have: an id handed out after the first of its batch would come
	// without a token the volume server takes, so ids are assigned one by one
	// until a reload changes unsignedKey, the key that could not sign.
	unsigned    bool
	unsignedKey security.SigningKey
	shapes      map[assignShape]*assignShapePool
	sweptAt     time.Time
	// volumeSizeLimit is the masters' volume size limit in bytes, 0 until known
	volumeSizeLimit atomic.Uint64
	// invalidations counts the collections dropped and the volume removals
	// seen, so a batch drawn before one is not pooled after it: its volume may
	// be the one gone.
	invalidations uint64
	// deleting counts the deletes this filer runs on each collection. Their
	// uploads go to the master meanwhile, which refuses them once it fenced
	// the collection, instead of to a batch drawn before the fence.
	deleting map[string]int
}

func newAssignPool(assign func(ctx context.Context, grpcDialOption grpc.DialOption, requests ...*operation.VolumeAssignRequest) (*operation.AssignResult, error), locations func(vid uint32) ([]wdclient.Location, bool)) *assignPool {
	return &assignPool{
		assign:     assign,
		locations:  locations,
		now:        time.Now,
		background: func(f func()) { go f() },
		shapes:     make(map[assignShape]*assignShapePool),
		deleting:   make(map[string]int),
	}
}

func (p *assignPool) setVolumeSizeLimit(bytes uint64) {
	p.volumeSizeLimit.Store(bytes)
}

// batchBytes is the most a batch holds: assignPoolBatchBytes, or an eighth of
// the volume size limit when that is less.
func (p *assignPool) batchBytes() uint64 {
	if limit := p.volumeSizeLimit.Load() / 8; limit > 0 && limit < assignPoolBatchBytes {
		return limit
	}
	return assignPoolBatchBytes
}

func (p *assignPool) setGuard(guard *security.Guard) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.guard = guard
	p.unsigned = false
}

func (p *assignPool) signingKeyLocked() security.SigningKey {
	if p.guard == nil {
		return nil
	}
	return p.guard.SigningKey()
}

func (p *assignPool) unsignedLocked() bool {
	return p.unsigned && bytes.Equal(p.unsignedKey, p.signingKeyLocked())
}

// pooled tells whether an assignment can come from a batch. One that asks for
// several ids, or for a volume with a TTL, goes to the master as asked: a
// volume with a TTL stops taking uploads before it expires, which the master
// knows when it picks one and a batch would not. So does an upload too large
// for a batch of the smallest size to hold.
func (p *assignPool) pooled(r *operation.VolumeAssignRequest) bool {
	return r != nil && r.Count <= 1 && r.Ttl == "" && uploadSizeOf(r) <= p.batchBytes()/assignPoolMinBatch
}

// Assign hands out one file id of the kind primary asks for from a batch, and
// draws a batch from the master when none has an id left. The batch is drawn
// for primary only: alternative, the location primary falls back to, serves
// the one upload that needs it and is not pooled. A refill reaches the master
// with the grpcDialOption of the assignment that started it.
func (p *assignPool) Assign(ctx context.Context, grpcDialOption grpc.DialOption, primary, alternative *operation.VolumeAssignRequest) (*operation.AssignResult, error) {
	if !p.pooled(primary) {
		return p.assign(ctx, grpcDialOption, primary, alternative)
	}
	shape := shapeOf(primary)
	size := uploadSizeOf(primary)
	now := p.now()

	p.mu.Lock()
	if p.deleting[shape.collection] > 0 {
		// left to the master's fence while the delete runs
		p.mu.Unlock()
		return p.assign(ctx, grpcDialOption, primary, alternative)
	}
	sp := p.shapeLocked(shape, now)
	sp.count(now)
	if size > sp.uploadSize {
		sp.uploadSize = size
	}
	if result := p.takeLocked(sp, now, size); result != nil {
		p.refillLocked(shape, sp, grpcDialOption, primary)
		p.mu.Unlock()
		return result, nil
	}
	// One batch of a kind is drawn at a time: the uploads that miss while it
	// is drawn are assigned one id each, as before pooling.
	batch := *primary
	drawing := !p.unsignedLocked() && !sp.refilling
	if drawing {
		batch.Count, _ = sp.batchSize(p.batchBytes())
		batch.ExpectedDataSize = sp.uploadSize
		sp.refilling = true
	}
	invalidations := p.invalidations
	lending := p.lendsLocked(shape, size, now)
	p.mu.Unlock()

	var fallback *operation.VolumeAssignRequest
	if alternative != nil {
		one := *alternative
		one.Count = 1
		fallback = &one
	}
	assignCtx, cancel := ctx, context.CancelFunc(func() {})
	if lending {
		assignCtx, cancel = context.WithTimeout(ctx, assignPoolLendAfter)
	}
	result, err := p.assign(assignCtx, grpcDialOption, &batch, fallback)
	cancel()

	p.mu.Lock()
	defer p.mu.Unlock()
	if drawing {
		sp.refilling = false
	}
	if err != nil {
		// another upload's batch may have come in while the master failed,
		// and the other size classes of the kind may have the bytes left
		if pooled := p.takeAnyClassLocked(shape, size); pooled != nil {
			return pooled, nil
		}
		if !lending || ctx.Err() != nil {
			return result, err
		}
		// the other size classes ran out meanwhile: wait on the master after all
		p.mu.Unlock()
		result, err = p.assign(ctx, grpcDialOption, primary, fallback)
		p.mu.Lock()
		return result, err
	}
	if result.Count <= 1 {
		return result, nil
	}
	b := p.newBatchLocked(result, p.now(), batch.ExpectedDataSize)
	if b == nil {
		// hand out the first id with the master's token
		result.Count = 1
		return result, nil
	}
	first := p.handOutLocked(b, size)
	if sp := p.shapes[shape]; sp != nil && p.invalidations == invalidations {
		sp.batches = append(sp.batches, b)
	}
	return first, nil
}

// takeAnyClassLocked hands out an id from the batches of shape, or else from
// those of another size class of the same kind with size bytes left.
func (p *assignPool) takeAnyClassLocked(shape assignShape, size uint64) *operation.AssignResult {
	now := p.now()
	if sp := p.shapes[shape]; sp != nil {
		if pooled := p.takeLocked(sp, now, size); pooled != nil {
			return pooled
		}
	}
	for other, sp := range p.shapes {
		if otherClassOf(other, shape) {
			if pooled := p.takeLocked(sp, now, size); pooled != nil {
				// the sweep keeps a lender while it lends
				sp.lastUsed = now
				return pooled
			}
		}
	}
	return nil
}

// lendsLocked tells whether another size class of the kind of shape has a
// batch with size bytes left.
func (p *assignPool) lendsLocked(shape assignShape, size uint64, now time.Time) bool {
	for other, sp := range p.shapes {
		if otherClassOf(other, shape) {
			for _, b := range sp.batches {
				if b.bytesLeft >= size && p.usableLocked(b, now) {
					return true
				}
			}
		}
	}
	return false
}

// otherClassOf tells whether other is another size class of the kind of shape.
func otherClassOf(other, shape assignShape) bool {
	if other.sizeClass == shape.sizeClass {
		return false
	}
	other.sizeClass = shape.sizeClass
	return other == shape
}

func (p *assignPool) shapeLocked(shape assignShape, now time.Time) *assignShapePool {
	if now.Sub(p.sweptAt) >= assignPoolMaxAge {
		p.sweptAt = now
		for s, sp := range p.shapes {
			if !sp.refilling && now.Sub(sp.lastUsed) >= assignPoolMaxAge {
				delete(p.shapes, s)
			}
		}
	}
	sp := p.shapes[shape]
	if sp == nil {
		sp = &assignShapePool{windowStart: now}
		p.shapes[shape] = sp
	}
	return sp
}

// takeLocked hands out an id for an upload of size bytes from the batches of
// sp in turn, skipping those with too few bytes left for it, after dropping
// those that are used up, too old, or whose volume became read-only where the
// batch writes to it.
func (p *assignPool) takeLocked(sp *assignShapePool, now time.Time, size uint64) *operation.AssignResult {
	sp.batches = slices.DeleteFunc(sp.batches, func(b *assignBatch) bool {
		return !p.usableLocked(b, now)
	})
	turns := len(sp.batches)
	if turns == 0 {
		return nil
	}
	for i := 0; i < turns; i++ {
		if b := sp.batches[(sp.next+i)%turns]; b.bytesLeft >= size {
			sp.next += i + 1
			return p.handOutLocked(b, size)
		}
	}
	return nil
}

func (p *assignPool) usableLocked(b *assignBatch, now time.Time) bool {
	if b.used >= b.count || b.bytesLeft == 0 || now.Sub(b.drawnAt) >= assignPoolMaxAge || !bytes.Equal(b.key, p.signingKeyLocked()) {
		return false
	}
	// Only what the master said counts: right after a leader change nothing
	// may be known about the volume yet, which is no reason to drop it. A
	// volume listed without one of the servers the batch writes to moved
	// away from it, maybe while the master link was down and its removal
	// went unseen, and a write fanned out to it fails.
	if locations, found := p.locations(uint32(b.first.VolumeId)); found && len(locations) > 0 {
		writable := make(map[string]bool, len(locations))
		for _, location := range locations {
			writable[location.Url] = !location.ReadOnly
		}
		if !writable[b.result.Url] {
			return false
		}
		for _, replica := range b.result.Replicas {
			if !writable[replica.Url] {
				return false
			}
		}
	}
	return true
}

func (p *assignPool) handOutLocked(b *assignBatch, size uint64) *operation.AssignResult {
	fid := needle.NewFileId(b.first.VolumeId, uint64(b.first.Key)+b.used, rand.Uint32()).String()
	b.used++
	if size > b.bytesLeft {
		size = b.bytesLeft
	}
	b.bytesLeft -= size
	result := b.result
	result.Fid = fid
	result.Count = 1
	if b.signed && p.guard != nil {
		result.Auth = security.GenJwtForVolumeServer(b.key, p.guard.ExpiresAfterSec(), fid)
	}
	return &result
}

// newBatchLocked makes a batch of what the master handed out for uploads of
// uploadSize bytes each, or returns nil when its ids cannot be handed out one
// by one. The batch holds only the bytes the master counted as pending for it.
func (p *assignPool) newBatchLocked(result *operation.AssignResult, now time.Time, uploadSize uint64) *assignBatch {
	first, err := needle.ParseFileIdFromString(result.Fid)
	if err != nil {
		glog.Warningf("assign: file id %q from the master: %v", result.Fid, err)
		return nil
	}
	signed := result.Auth != ""
	// one read of the key, which a reload changes without the pool's lock
	key := p.signingKeyLocked()
	if signed && !canSign(key, result.Auth) {
		if !p.unsignedLocked() {
			glog.Warningf("assign: the master signs uploads with a key this filer does not have (jwt.signing.key in security.toml), so file ids are assigned one at a time")
		}
		p.unsigned, p.unsignedKey = true, key
		return nil
	}
	bytesLeft := p.batchBytes()
	if uploadSize > 0 && result.Count <= bytesLeft/uploadSize {
		bytesLeft = result.Count * uploadSize
	}
	return &assignBatch{first: *first, count: result.Count, result: *result, signed: signed, drawnAt: now, key: key, bytesLeft: bytesLeft}
}

func canSign(key security.SigningKey, token security.EncodedJwt) bool {
	if len(key) == 0 {
		return false
	}
	_, err := security.DecodeJwt(key, token, &security.SeaweedFileIdClaims{})
	return err == nil
}

// refillLocked draws another batch in the background when sp has fewer
// batches than take turns or less than half of the ids they would hold, and is
// not drawing one already.
func (p *assignPool) refillLocked(shape assignShape, sp *assignShapePool, grpcDialOption grpc.DialOption, primary *operation.VolumeAssignRequest) {
	if sp.refilling || p.unsignedLocked() || p.now().Before(sp.retryAt) {
		return
	}
	size, batches := sp.batchSize(p.batchBytes())
	if uint64(len(sp.batches)) >= batches && sp.remaining() >= size*batches/2 {
		return
	}
	sp.refilling = true
	request := *primary
	request.Count = size
	request.ExpectedDataSize = sp.uploadSize
	invalidations := p.invalidations
	p.background(func() {
		p.refill(shape, sp, grpcDialOption, &request, invalidations)
	})
}

func (p *assignPool) refill(shape assignShape, sp *assignShapePool, grpcDialOption grpc.DialOption, request *operation.VolumeAssignRequest, invalidations uint64) {
	ctx, cancel := context.WithTimeout(context.Background(), assignPoolRefillTimeout)
	result, err := p.assign(ctx, grpcDialOption, request)
	cancel()

	p.mu.Lock()
	defer p.mu.Unlock()
	sp.refilling = false
	if err != nil {
		sp.retryAt = p.now().Add(assignPoolRetryAfter)
		glog.V(1).Infof("assign: drawing %d file ids of collection %q: %v", request.Count, shape.collection, err)
		return
	}
	if p.invalidations != invalidations || p.shapes[shape] != sp {
		return
	}
	if b := p.newBatchLocked(result, p.now(), request.ExpectedDataSize); b != nil {
		sp.batches = append(sp.batches, b)
	}
}

// deletingCollection forgets the batches of a collection this filer is about
// to delete, as an upload into its volumes would be lost with them, and keeps
// its uploads off batches until done is called once the master's delete
// returned. They go to the master meanwhile, which refuses them once it fenced
// the collection, where a batch drawn before the fence would go on placing
// them. A batch whose draw is in flight is not pooled either, since the drop
// counts as an invalidation.
func (p *assignPool) deletingCollection(collection string) (done func()) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.deleting[collection]++
	p.invalidations++
	for shape := range p.shapes {
		if shape.collection == collection {
			delete(p.shapes, shape)
		}
	}
	return func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		if p.deleting[collection]--; p.deleting[collection] == 0 {
			delete(p.deleting, collection)
		}
	}
}

// volumeLocationChanged forgets the batches whose volume left a server they
// write to, deleted or moved away.
func (p *assignPool) volumeLocationChanged(location wdclient.Location, addedVids, deletedVids []uint32) {
	if len(deletedVids) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.invalidations++
	for _, sp := range p.shapes {
		sp.batches = slices.DeleteFunc(sp.batches, func(b *assignBatch) bool {
			return slices.Contains(deletedVids, uint32(b.first.VolumeId)) && b.servedBy(location.Url)
		})
	}
}

// volumeWritableChanged forgets the batches on volumes the master stopped
// assigning writes to, such as for maintenance, a vacuum or being full, so
// uploads follow the master to the volumes it picks instead.
func (p *assignPool) volumeWritableChanged(_ wdclient.Location, unwritableVids, _ []uint32) {
	if len(unwritableVids) == 0 {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.invalidations++
	for _, sp := range p.shapes {
		sp.batches = slices.DeleteFunc(sp.batches, func(b *assignBatch) bool {
			return slices.Contains(unwritableVids, uint32(b.first.VolumeId))
		})
	}
}
