package filer

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/security"
	"github.com/seaweedfs/seaweedfs/weed/storage/needle"
	"github.com/seaweedfs/seaweedfs/weed/wdclient"
	"google.golang.org/grpc"
)

// fakeAssignMaster hands out the next volume, in turn among volumes, and the
// next needle ids for each assignment, as the master does.
type fakeAssignMaster struct {
	mu          sync.Mutex
	volumes     uint32
	turn        uint32
	nextKey     uint64
	calls       []operation.VolumeAssignRequest // the first request of each call
	fallbacks   []operation.VolumeAssignRequest // the fallback requests that were used
	err         error                           // fails every request
	failPrimary bool                            // fails the first request only
	signingKey  security.SigningKey
	readOnly    map[uint32]bool
	unwritable  map[uint32]bool   // volumes the master no longer picks
	movedTo     map[uint32]string // the server a volume is listed on now
	replica     string            // a second server every volume is on
	onAssign    func()            // runs once, while the next assignment is in flight
	random      *rand.Rand        // picks volumes at random instead of in turn
}

func (m *fakeAssignMaster) assign(ctx context.Context, _ grpc.DialOption, requests ...*operation.VolumeAssignRequest) (*operation.AssignResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.calls = append(m.calls, *requests[0])
	if onAssign := m.onAssign; onAssign != nil {
		m.onAssign = nil
		onAssign()
	}
	if m.err != nil {
		return &operation.AssignResult{}, m.err
	}
	request := requests[0]
	if m.failPrimary {
		if len(requests) < 2 || requests[1] == nil {
			return &operation.AssignResult{}, errors.New("no writable volumes at the preferred location")
		}
		request = requests[1]
		m.fallbacks = append(m.fallbacks, *request)
	}
	count := request.Count
	if count == 0 {
		count = 1
	}
	vid := m.turn%m.volumes + 1
	m.turn++
	for tries := uint32(1); m.unwritable[vid] && tries < m.volumes; tries++ {
		vid = m.turn%m.volumes + 1
		m.turn++
	}
	if m.random != nil {
		vid = m.random.Uint32N(m.volumes) + 1
	}
	fid := needle.NewFileId(needle.VolumeId(vid), m.nextKey, 0x0a0b0c0d).String()
	m.nextKey += count
	replicas := []operation.Location{{Url: volumeUrl(vid)}}
	if m.replica != "" {
		replicas = append(replicas, operation.Location{Url: m.replica})
	}
	return &operation.AssignResult{
		Fid:      fid,
		Count:    count,
		Url:      volumeUrl(vid),
		Auth:     security.GenJwtForVolumeServer(m.signingKey, 10, fid),
		Replicas: replicas,
	}, nil
}

func (m *fakeAssignMaster) locations(vid uint32) ([]wdclient.Location, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if url, moved := m.movedTo[vid]; moved {
		return []wdclient.Location{{Url: url}}, true
	}
	locations := []wdclient.Location{{Url: volumeUrl(vid), ReadOnly: m.readOnly[vid]}}
	if m.replica != "" {
		locations = append(locations, wdclient.Location{Url: m.replica})
	}
	return locations, true
}

func (m *fakeAssignMaster) callCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	return len(m.calls)
}

func (m *fakeAssignMaster) call(i int) operation.VolumeAssignRequest {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.calls[i]
}

func volumeUrl(vid uint32) string {
	return fmt.Sprintf("127.0.0.1:%d", 8080+vid)
}

type testAssignPool struct {
	*assignPool
	master  *fakeAssignMaster
	clock   time.Time
	refills []func()
}

// newTestAssignPool makes a pool whose refills wait for runRefills, on a clock
// the test moves.
func newTestAssignPool(volumes uint32) *testAssignPool {
	m := &fakeAssignMaster{volumes: volumes, nextKey: 0x100, readOnly: map[uint32]bool{}, unwritable: map[uint32]bool{}}
	t := &testAssignPool{master: m, clock: time.Unix(1_700_000_000, 0)}
	t.assignPool = newAssignPool(m.assign, m.locations)
	t.now = func() time.Time { return t.clock }
	t.background = func(f func()) { t.refills = append(t.refills, f) }
	return t
}

func (t *testAssignPool) runRefills() {
	for len(t.refills) > 0 {
		refills := t.refills
		t.refills = nil
		for _, refill := range refills {
			refill()
		}
	}
}

func uploadRequest() *operation.VolumeAssignRequest {
	return &operation.VolumeAssignRequest{Count: 1, Collection: "c", Replication: "001"}
}

func (t *testAssignPool) mustAssign(tb testing.TB) *operation.AssignResult {
	tb.Helper()
	result, err := t.Assign(context.Background(), nil, uploadRequest(), nil)
	if err != nil {
		tb.Fatal(err)
	}
	if result.Count != 1 {
		tb.Fatalf("%s: count %d, want 1", result.Fid, result.Count)
	}
	return result
}

func mustParseFid(tb testing.TB, fid string) *needle.FileId {
	tb.Helper()
	parsed, err := needle.ParseFileIdFromString(fid)
	if err != nil {
		tb.Fatalf("%s: %v", fid, err)
	}
	return parsed
}

func TestAssignPoolHandsOutABatchOneIdAtATime(t *testing.T) {
	p := newTestAssignPool(1)

	first := mustParseFid(t, p.mustAssign(t).Fid)
	if got := p.master.call(0); got.Count != assignPoolMinBatch || got.Collection != "c" || got.Replication != "001" {
		t.Fatalf("drew %+v, want %d ids of the upload's kind", got, assignPoolMinBatch)
	}
	cookies := map[uint32]bool{uint32(first.Cookie): true}
	for i := uint64(1); i < assignPoolMinBatch; i++ {
		fid := mustParseFid(t, p.mustAssign(t).Fid)
		cookies[uint32(fid.Cookie)] = true
		if fid.VolumeId != first.VolumeId || uint64(fid.Key) != uint64(first.Key)+i {
			t.Fatalf("id %d of the batch is %s, want key %x in volume %d", i, fid, uint64(first.Key)+i, first.VolumeId)
		}
	}
	if n := p.master.callCount(); n != 1 {
		t.Fatalf("the master was asked %d times for %d uploads, want once", n, assignPoolMinBatch)
	}
	// a shared cookie would let one upload's id read its neighbours' without
	// a read JWT
	if len(cookies) < assignPoolMinBatch-1 {
		t.Fatalf("%d ids of a batch share %d cookies, want one each", assignPoolMinBatch, len(cookies))
	}
}

func TestAssignPoolTakesTurnsOverVolumes(t *testing.T) {
	p := newTestAssignPool(8)
	p.mustAssign(t)
	for i := 0; i < assignPoolVolumes; i++ {
		p.mustAssign(t)
		p.runRefills()
	}

	seen := map[needle.VolumeId]int{}
	for i := 0; i < 2*assignPoolVolumes; i++ {
		seen[mustParseFid(t, p.mustAssign(t).Fid).VolumeId]++
	}
	if len(seen) != assignPoolVolumes {
		t.Fatalf("%d uploads in a row went to volumes %v, want %d volumes in turn", 2*assignPoolVolumes, seen, assignPoolVolumes)
	}
}

func TestAssignPoolKeepsAssigningWhileTheMasterCannot(t *testing.T) {
	p := newTestAssignPool(8)
	p.mustAssign(t)
	for i := 0; i < assignPoolVolumes; i++ {
		p.mustAssign(t)
		p.runRefills()
	}
	pooled := p.shapes[shapeOf(uploadRequest())].remaining()

	p.master.mu.Lock()
	p.master.err = errors.New("no leader")
	p.master.mu.Unlock()
	handed := map[string]bool{}
	for i := uint64(0); i < pooled; i++ {
		result := p.mustAssign(t)
		if handed[result.Fid] {
			t.Fatalf("%s handed out twice", result.Fid)
		}
		handed[result.Fid] = true
		p.runRefills()
	}
	if _, err := p.Assign(context.Background(), nil, uploadRequest(), nil); err == nil {
		t.Fatal("assigned more ids than the pool held while the master could not assign")
	}
}

func TestAssignPoolDrawsAgainAfterTheBatchesAge(t *testing.T) {
	p := newTestAssignPool(1)
	// uploads keep coming, but the refills started meanwhile never finish
	for i := 0; i < 3; i++ {
		p.mustAssign(t)
		p.clock = p.clock.Add(assignPoolMaxAge / 3)
	}
	calls := p.master.callCount()

	p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatal("an upload got an id from a batch drawn assignPoolMaxAge ago")
	}
}

func TestAssignPoolForgetsADeletedCollection(t *testing.T) {
	p := newTestAssignPool(1)
	p.mustAssign(t)
	p.mustAssign(t)
	if len(p.refills) == 0 {
		t.Fatal("no refill started")
	}

	p.deletingCollection("c")() // a delete that is over
	p.runRefills()              // drawn before the collection was dropped
	calls := p.master.callCount()
	p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatal("an upload got an id of a collection dropped since")
	}
}

func TestAssignPoolDoesNotPoolABatchDrawnAcrossADelete(t *testing.T) {
	p := newTestAssignPool(1)
	shape := shapeOf(uploadRequest())
	p.master.onAssign = func() {
		p.deletingCollection("c")()
		// another upload of the collection comes in before the batch is back
		p.mu.Lock()
		p.shapeLocked(shape, p.clock)
		p.mu.Unlock()
	}

	p.mustAssign(t)
	if sp := p.shapes[shape]; sp == nil || len(sp.batches) != 0 {
		t.Fatal("a batch drawn before its collection was dropped was pooled after the drop")
	}
}

// While this filer deletes a collection, its uploads reach the master, which
// refuses them once it fenced the collection, rather than a batch drawn before
// the fence: an upload placed on a volume the delete removes is lost.
func TestAssignPoolLeavesACollectionBeingDeletedToTheMaster(t *testing.T) {
	p := newTestAssignPool(1)
	done := p.deletingCollection("c")
	again := p.deletingCollection("c") // another delete of it, overlapping

	// before the master fenced the collection
	calls := p.master.callCount()
	p.mustAssign(t)
	if got := p.master.call(calls); got.Count > 1 {
		t.Fatalf("drew a batch of %d ids of a collection being deleted", got.Count)
	}
	// once it did
	p.master.mu.Lock()
	p.master.err = errors.New(`collection "c" is being deleted`)
	p.master.mu.Unlock()
	if result, err := p.Assign(context.Background(), nil, uploadRequest(), nil); err == nil {
		t.Fatalf("%s was handed out while the master refused the collection", result.Fid)
	}
	p.master.mu.Lock()
	p.master.err = nil
	p.master.mu.Unlock()

	done()
	calls = p.master.callCount()
	p.mustAssign(t)
	if got := p.master.call(calls); got.Count > 1 {
		t.Fatalf("drew a batch of %d ids while another delete of the collection runs", got.Count)
	}
	again()
	calls = p.master.callCount()
	p.mustAssign(t)
	if got := p.master.call(calls); got.Count <= 1 {
		t.Fatalf("after the deletes, the pool asked the master for %d id at a time", got.Count)
	}
}

func TestAssignPoolDoesNotPoolABatchDrawnAcrossARemoval(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.onAssign = func() {
		// the volume the master is handing out leaves its server meanwhile
		p.volumeLocationChanged(wdclient.Location{Url: volumeUrl(1)}, nil, []uint32{1})
	}

	p.mustAssign(t)
	if sp := p.shapes[shapeOf(uploadRequest())]; sp == nil || len(sp.batches) != 0 {
		t.Fatal("a batch drawn while its volume left its server was pooled")
	}
}

func TestAssignPoolForgetsAVolumeThatLeftItsServer(t *testing.T) {
	p := newTestAssignPool(1)
	vid := uint32(mustParseFid(t, p.mustAssign(t).Fid).VolumeId)

	p.volumeLocationChanged(wdclient.Location{Url: volumeUrl(vid + 1)}, nil, []uint32{vid})
	calls := p.master.callCount()
	p.mustAssign(t)
	if p.master.callCount() != calls {
		t.Fatal("the batch was dropped when its volume left another server")
	}

	p.volumeLocationChanged(wdclient.Location{Url: volumeUrl(vid)}, nil, []uint32{vid})
	p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatal("an upload got an id in a volume gone from the server it writes to")
	}
}

func TestAssignPoolSkipsAVolumeThatBecameReadOnly(t *testing.T) {
	p := newTestAssignPool(1)
	vid := uint32(mustParseFid(t, p.mustAssign(t).Fid).VolumeId)

	p.master.mu.Lock()
	p.master.readOnly[vid] = true
	p.master.mu.Unlock()
	calls := p.master.callCount()
	p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatal("an upload got an id in a volume the master reported read-only")
	}
}

func TestAssignPoolLeavesOtherAssignmentsToTheMaster(t *testing.T) {
	for _, request := range []operation.VolumeAssignRequest{
		{Count: 3, Collection: "c"},
		{Count: 1, Collection: "c", Ttl: "3m"},
		{Count: 1, Collection: "c", ExpectedDataSize: assignPoolBatchBytes},
	} {
		p := newTestAssignPool(1)
		for i := 0; i < 2; i++ {
			r := request
			if _, err := p.Assign(context.Background(), nil, &r, nil); err != nil {
				t.Fatal(err)
			}
		}
		if n := p.master.callCount(); n != 2 || p.master.call(1) != request {
			t.Fatalf("%+v: the master saw %d requests, the last %+v, want each as asked", request, n, p.master.call(n-1))
		}
	}
}

func TestAssignPoolDoesNotPoolTheFallback(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.failPrimary = true
	alternative := &operation.VolumeAssignRequest{Count: 1, Collection: "c"}

	result, err := p.Assign(context.Background(), nil, uploadRequest(), alternative)
	if err != nil {
		t.Fatal(err)
	}
	if result.Count != 1 || len(p.master.fallbacks) != 1 || p.master.fallbacks[0].Count != 1 {
		t.Fatalf("the fallback was asked for %+v and gave %d ids, want one id for this upload", p.master.fallbacks, result.Count)
	}
	if got := p.master.call(0); got.Count != assignPoolMinBatch {
		t.Fatalf("the preferred location was asked for %d ids, want a batch", got.Count)
	}
	p.runRefills()
	if sp := p.shapes[shapeOf(uploadRequest())]; sp != nil && len(sp.batches) != 0 {
		t.Fatal("a batch from the fallback location was pooled")
	}
}

func TestAssignPoolSignsEachIdItHandsOut(t *testing.T) {
	p := newTestAssignPool(1)
	key := security.SigningKey("volume-key")
	p.master.signingKey = key
	p.setGuard(security.NewGuard(nil, string(key), 10, "", 0, "", ""))

	for i := 0; i < 3; i++ {
		result := p.mustAssign(t)
		token, err := security.DecodeJwt(key, result.Auth, &security.SeaweedFileIdClaims{})
		if err != nil {
			t.Fatalf("%s: %v", result.Fid, err)
		}
		if claims := token.Claims.(*security.SeaweedFileIdClaims); claims.Fid != result.Fid {
			t.Fatalf("%s carries a token for %s", result.Fid, claims.Fid)
		}
	}
}

func TestAssignPoolAssignsOneAtATimeWithoutTheMastersKey(t *testing.T) {
	for _, guard := range []*security.Guard{nil, security.NewGuard(nil, "another-key", 10, "", 0, "", "")} {
		p := newTestAssignPool(1)
		p.master.signingKey = security.SigningKey("volume-key")
		if guard != nil {
			p.setGuard(guard)
		}

		first := p.mustAssign(t)
		if _, err := security.DecodeJwt(security.SigningKey("volume-key"), first.Auth, &security.SeaweedFileIdClaims{}); err != nil {
			t.Fatalf("the first id of the batch lost the master's token: %v", err)
		}
		p.mustAssign(t)
		if got := p.master.call(1); p.master.callCount() != 2 || got.Count != 1 {
			t.Fatalf("after a batch it could not sign, the pool asked the master for %d ids, want 1", got.Count)
		}
	}
}

func TestAssignPoolSizesBatchesToTheirTraffic(t *testing.T) {
	p := newTestAssignPool(1)
	// 20 uploads of 1 MiB a second for a few seconds, sized as UploadWithRetry
	// says them
	for i := 0; i < 100; i++ {
		r := uploadRequest()
		r.ExpectedDataSize = 1 << 20
		if _, err := p.Assign(context.Background(), nil, r, nil); err != nil {
			t.Fatal(err)
		}
		p.runRefills()
		p.clock = p.clock.Add(50 * time.Millisecond)
	}
	last := p.master.call(p.master.callCount() - 1)
	if last.Count < 150 || last.Count > 300 {
		t.Fatalf("at 20 uploads a second a batch holds %d ids, want about fifteen seconds of them", last.Count)
	}

	big := newTestAssignPool(8)
	request := uploadRequest()
	request.ExpectedDataSize = 64 << 20
	for i := 0; i < 400; i++ {
		r := *request
		if _, err := big.Assign(context.Background(), nil, &r, nil); err != nil {
			t.Fatal(err)
		}
		big.runRefills()
		big.clock = big.clock.Add(10 * time.Millisecond)
	}
	if last := big.master.call(big.master.callCount() - 1); last.Count*request.ExpectedDataSize > assignPoolBatchBytes {
		t.Fatalf("a batch of %d uploads of 64 MiB holds more than %d bytes", last.Count, assignPoolBatchBytes)
	}
}

// A batch sized for small uploads must not take large ones past its bytes:
// whatever the uploads say, a volume gets at most assignPoolBatchBytes from a
// batch.
func TestAssignPoolBoundsTheBytesOfABatch(t *testing.T) {
	p := newTestAssignPool(1024)
	perVolume := map[needle.VolumeId]uint64{}
	upload := func(size uint64) {
		r := uploadRequest()
		r.ExpectedDataSize = size
		result, err := p.Assign(context.Background(), nil, r, nil)
		if err != nil {
			t.Fatal(err)
		}
		perVolume[mustParseFid(t, result.Fid).VolumeId] += size
		p.runRefills()
		p.clock = p.clock.Add(10 * time.Millisecond)
	}
	for i := 0; i < 300; i++ {
		upload(1 << 20)
	}
	for i := 0; i < 64; i++ {
		upload(128 << 20)
	}
	for vid, bytes := range perVolume {
		if bytes > assignPoolBatchBytes {
			t.Fatalf("volume %d got %d bytes from one batch, more than %d", vid, bytes, assignPoolBatchBytes)
		}
	}
}

func TestAssignPoolKeepsBatchesSmallForSmallVolumes(t *testing.T) {
	p := newTestAssignPool(8)
	p.setVolumeSizeLimit(512 << 20)
	request := uploadRequest()
	request.ExpectedDataSize = 1 << 20
	for i := 0; i < 400; i++ {
		r := *request
		if _, err := p.Assign(context.Background(), nil, &r, nil); err != nil {
			t.Fatal(err)
		}
		p.runRefills()
		p.clock = p.clock.Add(10 * time.Millisecond)
	}
	if last := p.master.call(p.master.callCount() - 1); last.Count*request.ExpectedDataSize > 64<<20 {
		t.Fatalf("with 512 MiB volumes a batch holds %d uploads of 1 MiB, want at most an eighth of a volume", last.Count)
	}

	big := *request
	big.ExpectedDataSize = 16 << 20
	calls := p.master.callCount()
	r := big
	if _, err := p.Assign(context.Background(), nil, &r, nil); err != nil {
		t.Fatal(err)
	}
	if p.master.callCount() != calls+1 || p.master.call(calls) != big {
		t.Fatal("an upload of 16 MiB was pooled with 512 MiB volumes, where a batch of the smallest size cannot hold it")
	}

	// an upload that does not say its size is taken as assignPoolChunkSize
	tiny := newTestAssignPool(8)
	tiny.setVolumeSizeLimit(64 << 20)
	unsized := *uploadRequest()
	for i := 0; i < 2; i++ {
		r := unsized
		if _, err := tiny.Assign(context.Background(), nil, &r, nil); err != nil {
			t.Fatal(err)
		}
	}
	if tiny.master.callCount() != 2 || tiny.master.call(1) != unsized {
		t.Fatal("an upload of unknown size was pooled with 64 MiB volumes, where a batch of the smallest size cannot hold one of the size assumed")
	}
}

func TestAssignPoolHandsOutEachIdOnce(t *testing.T) {
	m := &fakeAssignMaster{volumes: 8, nextKey: 0x100}
	p := newAssignPool(m.assign, m.locations)

	var mu sync.Mutex
	handed := map[string]bool{}
	var wg sync.WaitGroup
	for w := 0; w < 16; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				result, err := p.Assign(context.Background(), nil, uploadRequest(), nil)
				if err != nil {
					t.Error(err)
					return
				}
				mu.Lock()
				if handed[result.Fid] {
					t.Errorf("%s handed out twice", result.Fid)
				}
				handed[result.Fid] = true
				mu.Unlock()
			}
		}()
	}
	wg.Wait()
}

// A batch drawn for small uploads holds only the bytes the master counted for
// it, so it does not take large uploads the master never saw coming.
func TestAssignPoolSpendsOnlyTheBytesTheMasterCounted(t *testing.T) {
	p := newTestAssignPool(1)
	small := uploadRequest()
	small.ExpectedDataSize = 1 << 20
	if _, err := p.Assign(context.Background(), nil, small, nil); err != nil {
		t.Fatal(err)
	}
	drawn := p.master.call(0)
	if drawn.ExpectedDataSize != small.ExpectedDataSize {
		t.Fatalf("the batch told the master uploads of %d bytes, want %d", drawn.ExpectedDataSize, small.ExpectedDataSize)
	}
	counted := drawn.Count * drawn.ExpectedDataSize
	spent := small.ExpectedDataSize
	for i := 0; i < 4; i++ {
		large := uploadRequest()
		large.ExpectedDataSize = 3 << 20
		result, err := p.Assign(context.Background(), nil, large, nil)
		if err != nil {
			t.Fatal(err)
		}
		if mustParseFid(t, result.Fid).VolumeId == 1 && p.master.callCount() == 1 {
			spent += large.ExpectedDataSize
		}
	}
	if spent > counted {
		t.Fatalf("the first batch took %d bytes of uploads, but the master counted %d for it", spent, counted)
	}
}

// Small uploads of a kind that also takes large ones draw batches of their
// own, so the master counts their ids as pending by their own size.
func TestAssignPoolDrawsBatchesForEachUploadSize(t *testing.T) {
	p := newTestAssignPool(1)
	large := uploadRequest()
	large.ExpectedDataSize = 4 << 20
	if _, err := p.Assign(context.Background(), nil, large, nil); err != nil {
		t.Fatal(err)
	}
	small := uploadRequest()
	small.ExpectedDataSize = 4 << 10
	if _, err := p.Assign(context.Background(), nil, small, nil); err != nil {
		t.Fatal(err)
	}
	if p.master.callCount() != 2 {
		t.Fatalf("%d draws for an upload of 4 MiB and one of 4 KiB, want 2", p.master.callCount())
	}
	if drawn := p.master.call(1); drawn.ExpectedDataSize != small.ExpectedDataSize {
		t.Fatalf("the batch for uploads of %d bytes told the master %d bytes each", small.ExpectedDataSize, drawn.ExpectedDataSize)
	}
}

// Batches too small for the current uploads must not hide a later one that
// can take them, nor count toward the uploads the kind can still take.
func TestAssignPoolFindsTheBatchThatFitsTheUpload(t *testing.T) {
	p := newTestAssignPool(8)
	small := uploadRequest()
	small.ExpectedDataSize = 1 << 20
	for i := 0; i < assignPoolVolumes; i++ {
		r := *small
		if _, err := p.Assign(context.Background(), nil, &r, nil); err != nil {
			t.Fatal(err)
		}
		p.runRefills()
	}
	sp := p.shapes[shapeOf(small)]
	if len(sp.batches) < assignPoolVolumes {
		t.Fatalf("%d batches of small uploads, want %d", len(sp.batches), assignPoolVolumes)
	}
	for _, b := range sp.batches {
		b.bytesLeft = 2 << 20
	}

	large := uploadRequest()
	large.ExpectedDataSize = 3 << 20
	r := *large
	if _, err := p.Assign(context.Background(), nil, &r, nil); err != nil {
		t.Fatal(err)
	}
	if size, batches := sp.batchSize(p.batchBytes()); sp.remaining() >= size*batches/2 {
		t.Fatalf("the batches can take %d more uploads of 3 MiB by their ids, but their bytes take fewer", sp.remaining())
	}
	calls := p.master.callCount()
	r = *large
	if _, err := p.Assign(context.Background(), nil, &r, nil); err != nil {
		t.Fatal(err)
	}
	if p.master.callCount() != calls {
		t.Fatalf("a batch drawn for 3 MiB uploads was not used for the next one: the master was asked again")
	}
}

// Uploads that miss together draw one batch between them, not one each.
func TestAssignPoolDrawsOneBatchForABurst(t *testing.T) {
	p := newTestAssignPool(8)
	release := make(chan struct{})
	entered := make(chan struct{})
	p.master.onAssign = func() {
		close(entered)
		p.master.mu.Unlock()
		<-release
		p.master.mu.Lock()
	}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		p.mustAssign(t)
	}()
	<-entered
	const burst = 8
	results := make(chan error, burst)
	for i := 0; i < burst; i++ {
		go func() {
			_, err := p.Assign(context.Background(), nil, uploadRequest(), nil)
			results <- err
		}()
	}
	for i := 0; i < burst; i++ {
		if err := <-results; err != nil {
			t.Fatal(err)
		}
	}
	close(release)
	wg.Wait()

	batches := 0
	for i := 0; i < p.master.callCount(); i++ {
		if p.master.call(i).Count > 1 {
			batches++
		}
	}
	if batches != 1 {
		t.Fatalf("%d uploads missing together drew %d batches, want 1", burst+1, batches)
	}
}

// An upload whose master call fails takes an id from a batch another upload
// drew meanwhile.
func TestAssignPoolUsesABatchThatCameInWhileTheMasterFailed(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.err = errors.New("master is warming up")
	shape := shapeOf(uploadRequest())
	fid := needle.NewFileId(7, 0x500, 0x01020304)
	p.master.onAssign = func() {
		p.mu.Lock()
		defer p.mu.Unlock()
		sp := p.shapes[shape]
		sp.batches = append(sp.batches, &assignBatch{
			first:     *fid,
			count:     assignPoolMinBatch,
			result:    operation.AssignResult{Url: volumeUrl(7)},
			drawnAt:   p.clock,
			bytesLeft: assignPoolBatchBytes,
		})
	}
	result := p.mustAssign(t)
	if got := mustParseFid(t, result.Fid); got.VolumeId != 7 || got.Key != fid.Key {
		t.Fatalf("got %s, want the first id of the batch that came in", result.Fid)
	}
}

// While the master fails, an upload of a size class with no batch takes an id
// from another class of its kind that has the bytes for it.
func TestAssignPoolLendsAnotherSizeClassWhileTheMasterFails(t *testing.T) {
	p := newTestAssignPool(1)
	large := uploadRequest()
	large.ExpectedDataSize = 4 << 20
	if _, err := p.Assign(context.Background(), nil, large, nil); err != nil {
		t.Fatal(err)
	}
	p.master.err = errors.New("master is warming up")
	lender := p.shapes[shapeOf(large)].batches[0]
	wantKey, bytesLeft := uint64(lender.first.Key)+lender.used, lender.bytesLeft
	small := uploadRequest()
	small.ExpectedDataSize = 4 << 10
	result, err := p.Assign(context.Background(), nil, small, nil)
	if err != nil {
		t.Fatalf("an upload of 4 KiB failed with the master although a batch for 4 MiB uploads was pooled: %v", err)
	}
	if got := mustParseFid(t, result.Fid); got.VolumeId != lender.first.VolumeId || uint64(got.Key) != wantKey {
		t.Fatalf("got %s, want the next id %x of the batch of the 4 MiB uploads on volume %d", result.Fid, wantKey, lender.first.VolumeId)
	}
	if lender.bytesLeft != bytesLeft-small.ExpectedDataSize {
		t.Fatalf("the lending batch has %d bytes left, want %d", lender.bytesLeft, bytesLeft-small.ExpectedDataSize)
	}
}

// The sweep keeps a size class while it lends to another one, even when its
// own uploads stopped before its batch was drawn.
func TestAssignPoolKeepsALenderWhileItLends(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.onAssign = func() { p.clock = p.clock.Add(30 * time.Second) }
	large := uploadRequest()
	large.ExpectedDataSize = 4 << 20
	if _, err := p.Assign(context.Background(), nil, large, nil); err != nil {
		t.Fatal(err)
	}
	p.master.err = errors.New("master is warming up")
	small := uploadRequest()
	small.ExpectedDataSize = 4 << 10
	for _, at := range []time.Duration{110 * time.Second, 130 * time.Second} {
		p.clock = time.Unix(1_700_000_000, 0).Add(at)
		if _, err := p.Assign(context.Background(), nil, small, nil); err != nil {
			t.Fatalf("an upload of 4 KiB %v after the 4 MiB one, while its batch is still usable: %v", at, err)
		}
	}
}

// An upload another size class can lend to does not wait out the retries of a
// master that does not answer, and waits on the master after all when the
// lender ran out meanwhile.
func TestAssignPoolLendsBeforeTheMasterRetriesRunOut(t *testing.T) {
	p := newTestAssignPool(1)
	large := uploadRequest()
	large.ExpectedDataSize = 4 << 20
	if _, err := p.Assign(context.Background(), nil, large, nil); err != nil {
		t.Fatal(err)
	}
	lender := p.shapes[shapeOf(large)].batches[0]
	answer := p.assign
	var drain bool
	var waited int
	p.assign = func(ctx context.Context, grpcDialOption grpc.DialOption, requests ...*operation.VolumeAssignRequest) (*operation.AssignResult, error) {
		if _, bounded := ctx.Deadline(); bounded {
			if drain {
				lender.bytesLeft = 0
			}
			<-ctx.Done()
			return &operation.AssignResult{}, ctx.Err()
		}
		waited++
		return answer(ctx, grpcDialOption, requests...)
	}
	small := uploadRequest()
	small.ExpectedDataSize = 4 << 10
	started := time.Now()
	result, err := p.Assign(context.Background(), nil, small, nil)
	if err != nil {
		t.Fatal(err)
	}
	if elapsed := time.Since(started); elapsed > 10*assignPoolLendAfter {
		t.Fatalf("the upload waited %v on the master before it was lent an id", elapsed)
	}
	if got := mustParseFid(t, result.Fid); got.VolumeId != lender.first.VolumeId || waited != 0 {
		t.Fatalf("got %s after %d waits on the master, want an id lent from volume %d", result.Fid, waited, lender.first.VolumeId)
	}

	drain = true
	if _, err := p.Assign(context.Background(), nil, small, nil); err != nil {
		t.Fatalf("the lender ran out while the upload waited, and then: %v", err)
	}
	if waited != 1 {
		t.Fatalf("%d waits on the master once nothing was left to lend, want 1", waited)
	}
}

// A reload of the signing key retires the batches drawn under the old one and
// lets a filer that now has the master's key draw batches again.
func TestAssignPoolFollowsASigningKeyReload(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.signingKey = security.SigningKey("volume-key")
	guard := security.NewGuard(nil, "volume-key", 10, "", 0, "", "")
	p.setGuard(guard)
	p.mustAssign(t)

	guard.UpdateSigningKeys("", 0, "", 0, "", "")
	calls := p.master.callCount()
	result := p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatalf("%s came from a batch drawn under a signing key the filer no longer has", result.Fid)
	}

	q := newTestAssignPool(1)
	q.master.signingKey = security.SigningKey("volume-key")
	other := security.NewGuard(nil, "another-key", 10, "", 0, "", "")
	q.setGuard(other)
	q.mustAssign(t)
	other.UpdateSigningKeys("volume-key", 10, "", 0, "", "")
	q.mustAssign(t)
	if got := q.master.call(q.master.callCount() - 1); got.Count <= 1 {
		t.Fatalf("after a reload gave the filer the master's key, it still asked for %d id at a time", got.Count)
	}
}

// A reload that removes the signing key while an id is handed out, after the
// pool compared the batch's key with the filer's, leaves the id a token the
// volume servers still take: it is signed with the key just compared.
func TestAssignPoolSignsWithTheCheckedKeyWhenAReloadOverlaps(t *testing.T) {
	p := newTestAssignPool(1)
	key := security.SigningKey("volume-key")
	p.master.signingKey = key
	guard := security.NewGuard(nil, string(key), 10, "", 0, "", "")
	p.setGuard(guard)
	p.mustAssign(t)

	// usableLocked compares the keys before it asks where the volume is: the
	// reload runs there, on a goroutine of its own as a SIGHUP reload does, and
	// is over before the id is handed out
	reloaded := false
	locations := p.locations
	p.locations = func(vid uint32) ([]wdclient.Location, bool) {
		if !reloaded {
			reloaded = true
			done := make(chan struct{})
			go func() {
				defer close(done)
				guard.UpdateSigningKeys("", 10, "", 0, "", "")
			}()
			<-done
		}
		return locations(vid)
	}
	calls := p.master.callCount()
	result := p.mustAssign(t)
	if !reloaded || p.master.callCount() != calls {
		t.Fatalf("%s did not come from the batch while the reload ran", result.Fid)
	}
	token, err := security.DecodeJwt(key, result.Auth, &security.SeaweedFileIdClaims{})
	if err != nil {
		t.Fatalf("%s: token %q: %v", result.Fid, result.Auth, err)
	}
	if claims := token.Claims.(*security.SeaweedFileIdClaims); claims.Fid != result.Fid {
		t.Fatalf("%s carries a token for %s", result.Fid, claims.Fid)
	}
}

// A volume the master lists only on another server moved, even when its
// removal from the old one was missed while the master link was down.
func TestAssignPoolForgetsAVolumeListedElsewhere(t *testing.T) {
	p := newTestAssignPool(1)
	first := mustParseFid(t, p.mustAssign(t).Fid)
	p.master.mu.Lock()
	p.master.movedTo = map[uint32]string{uint32(first.VolumeId): "127.0.0.1:9999"}
	p.master.mu.Unlock()
	calls := p.master.callCount()
	p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatal("an id came from a batch whose volume the master lists only on another server")
	}
}

func TestAssignPoolForgetsAVolumeListedWithoutItsPrimary(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.replica = "127.0.0.1:9999"
	first := mustParseFid(t, p.mustAssign(t).Fid)
	p.master.mu.Lock()
	p.master.movedTo = map[uint32]string{uint32(first.VolumeId): p.master.replica}
	p.master.mu.Unlock()
	calls := p.master.callCount()
	p.mustAssign(t)
	if p.master.callCount() == calls {
		t.Fatal("an id came from a batch whose primary the master no longer lists")
	}
}

func steadyUpload() *operation.VolumeAssignRequest {
	r := uploadRequest()
	r.ExpectedDataSize = 1 << 20
	return r
}

// steadyUploads runs an upload of 1 MiB every interval for the duration, and
// tells the volumes of those in the last second.
func (t *testAssignPool) steadyUploads(tb testing.TB, interval, duration time.Duration) map[needle.VolumeId]int {
	tb.Helper()
	end := t.clock.Add(duration)
	lastSecond := map[needle.VolumeId]int{}
	for t.clock.Before(end) {
		result, err := t.Assign(context.Background(), nil, steadyUpload(), nil)
		if err != nil {
			tb.Fatal(err)
		}
		if end.Sub(t.clock) <= time.Second {
			lastSecond[mustParseFid(tb, result.Fid).VolumeId]++
		}
		t.runRefills()
		t.clock = t.clock.Add(interval)
	}
	return lastSecond
}

func TestAssignPoolSpreadsABusyKindOverItsVolumes(t *testing.T) {
	p := newTestAssignPool(40)
	p.master.random = rand.New(rand.NewPCG(1, 2))
	volumes := p.steadyUploads(t, 10*time.Millisecond, 20*time.Second)
	if len(volumes) < 4*assignPoolVolumes {
		t.Fatalf("a second of 100 uploads with 40 writable volumes went to %d volumes, want many more than %d", len(volumes), assignPoolVolumes)
	}
	// more batches, not more pooled: about assignPoolVolumes batches of
	// assignPoolBatchTime of uploads
	pooled := p.shapes[shapeOf(steadyUpload())].remaining()
	if most := uint64(100 * assignPoolVolumes * assignPoolBatchTime.Seconds()); pooled > most {
		t.Fatalf("%d ids pooled at 100 uploads a second, want at most %d", pooled, most)
	}
}

func TestAssignPoolKeepsFewBatchesForFewVolumes(t *testing.T) {
	p := newTestAssignPool(2)
	p.steadyUploads(t, 10*time.Millisecond, 20*time.Second)
	if n := len(p.shapes[shapeOf(steadyUpload())].batches); n > assignPoolVolumes+1 {
		t.Fatalf("a busy kind with 2 writable volumes keeps %d batches, want about %d", n, assignPoolVolumes)
	}

	quiet := newTestAssignPool(40)
	quiet.steadyUploads(t, 5*time.Second, time.Minute)
	if n := len(quiet.shapes[shapeOf(steadyUpload())].batches); n > assignPoolVolumes {
		t.Fatalf("a kind with an upload every 5 seconds keeps %d batches, want %d at most", n, assignPoolVolumes)
	}
}

func (t *testAssignPool) pooledVolumes() map[needle.VolumeId]bool {
	volumes := make(map[needle.VolumeId]bool)
	if sp := t.shapes[shapeOf(uploadRequest())]; sp != nil {
		for _, b := range sp.batches {
			volumes[b.first.VolumeId] = true
		}
	}
	return volumes
}

// A volume the master stops writing to, for maintenance, a vacuum or being
// full, loses its batches with the push that says so, and the uploads go to
// the batches the master draws elsewhere.
func TestAssignPoolForgetsAVolumeTheMasterStoppedWritingTo(t *testing.T) {
	p := newTestAssignPool(4)
	for i := 0; i < 8; i++ {
		p.mustAssign(t)
		p.runRefills()
	}
	if pooled := p.pooledVolumes(); !pooled[1] {
		t.Fatalf("no batch on volume 1 to drop: %v", pooled)
	}

	p.volumeWritableChanged(wdclient.Location{Url: volumeUrl(1)}, nil, []uint32{1})
	if pooled := p.pooledVolumes(); !pooled[1] {
		t.Fatal("a volume the master resumed writing to lost its batches")
	}

	p.master.mu.Lock()
	p.master.unwritable[1] = true
	p.master.mu.Unlock()
	p.volumeWritableChanged(wdclient.Location{Url: volumeUrl(1)}, []uint32{1}, nil)
	if pooled := p.pooledVolumes(); pooled[1] {
		t.Fatalf("batches on a volume the master stopped writing to were kept: %v", pooled)
	}
	calls := p.master.callCount()
	for i := 0; i < 200; i++ {
		if vid := mustParseFid(t, p.mustAssign(t).Fid).VolumeId; vid == 1 {
			t.Fatalf("upload %d got an id in a volume the master stopped writing to", i)
		}
		p.runRefills()
	}
	if p.master.callCount() == calls {
		t.Fatal("the pool drew no batch to replace the dropped ones")
	}
}

func TestAssignPoolDoesNotPoolABatchDrawnAcrossAnUnwritableVolume(t *testing.T) {
	p := newTestAssignPool(1)
	p.master.onAssign = func() {
		p.volumeWritableChanged(wdclient.Location{Url: volumeUrl(1)}, []uint32{1}, nil)
	}

	p.mustAssign(t)
	if pooled := p.pooledVolumes(); len(pooled) != 0 {
		t.Fatal("a batch drawn while its volume stopped taking writes was pooled")
	}
}
