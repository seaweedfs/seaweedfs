package s3tables

import (
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeChannel is a channel as the handshake sees it.
type fakeChannel struct {
	epoch    uint64
	open     bool
	deleting bool
	head     uint64
	closes   int
	opens    int
}

// fakeChannels keeps channels by table lock name.
type fakeChannels struct {
	mu        sync.Mutex
	channels  map[string]*fakeChannel
	discarded []string
}

var testChannels = &fakeChannels{channels: map[string]*fakeChannel{}}

func init() { RegisterIngestChannels(testChannels) }

func (f *fakeChannels) channel(table *filer_pb.Entry) (*fakeChannel, string, error) {
	state, err := ingestStateOf(table)
	if err != nil {
		return nil, "", err
	}
	ch := f.channels[state.LockName()]
	if ch == nil {
		ch = &fakeChannel{open: true}
		f.channels[state.LockName()] = ch
	}
	return ch, state.LockName(), nil
}

func (f *fakeChannels) Close(_ context.Context, _ filer_pb.SeaweedFilerClient, _ string, table *filer_pb.Entry, epoch uint64, deleting bool) (uint64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch, _, err := f.channel(table)
	if err != nil {
		return 0, err
	}
	if ch.epoch > epoch || ch.epoch == epoch && ch.open {
		return 0, ErrFenceLost
	}
	ch.epoch, ch.open, ch.deleting = epoch, false, deleting
	ch.closes++
	return ch.head, nil
}

func (f *fakeChannels) Open(_ context.Context, _ filer_pb.SeaweedFilerClient, table *filer_pb.Entry, epoch uint64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch, _, err := f.channel(table)
	if err != nil {
		return err
	}
	if ch.epoch > epoch || ch.epoch == epoch && ch.open {
		return nil
	}
	ch.epoch, ch.open, ch.deleting = epoch, true, false
	ch.opens++
	return nil
}

func (f *fakeChannels) Discard(_ context.Context, _ filer_pb.SeaweedFilerClient, table *filer_pb.Entry) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	_, name, err := f.channel(table)
	if err != nil {
		return err
	}
	delete(f.channels, name)
	f.discarded = append(f.discarded, name)
	return nil
}

func (f *fakeChannels) get(lockName string) fakeChannel {
	f.mu.Lock()
	defer f.mu.Unlock()
	if ch := f.channels[lockName]; ch != nil {
		return *ch
	}
	return fakeChannel{}
}

func (f *fakeChannels) setHead(lockName string, head uint64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ch := f.channels[lockName]
	if ch == nil {
		ch = &fakeChannel{open: true}
		f.channels[lockName] = ch
	}
	ch.head = head
}

func (f *fakeChannels) wasDiscarded(lockName string) bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	for _, name := range f.discarded {
		if name == lockName {
			return true
		}
	}
	return false
}

func ingestOf(t *testing.T, fs *s3tablestest.MemFiler, name string) IngestState {
	t.Helper()
	entry := fs.Get(GetNamespacePath(renameTestBucket, "ns"), name)
	require.NotNil(t, entry, "table %s", name)
	state, err := ingestStateOf(entry)
	require.NoError(t, err)
	return state
}

// commitRows advances the table's watermark through sequence, as the
// row-ingest worker's commit does.
func commitRows(t *testing.T, fs *s3tablestest.MemFiler, tablePath string, sequence uint64) {
	t.Helper()
	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		state, err := ingestStateOf(entry)
		if err != nil {
			return err
		}
		state.Watermark = Watermark{Sequence: sequence, Rows: sequence, Bytes: sequence}
		return setIngestState(entry, state)
	}))
}

func withDrainWait(t *testing.T, d time.Duration) {
	t.Helper()
	saved := IngestDrainWait
	IngestDrainWait = d
	t.Cleanup(func() { IngestDrainWait = saved })
}

// Every step of the handshake: open(0) to closing(1) with the channel
// closed, the change published with releasing(1), then the channel and the
// catalog open at 1. The next attempt takes epoch 2.
func TestFenceTransitions(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	ctx := context.Background()

	hold, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.NoError(t, err)
	state := ingestOf(t, fs, "t")
	assert.Equal(t, FenceClosing, state.Fence.State)
	assert.Equal(t, uint64(1), state.Fence.Epoch)
	assert.Equal(t, "alice", state.Fence.Requester)
	assert.Positive(t, state.Fence.DeadlineNs)
	ch := testChannels.get(lockName)
	assert.False(t, ch.open)
	assert.Equal(t, uint64(1), ch.epoch)

	require.NoError(t, MutateCatalogEntry(ctx, fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		return hold.Publish(entry.Extended)
	}))
	assert.Equal(t, Fence{State: FenceReleasing, Epoch: 1, Requester: "alice", DeadlineNs: state.Fence.DeadlineNs, Token: state.Fence.Token}, ingestOf(t, fs, "t").Fence)
	assert.False(t, testChannels.get(lockName).open, "the channel stays closed until the release")

	require.NoError(t, ReleaseFence(ctx, fs.Client, tablePath, hold.State))
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, ingestOf(t, fs, "t").Fence)
	ch = testChannels.get(lockName)
	assert.True(t, ch.open)
	assert.Equal(t, uint64(1), ch.epoch)

	// a retried release acknowledges the open epoch and changes nothing
	require.NoError(t, ReleaseFence(ctx, fs.Client, tablePath, hold.State))
	assert.Equal(t, 1, testChannels.get(lockName).opens)

	hold, err = CloseFence(ctx, fs.Client, tablePath, IngestState{}, "bob", false, time.Second)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), hold.State.Fence.Epoch)
	require.NoError(t, ReleaseFence(ctx, fs.Client, tablePath, hold.State))
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 2}, ingestOf(t, fs, "t").Fence)
}

// A table without ingestion enabled takes no fence.
func TestFenceNeedsAnEnabledTable(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, false)
	_, err := CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	assert.ErrorIs(t, err, ErrIngestNotEnabled)
	assert.Equal(t, Fence{State: FenceOpen}, ingestOf(t, fs, "t").Fence)
}

// Closing waits for the worker to commit the rows admitted before it.
func TestFenceWaitsForTheRowsAdmittedBeforeIt(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	testChannels.setHead(lockName, 3)
	go func() {
		time.Sleep(300 * time.Millisecond)
		commitRows(t, fs, tablePath, 3)
	}()
	hold, err := CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", false, 10*time.Second)
	require.NoError(t, err)
	assert.Equal(t, uint64(3), hold.Head)
	assert.True(t, hold.Drained(hold.State))
	require.NoError(t, ReleaseFence(context.Background(), fs.Client, tablePath, hold.State))
}

// Rows still pending after the wait refuse the change and reopen admission.
func TestFenceRefusesWithRowsPending(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	testChannels.setHead(lockName, 2)
	_, err := CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", false, 300*time.Millisecond)
	require.ErrorIs(t, err, ErrRowsPending)
	assert.ErrorIs(t, err, ErrConcurrentUpdate, "a conflict the caller retries")
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, ingestOf(t, fs, "t").Fence)
	assert.True(t, testChannels.get(lockName).open)

	// a delete does not wait
	hold, err := CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", true, 0)
	require.NoError(t, err)
	assert.True(t, testChannels.get(lockName).deleting)
	require.NoError(t, ReleaseFence(context.Background(), fs.Client, tablePath, hold.State))
	assert.False(t, testChannels.get(lockName).deleting)
}

// A fence another change holds turns a change away until its deadline; past
// it, the fence is aborted and taken at the next epoch. The delayed holder
// can then neither publish nor release the new attempt's fence.
func TestFenceExpiryRecovery(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	ctx := context.Background()
	a, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.NoError(t, err)

	_, err = CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.ErrorIs(t, err, ErrFenceBusy)
	assert.Equal(t, uint64(1), ingestOf(t, fs, "t").Fence.Epoch)

	saved := fenceNow
	fenceNow = func() time.Time { return saved().Add(time.Hour) }
	defer func() { fenceNow = saved }()
	b, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), b.State.Fence.Epoch)
	ch := testChannels.get(lockName)
	assert.False(t, ch.open)
	assert.Equal(t, uint64(2), ch.epoch)

	err = MutateCatalogEntry(ctx, fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		return a.Publish(entry.Extended)
	})
	assert.ErrorIs(t, err, ErrFenceLost)
	require.NoError(t, ReleaseFence(ctx, fs.Client, tablePath, a.State))
	assert.Equal(t, FenceClosing, ingestOf(t, fs, "t").Fence.State, "A's late release leaves B's fence")
	assert.False(t, testChannels.get(lockName).open)
	_, err = testChannels.Close(ctx, fs.Client, "", fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"), 1, false)
	assert.ErrorIs(t, err, ErrFenceLost, "A's delayed close cannot act on epoch 2")

	require.NoError(t, ReleaseFence(ctx, fs.Client, tablePath, b.State))
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 2}, ingestOf(t, fs, "t").Fence)
}

// A holder that died after publishing leaves releasing(E); recovery reopens
// the channel and the catalog at once.
func TestFenceRecoversAReleasingFence(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	ctx := context.Background()
	hold, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.NoError(t, err)
	require.NoError(t, MutateCatalogEntry(ctx, fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		return hold.Publish(entry.Extended)
	}))
	open, err := RecoverFence(ctx, fs.Client, tablePath)
	require.NoError(t, err)
	assert.True(t, open)
	assert.True(t, testChannels.get(lockName).open)
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, ingestOf(t, fs, "t").Fence)
}

// A change authorized on one table takes no fence on a table that replaced
// it at the same name.
func TestFenceRefusesAReplacedTable(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	authorized := ingestOf(t, fs, "t")
	replacement := markTable(t, fs, true)

	_, err := CloseFence(context.Background(), fs.Client, tablePath, authorized, "alice", false, time.Second)
	require.ErrorIs(t, err, ErrConcurrentUpdate)
	assert.Equal(t, Fence{State: FenceOpen}, ingestOf(t, fs, "t").Fence)
	assert.Zero(t, testChannels.get(replacement).closes)
}

// A table replaced at the path between the fence write and the channel
// close keeps its own channel open.
func TestFenceClosesOnlyTheChannelOfItsIncarnation(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	var replacement string
	fs.OnLookup = func(dir, name string) {
		if replacement != "" || name != "t" {
			return
		}
		if state, err := ingestStateOf(fs.Get(dir, name)); err == nil && state.Fence.State == FenceClosing {
			replacement = markTable(t, fs, true)
		}
	}
	t.Cleanup(func() { fs.OnLookup = nil })

	_, err := CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.ErrorIs(t, err, ErrFenceLost)
	require.NotEmpty(t, replacement)
	require.NotEqual(t, lockName, replacement)
	assert.Zero(t, testChannels.get(replacement).closes)
	assert.Equal(t, Fence{State: FenceOpen}, ingestOf(t, fs, "t").Fence)
}

func fencedUpdateRequest(t *testing.T, fs *s3tablestest.MemFiler, location string) *UpdateTableRequest {
	t.Helper()
	var meta tableMetadataInternal
	require.NoError(t, json.Unmarshal(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyMetadata], &meta))
	return &UpdateTableRequest{
		TableBucketARN:   mustBucketARN(t),
		Namespace:        []string{"ns"},
		Name:             "t",
		VersionToken:     meta.VersionToken,
		MetadataLocation: location,
		MetadataVersion:  4,
	}
}

func runUpdateTable(m *Manager, fs *s3tablestest.MemFiler, req *UpdateTableRequest) error {
	return m.Execute(assignedCtx(), NewManagerClient(fs.Client), "UpdateTable", req, nil, "")
}

const v4Location = "s3://" + renameTestBucket + "/ns/t/metadata/v4.metadata.json"

// UpdateTable on an enabled table runs the handshake: the commit lands with
// the fence releasing, and the channel reopens at the new epoch.
func TestUpdateTableRunsTheHandshake(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	tablePath := GetTablePath(renameTestBucket, "ns", "t")
	testChannels.setHead(lockName, 2)
	go func() {
		time.Sleep(200 * time.Millisecond)
		commitRows(t, fs, tablePath, 2)
	}()
	var mu sync.Mutex
	var published *Fence
	fs.AfterCreate(func(req *filer_pb.CreateEntryRequest, _ *filer_pb.CreateEntryResponse) error {
		var written tableMetadataInternal
		if req.Entry.Name != "t" || json.Unmarshal(req.Entry.Extended[ExtendedKeyMetadata], &written) != nil || written.MetadataLocation != v4Location {
			return nil
		}
		mu.Lock()
		defer mu.Unlock()
		if state, err := ingestStateOf(req.Entry); published == nil && err == nil {
			published = &state.Fence
		}
		return nil
	})
	t.Cleanup(func() { fs.AfterCreate(nil) })

	require.NoError(t, runUpdateTable(m, fs, fencedUpdateRequest(t, fs, v4Location)))
	mu.Lock()
	require.NotNil(t, published, "the metadata write was seen")
	assert.Equal(t, FenceReleasing, published.State, "the metadata write publishes the fence")
	assert.Equal(t, uint64(1), published.Epoch)
	mu.Unlock()
	var meta tableMetadataInternal
	require.NoError(t, json.Unmarshal(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyMetadata], &meta))
	assert.Equal(t, v4Location, meta.MetadataLocation)
	state := ingestOf(t, fs, "t")
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, state.Fence)
	assert.Equal(t, uint64(2), state.Watermark.Sequence, "the rows admitted before landed first")
	ch := testChannels.get(lockName)
	assert.True(t, ch.open)
	assert.Equal(t, 1, ch.closes)
	assert.Equal(t, 1, ch.opens)
}

// With rows pending past the wait, UpdateTable is a conflict, applies
// nothing and reopens admission.
func TestUpdateTableWithRowsPending(t *testing.T) {
	withDrainWait(t, 200*time.Millisecond)
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	testChannels.setHead(lockName, 5)
	before := fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyMetadata]

	err := runUpdateTable(m, fs, fencedUpdateRequest(t, fs, v4Location))
	var tableErr *S3TablesError
	require.True(t, errors.As(err, &tableErr), "%v", err)
	assert.Equal(t, ErrCodeConflict, tableErr.Type)
	assert.Contains(t, tableErr.Message, "not committed")
	assert.Equal(t, before, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[ExtendedKeyMetadata])
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, ingestOf(t, fs, "t").Fence)
	assert.True(t, testChannels.get(lockName).open)
}

// An unauthorized UpdateTable takes no fence: the gate comes after the
// authorization.
func TestUpdateTableRefusedTakesNoFence(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	m.SetTrusted(false)
	m.SetDefaultAllow(false)
	got := runUnauthorizedRequest(t, m, fs, "UpdateTable", fencedUpdateRequest(t, fs, v4Location))
	assert.Equal(t, http.StatusNotFound, got.status)
	assert.Equal(t, Fence{State: FenceOpen}, ingestOf(t, fs, "t").Fence)
	assert.Zero(t, testChannels.get(lockName).closes)
}

// Delete closes the channel as deleting without waiting for pending rows,
// and discards it once the record is gone; the name's next table is a new
// incarnation with a lock of its own.
func TestDeleteDiscardsTheChannel(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	testChannels.setHead(lockName, 7)
	require.NoError(t, runDeleteTable(t, m, fs, "ns", "t"))
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"))
	assert.True(t, testChannels.wasDiscarded(lockName))

	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t"))
	recreated := ingestOf(t, fs, "t")
	assert.NotEqual(t, lockName, recreated.LockName())
	assert.Empty(t, TableLockName(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t")), "a new table starts without ingestion")
}

// A rename keeps the table's lock and channel: the fence moves with the
// record and reopens at the new name.
func TestRenameKeepsTheChannel(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	require.NoError(t, runRename(t, m, fs, &RenameTableRequest{
		TableBucketARN:  mustBucketARN(t),
		SourceNamespace: []string{"ns"}, SourceName: "t",
		DestNamespace: []string{"ns"}, DestName: "t2",
	}))
	state := ingestOf(t, fs, "t2")
	assert.Equal(t, lockName, state.LockName())
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, state.Fence)
	ch := testChannels.get(lockName)
	assert.True(t, ch.open)
	assert.Equal(t, uint64(1), ch.epoch)
	assert.False(t, testChannels.wasDiscarded(lockName))
}

// The S3 Tables API answers a pending-rows refusal with 409.
func TestFenceErrorStatus(t *testing.T) {
	h := NewS3TablesHandler()
	for _, tc := range []struct {
		err    error
		status int
	}{
		{ErrRowsPending, http.StatusConflict},
		{ErrFenceBusy, http.StatusConflict},
		{ErrFenceLost, http.StatusConflict},
		{errors.New("boom"), http.StatusInternalServerError},
	} {
		rec := httptest.NewRecorder()
		h.writeFenceError(rec, tc.err)
		assert.Equal(t, tc.status, rec.Code, "%v", tc.err)
	}
}

// Ingestion enabled between the delete's authorized read and the read its
// claim runs on sends the delete back for the fence, so the channel is
// discarded with the record instead of left open behind it.
func TestDeleteFencesATableEnabledDuringIt(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, false)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	lookups := 0
	fs.OnLookup = func(dir, name string) {
		if dir != nsPath || name != "t" {
			return
		}
		lookups++
		if lookups == 2 {
			extended := fs.Get(nsPath, "t").Extended
			extended[filer_pb.ExtLockRequiredKey] = []byte(lockName)
			fs.Put(nsPath, "t", extended)
		}
	}
	require.NoError(t, runDeleteTable(t, m, fs, "ns", "t"))
	fs.OnLookup = nil
	assert.Nil(t, fs.Get(nsPath, "t"))
	assert.True(t, testChannels.wasDiscarded(lockName))
}

// A disabled table keeps its channel closed for a later enable; deleting
// the table discards it.
func TestDeleteDiscardsADisabledTablesChannel(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	ctx := context.Background()
	tablePath := GetTablePath(renameTestBucket, "ns", "t")
	hold, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "test", false, time.Second)
	require.NoError(t, err)
	require.NoError(t, MutateCatalogEntry(ctx, fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		if err := hold.Publish(entry.Extended); err != nil {
			return err
		}
		delete(entry.Extended, filer_pb.ExtLockRequiredKey)
		return nil
	}))
	require.NoError(t, ReleaseFence(ctx, fs.Client, tablePath, hold.State))
	require.False(t, testChannels.get(lockName).open)

	require.NoError(t, runDeleteTable(t, m, fs, "ns", "t"))
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"))
	assert.True(t, testChannels.wasDiscarded(lockName))
}

// A table enabled and disabled again between the delete's first read and
// its claim leaves a closed channel; the delete discards it.
func TestDeleteDiscardsTheChannelOfTheClaimedRecord(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, false)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	lookups := 0
	fs.OnLookup = func(dir, name string) {
		if dir != nsPath || name != "t" {
			return
		}
		lookups++
		if lookups != 2 {
			return
		}
		entry := fs.Get(nsPath, "t")
		state, err := ingestStateOf(entry)
		require.NoError(t, err)
		state.Fence.Epoch = 1
		require.NoError(t, setIngestState(entry, state))
		fs.Put(nsPath, "t", entry.Extended)
		_, err = testChannels.Close(context.Background(), nil, "", entry, 1, false)
		require.NoError(t, err)
	}
	require.NoError(t, runDeleteTable(t, m, fs, "ns", "t"))
	fs.OnLookup = nil
	assert.Nil(t, fs.Get(nsPath, "t"))
	assert.True(t, testChannels.wasDiscarded(lockName))
}

// An acquisition whose write landed while its reply and the check after it
// were lost releases the fence it wrote.
func TestFenceReleasesAnUnconfirmedAcquisition(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var lost atomic.Bool
	fs.AfterCreate(func(*filer_pb.CreateEntryRequest, *filer_pb.CreateEntryResponse) error {
		if lost.Swap(true) {
			return nil
		}
		cancel()
		return errors.New("reply lost")
	})
	t.Cleanup(func() { fs.AfterCreate(nil) })

	_, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.Error(t, err)
	require.True(t, lost.Load())
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, ingestOf(t, fs, "t").Fence)
}

func TestFenceLeavesAnIdenticalFenceOfAnotherRequest(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	saved := fenceNow
	now := saved()
	fenceNow = func() time.Time { return now }
	defer func() { fenceNow = saved }()
	var refused, raced atomic.Bool
	fs.OnCreate(func(*filer_pb.CreateEntryRequest) (*filer_pb.CreateEntryResponse, error) {
		if refused.Swap(true) {
			return nil, nil
		}
		return &filer_pb.CreateEntryResponse{Error: "refused"}, nil
	})
	t.Cleanup(func() { fs.OnCreate(nil) })
	var other *FenceHold
	var otherErr error
	fs.OnLookup = func(string, string) {
		if refused.Load() && !raced.Swap(true) {
			other, otherErr = CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
		}
	}
	t.Cleanup(func() { fs.OnLookup = nil })

	_, err := CloseFence(context.Background(), fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.Error(t, err)
	require.NoError(t, otherErr)
	require.NotNil(t, other)
	_, err = other.Check(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended)
	assert.NoError(t, err)
}

func TestFenceCleanupOfAnUnconfirmedAcquisitionKeepsOneDeadline(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	savedGrace := fenceGrace
	fenceGrace = time.Second
	defer func() { fenceGrace = savedGrace }()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var lost atomic.Bool
	var lostAt atomic.Int64
	fs.AfterCreate(func(*filer_pb.CreateEntryRequest, *filer_pb.CreateEntryResponse) error {
		if lost.Swap(true) {
			return nil
		}
		lostAt.Store(time.Now().UnixNano())
		cancel()
		return errors.New("reply lost")
	})
	t.Cleanup(func() { fs.AfterCreate(nil) })
	stalled := make(chan struct{})
	var lookups atomic.Int32
	fs.OnLookup = func(string, string) {
		if !lost.Load() {
			return
		}
		if lookups.Add(1) == 1 {
			time.Sleep(700 * time.Millisecond)
			return
		}
		<-stalled
	}
	t.Cleanup(func() { close(stalled) })

	_, err := CloseFence(ctx, fs.Client, tablePath, IngestState{}, "alice", false, time.Second)
	require.Error(t, err)
	assert.Less(t, time.Since(time.Unix(0, lostAt.Load())), fenceGrace+300*time.Millisecond)
}

// An UpdateTable authorized on one table takes no fence on a table that
// replaced it at the name before the write: the stale read is a conflict.
func TestUpdateTableTakesNoFenceOnATableReplacedAfterAuthorization(t *testing.T) {
	fs, m := startRenameManager(t)
	markTable(t, fs, true)
	req := fencedUpdateRequest(t, fs, v4Location)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	// authorization reads the table, then its bucket; the write reads the
	// table next
	var bucketRead, replaced atomic.Bool
	var replacement atomic.Value
	fs.OnLookup = func(dir, name string) {
		if name == renameTestBucket {
			bucketRead.Store(true)
		}
		if dir != nsPath || name != "t" || !bucketRead.Load() || replaced.Swap(true) {
			return
		}
		var meta tableMetadataInternal
		require.NoError(t, json.Unmarshal(fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata], &meta))
		meta.VersionToken = generateVersionToken()
		data, err := json.Marshal(meta)
		require.NoError(t, err)
		extended := fs.Get(nsPath, "t").Extended
		extended[ExtendedKeyMetadata] = data
		fs.Put(nsPath, "t", extended)
		replacement.Store(markTable(t, fs, true))
	}
	t.Cleanup(func() { fs.OnLookup = nil })

	err := runUpdateTable(m, fs, req)
	lockName, _ := replacement.Load().(string)
	require.NotEmpty(t, lockName)
	assert.Zero(t, testChannels.get(lockName).closes)
	assert.Equal(t, Fence{State: FenceOpen}, ingestOf(t, fs, "t").Fence)
	var tableErr *S3TablesError
	require.True(t, errors.As(err, &tableErr), "%v", err)
	assert.Equal(t, ErrCodeConflict, tableErr.Type)
}

// catalogKeysOf lists the catalog record attributes entry carries.
func catalogKeysOf(entry *filer_pb.Entry) []string {
	var keys []string
	for _, key := range catalogRecordKeys {
		if _, ok := entry.GetExtended()[key]; ok {
			keys = append(keys, key)
		}
	}
	return keys
}

// outlastFence moves the clock past every fence's deadline, as a delete or
// rename that ran longer than the fence's grace sees it.
func outlastFence(t *testing.T) {
	saved := fenceNow
	fenceNow = func() time.Time { return saved().Add(time.Hour) }
	t.Cleanup(func() { fenceNow = saved })
}

// A delete whose purge outlasts its fence's grace finds the fence recovered
// by a worker meanwhile; it still clears the record it claimed.
func TestDeleteOutlastingItsFenceClearsTheRecord(t *testing.T) {
	for _, withToken := range []bool{false, true} {
		t.Run("token="+strconv.FormatBool(withToken), func(t *testing.T) {
			fs, m := startRenameManager(t)
			lockName := markTable(t, fs, true)
			require.NoError(t, runRename(t, m, fs, &RenameTableRequest{
				TableBucketARN:  mustBucketARN(t),
				SourceNamespace: []string{"ns"}, SourceName: "t",
				DestNamespace: []string{"ns"}, DestName: "t2",
			}))
			req := &DeleteTableRequest{TableBucketARN: mustBucketARN(t), Namespace: []string{"ns"}, Name: "t2"}
			destPath := GetTablePath(renameTestBucket, "ns", "t2")
			if withToken {
				req.VersionToken = generateVersionToken()
				require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, destPath, nil, func(entry *filer_pb.Entry) error {
					var meta tableMetadataInternal
					if err := json.Unmarshal(entry.Extended[ExtendedKeyMetadata], &meta); err != nil {
						return err
					}
					meta.VersionToken = req.VersionToken
					data, err := json.Marshal(meta)
					entry.Extended[ExtendedKeyMetadata] = data
					return err
				}))
			}
			recovered := false
			fs.BeforeDelete = func() {
				outlastFence(t)
				open, err := RecoverFence(context.Background(), fs.Client, destPath)
				require.NoError(t, err)
				recovered = open
			}

			require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "DeleteTable", req, nil, ""))
			require.True(t, recovered, "the fence was recovered during the purge")
			assert.Empty(t, catalogKeysOf(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t2")))
			assert.True(t, testChannels.wasDiscarded(lockName))
		})
	}
}

// A rename's destination whose fence is recovered before it is confirmed is
// still confirmed, or removed when the rename rolls back; neither leaves it
// claimed.
func TestRenameDestinationFenceRecoveredMidClaim(t *testing.T) {
	for _, tc := range []struct {
		name string
		// closeAt is the lookup of the destination namespace, counted from
		// the one that finds the destination claimed, at which the
		// namespace's delete claims it; 0 never does.
		closeAt int
	}{
		{"confirm", 0},
		{"roll back before the source clears", 1},
		{"roll back after the destination is confirmed", 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			lockName := markTable(t, fs, true)
			bucketPath := GetTableBucketPath(renameTestBucket)
			nsPath := GetNamespacePath(renameTestBucket, "ns")
			destPath := GetTablePath(renameTestBucket, "ns", "t2")
			lookups := 0
			fs.OnLookup = func(dir, name string) {
				if dir != bucketPath || name != "ns" {
					return
				}
				if dest := fs.Get(nsPath, "t2"); lookups == 0 && (dest == nil || string(dest.Extended[ExtendedKeyDeleting]) != renameDestClaim) {
					return
				}
				lookups++
				if lookups == 1 {
					outlastFence(t)
					open, err := RecoverFence(context.Background(), fs.Client, destPath)
					require.NoError(t, err)
					require.True(t, open)
				}
				if lookups == tc.closeAt {
					extended := maps.Clone(fs.Get(bucketPath, "ns").Extended)
					extended[ExtendedKeyDeleting] = []byte("delete")
					fs.Put(bucketPath, "ns", extended)
				}
			}
			t.Cleanup(func() { fs.OnLookup = nil })

			err := runRename(t, m, fs, &RenameTableRequest{
				TableBucketARN:  mustBucketARN(t),
				SourceNamespace: []string{"ns"}, SourceName: "t",
				DestNamespace: []string{"ns"}, DestName: "t2",
			})
			require.NotZero(t, lookups, "the destination was claimed")
			src, dest := fs.Get(nsPath, "t"), fs.Get(nsPath, "t2")
			require.NotNil(t, src)
			assert.NotContains(t, catalogKeysOf(src), ExtendedKeyDeleting)
			if tc.closeAt == 0 {
				require.NoError(t, err)
				require.NotNil(t, dest)
				assert.NotContains(t, catalogKeysOf(dest), ExtendedKeyDeleting)
				assert.Empty(t, catalogKeysOf(src))
				assert.Equal(t, lockName, ingestOf(t, fs, "t2").LockName())
				assert.Equal(t, FenceOpen, ingestOf(t, fs, "t2").Fence.State)
				return
			}
			require.Error(t, err)
			assert.Empty(t, catalogKeysOf(dest))
			assert.Contains(t, catalogKeysOf(src), ExtendedKeyMetadata)
			assert.Equal(t, lockName, ingestOf(t, fs, "t").LockName())
		})
	}
}

// A claimed record is still held after recovery finished the fence it was
// claimed under, but not past a newer fence, a commit or another incarnation.
func TestClaimedRecordHeldAfterRecovery(t *testing.T) {
	claimedState := newIngestState(nil)
	claimedState.Fence = Fence{State: FenceClosing, Epoch: 2, Requester: "alice", DeadlineNs: 1, Token: "x"}
	encode := func(state IngestState) []byte {
		data, err := state.Encode()
		require.NoError(t, err)
		return data
	}
	claimed := map[string][]byte{ExtendedKeyMetadata: []byte("m"), ExtendedKeyIngest: encode(claimedState), ExtendedKeyDeleting: []byte("delete")}
	for _, tc := range []struct {
		name   string
		change func(state *IngestState)
		held   bool
	}{
		{"unchanged", func(*IngestState) {}, true},
		{"recovered", func(s *IngestState) { s.Fence = Fence{State: FenceOpen, Epoch: 2} }, true},
		{"fenced again", func(s *IngestState) { s.Fence = Fence{State: FenceClosing, Epoch: 3} }, false},
		{"rows committed", func(s *IngestState) {
			s.Fence = Fence{State: FenceOpen, Epoch: 2}
			s.Watermark = Watermark{Sequence: 1, Rows: 1, Bytes: 1}
		}, false},
		{"another incarnation", func(s *IngestState) { *s = newIngestState(nil) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			state := claimedState
			tc.change(&state)
			extended := maps.Clone(claimed)
			extended[ExtendedKeyIngest] = encode(state)
			err := claimedRecordHeld(extended, claimed, "/t")
			if tc.held {
				assert.NoError(t, err)
			} else {
				assert.ErrorIs(t, err, ErrConcurrentUpdate)
			}
		})
	}
	extended := maps.Clone(claimed)
	delete(extended, ExtendedKeyIngest)
	assert.ErrorIs(t, claimedRecordHeld(extended, claimed, "/t"), ErrConcurrentUpdate, "the ingest attribute removed")
	extended = maps.Clone(claimed)
	extended[ExtendedKeyMetadata] = []byte("n")
	assert.ErrorIs(t, claimedRecordHeld(extended, claimed, "/t"), ErrConcurrentUpdate, "the record changed")
}
