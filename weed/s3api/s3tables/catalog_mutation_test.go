package s3tables

import (
	"context"
	"errors"
	"net/http"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/cluster"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables/s3tablestest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
)

// counterKey holds the tests' counter. Being one of the package's own keys,
// it is asserted absent before its first write, as every catalog key is.
const counterKey = ExtendedKeyMaintenanceStatus

// startMarkedTable seeds the table ns/t and gives it an ingest attribute and,
// when marked, the lock-required mark naming its lock, as enabling ingestion
// will. It returns the table path and lock name.
func startMarkedTable(t *testing.T, marked bool) (*s3tablestest.MemFiler, string, string) {
	t.Helper()
	fs, _ := startRenameManager(t)
	return fs, GetTablePath(renameTestBucket, "ns", "t"), markTable(t, fs, marked)
}

func markTable(t *testing.T, fs *s3tablestest.MemFiler, marked bool) string {
	t.Helper()
	state := newIngestState(nil)
	data, err := state.Encode()
	require.NoError(t, err)
	extended := fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended
	extended[ExtendedKeyIngest] = data
	if marked {
		extended[filer_pb.ExtLockRequiredKey] = []byte(state.LockName())
	}
	fs.Put(GetNamespacePath(renameTestBucket, "ns"), "t", extended)
	return state.LockName()
}

func counterOf(fs *s3tablestest.MemFiler) int {
	n, _ := strconv.Atoi(string(fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t").Extended[counterKey]))
	return n
}

func increment(entry *filer_pb.Entry) error {
	n, _ := strconv.Atoi(string(entry.Extended[counterKey]))
	entry.Extended[counterKey] = []byte(strconv.Itoa(n + 1))
	return nil
}

// Writers of one table, on either route, serialize: no increment is lost.
func TestCatalogMutationsSerialize(t *testing.T) {
	for _, marked := range []bool{false, true} {
		t.Run("marked="+strconv.FormatBool(marked), func(t *testing.T) {
			fs, tablePath, _ := startMarkedTable(t, marked)
			const writers, each = 2, 4
			var wg sync.WaitGroup
			for w := 0; w < writers; w++ {
				wg.Add(1)
				go func() {
					defer wg.Done()
					for i := 0; i < each; i++ {
						assert.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, increment))
					}
				}()
			}
			wg.Wait()
			assert.Equal(t, writers*each, counterOf(fs))
		})
	}
}

// A marked entry is written under its lock: a caller that holds it passes it
// and commits without taking it again, and a writer without it waits.
func TestCatalogMutationUsesAHeldLock(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	held, err := cluster.NewLockClientVia(fs.Client).NewBlockingLongLivedLockWithin(lockName, "worker", 0, time.Second)
	require.NoError(t, err)

	done := make(chan error, 1)
	go func() { done <- MutateCatalogEntry(context.Background(), fs.Client, tablePath, held, increment) }()
	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(10 * time.Second):
		t.Fatal("a mutation under a held lock must not wait for it")
	}
	assert.Equal(t, 1, counterOf(fs))

	other := make(chan error, 1)
	go func() { other <- MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, increment) }()
	select {
	case err := <-other:
		t.Fatalf("a writer without the lock wrote while it was held: %v", err)
	case <-time.After(1500 * time.Millisecond):
	}
	require.NoError(t, held.Stop())
	require.NoError(t, <-other)
	assert.Equal(t, 2, counterOf(fs))

	stale, err := cluster.NewLockClientVia(fs.Client).NewBlockingLongLivedLockWithin("s3tables.table.other.lock", "worker", 0, time.Second)
	require.NoError(t, err)
	defer stale.Stop()
	err = MutateCatalogEntry(context.Background(), fs.Client, tablePath, stale, increment)
	assert.ErrorIs(t, err, ErrTableLockMismatch)
}

// A holder whose lock expired is refused without writing, and its write lands
// once it takes the lock again. A mutation that took the lock itself takes it
// again on its own.
func TestCatalogMutationAfterTheLockExpired(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	held, err := cluster.NewLockClientVia(fs.Client).NewBlockingLongLivedLockWithin(lockName, "worker", 0, time.Second)
	require.NoError(t, err)
	fs.ExpireLock(lockName)

	err = MutateCatalogEntry(context.Background(), fs.Client, tablePath, held, increment)
	require.ErrorIs(t, err, ErrTableLockLost)
	require.ErrorIs(t, err, filer_pb.ErrLockNotHeld)
	assert.Equal(t, 0, counterOf(fs), "a refused write changes nothing")
	held.Stop()

	again, err := cluster.NewLockClientVia(fs.Client).NewBlockingLongLivedLockWithin(lockName, "worker", 0, time.Second)
	require.NoError(t, err)
	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, again, increment))
	again.Stop()
	assert.Equal(t, 1, counterOf(fs))

	expired := false
	fs.OnUpdate = func(dir, name string) {
		if !expired {
			expired = true
			fs.ExpireLock(lockName)
		}
	}
	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, increment))
	assert.True(t, expired)
	assert.Equal(t, 2, counterOf(fs), "the retry under the new lock applies once")
}

// lostReplyClient applies a catalog write and then loses its reply.
type lostReplyClient struct {
	filer_pb.SeaweedFilerClient
	lost bool
}

func (c *lostReplyClient) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	resp, err := c.SeaweedFilerClient.CreateEntry(ctx, in, opts...)
	if err == nil && !c.lost && in.LockName != "" {
		c.lost = true
		return nil, status.Error(codes.Unavailable, "reply lost")
	}
	return resp, err
}

// A write whose reply is lost is found landed and not applied again.
func TestCatalogMutationLostReplyAppliesOnce(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	client := &lostReplyClient{SeaweedFilerClient: fs.Client}
	calls := 0
	err := MutateCatalogEntry(context.Background(), client, tablePath, nil, func(entry *filer_pb.Entry) error {
		calls++
		return increment(entry)
	})
	require.NoError(t, err)
	assert.True(t, client.lost)
	assert.Equal(t, 1, calls)
	assert.Equal(t, 1, counterOf(fs))
}

// oldStyleWrite is how a writer from an earlier release updates the entry:
// UpdateEntry asserting the attributes it read.
func oldStyleWrite(fs *s3tablestest.MemFiler, stored *filer_pb.Entry) error {
	read := proto.Clone(stored).(*filer_pb.Entry)
	expected := SnapshotExtended(read.Extended)
	_ = increment(read)
	_, err := fs.Client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{
		Directory:        GetNamespacePath(renameTestBucket, "ns"),
		Entry:            read,
		ExpectedExtended: expected,
	})
	return err
}

// On an unmarked table an older writer and the mutation write through the
// same compare, so one racing the other loses nothing. On a marked table the
// filer refuses the older writer, which names no lock.
func TestCatalogMutationRacesAnOlderWriter(t *testing.T) {
	t.Run("unmarked", func(t *testing.T) {
		fs, tablePath, _ := startMarkedTable(t, false)
		raced := false
		fs.OnUpdate = func(dir, name string) {
			if !raced {
				raced = true
				require.NoError(t, oldStyleWrite(fs, fs.Get(dir, name)))
			}
		}
		require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, increment))
		assert.True(t, raced)
		assert.Equal(t, 2, counterOf(fs), "both writes are kept")
	})
	t.Run("marked", func(t *testing.T) {
		fs, tablePath, _ := startMarkedTable(t, true)
		err := oldStyleWrite(fs, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"))
		assert.Equal(t, codes.FailedPrecondition, status.Code(err))
		assert.Equal(t, 0, counterOf(fs))
		require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, increment))
		assert.Equal(t, 1, counterOf(fs))
	})
}

// The ingest attribute starts with a table and stays with it: a table
// written before it existed gets one with its next metadata commit, other
// writes leave it be, a rename carries it, a bad transition is refused, and
// a delete ends it.
func TestCatalogMutationKeepsTheIngestAttribute(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	tablePath := GetTablePath(renameTestBucket, "ns", "t")
	ingestOf := func(name string) []byte { return fs.Get(nsPath, name).Extended[ExtendedKeyIngest] }

	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		entry.Extended[ExtendedKeyTags] = []byte(`{"k":"v"}`)
		return nil
	}))
	assert.Nil(t, ingestOf("t"), "a write that commits no metadata leaves an older table as it is")

	location := "s3://" + renameTestBucket + "/ns/t/metadata/v4.metadata.json"
	require.NoError(t, m.Execute(assignedCtx(), NewManagerClient(fs.Client), "UpdateTable", updateTableRequest(t, location, 4), nil, ""))
	first := ingestOf("t")
	require.NotNil(t, first, "a metadata commit starts the attribute")
	state, err := DecodeIngestState(first)
	require.NoError(t, err)

	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		moved := state
		moved.Watermark = Watermark{Sequence: 2, Rows: 20, Bytes: 200}
		data, err := moved.Encode()
		entry.Extended[ExtendedKeyIngest] = data
		return err
	}))
	err = MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		back := state
		back.Watermark = Watermark{Sequence: 1, Rows: 10, Bytes: 100}
		data, err := back.Encode()
		entry.Extended[ExtendedKeyIngest] = data
		return err
	})
	assert.ErrorIs(t, err, ErrInvalidIngestState)

	committed := ingestOf("t")
	require.NoError(t, runRename(t, m, fs, &RenameTableRequest{
		TableBucketARN:  mustBucketARN(t),
		SourceNamespace: []string{"ns"}, SourceName: "t",
		DestNamespace: []string{"ns"}, DestName: "t2",
	}))
	assert.Equal(t, committed, ingestOf("t2"), "the renamed table keeps its incarnation and lock")

	require.NoError(t, runDeleteTable(t, m, fs, "ns", "t2"))
	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "t2"))
	recreated, err := DecodeIngestState(ingestOf("t2"))
	require.NoError(t, err, "a create starts the attribute")
	assert.NotEqual(t, state.Incarnation, recreated.Incarnation, "a table created again is a new incarnation")
}

// A write that removes the record ends the incarnation: the attribute and the
// lock-required mark go with it.
func TestSettleIngestStateDropsItWithTheRecord(t *testing.T) {
	before := map[string][]byte{ExtendedKeyMetadata: []byte(`{}`), ExtendedKeyIngest: []byte(`x`), filer_pb.ExtLockRequiredKey: []byte("lock")}
	after := map[string][]byte{ExtendedKeyIngest: []byte(`x`), filer_pb.ExtLockRequiredKey: []byte("lock")}
	require.NoError(t, settleIngestState(before, after))
	assert.Empty(t, after)

	view := map[string][]byte{ExtendedKeyMetadata: []byte(`{}`), ExtendedKeyEntryType: []byte(EntryTypeView)}
	require.NoError(t, settleIngestState(nil, view))
	assert.NotContains(t, view, ExtendedKeyIngest, "views take no ingestion")

	err := settleIngestState(nil, map[string][]byte{ExtendedKeyMetadata: []byte(`{}`), ExtendedKeyIngest: []byte(`not json`)})
	assert.True(t, errors.Is(err, ErrInvalidIngestState))
}

// A delete by an older release leaves the ingest attribute behind on the
// directory; a create takes the name over with a new incarnation.
func TestCreateTakesOverAnOrphanIngestAttribute(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	orphan, err := newIngestState(nil).Encode()
	require.NoError(t, err)
	fs.Put(nsPath, "left", map[string][]byte{ExtendedKeyIngest: orphan})

	requireOK(t, m, fs, "CreateTable", createTableRequest(t, "ns", "left"))
	created := fs.Get(nsPath, "left").Extended[ExtendedKeyIngest]
	require.NotNil(t, created)
	assert.NotEqual(t, orphan, created)
}

// A mutation waiting for a table lock another writer holds stops when its
// request ends, writing nothing.
func TestCatalogMutationStopsWaitingWithItsContext(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, true)
	held, err := cluster.NewLockClientVia(fs.Client).NewBlockingLongLivedLockWithin(lockName, "worker", 0, time.Second)
	require.NoError(t, err)
	defer held.Stop()

	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	started := time.Now()
	err = MutateCatalogEntry(ctx, fs.Client, tablePath, nil, increment)
	assert.ErrorIs(t, err, context.DeadlineExceeded)
	assert.Less(t, time.Since(started), 3*time.Second)
	assert.Equal(t, 0, counterOf(fs))
}

// A marked table renamed keeps its mark with its lock: writes at the new
// name still name the lock, and a writer that names none is refused there.
func TestRenameKeepsTheLockRequiredMark(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	state := newIngestState(nil)
	data, err := state.Encode()
	require.NoError(t, err)
	extended := fs.Get(nsPath, "t").Extended
	extended[ExtendedKeyIngest] = data
	extended[filer_pb.ExtLockRequiredKey] = []byte(state.LockName())
	fs.Put(nsPath, "t", extended)

	require.NoError(t, runRename(t, m, fs, &RenameTableRequest{
		TableBucketARN:  mustBucketARN(t),
		SourceNamespace: []string{"ns"}, SourceName: "t",
		DestNamespace: []string{"ns"}, DestName: "t2",
	}))
	renamed := fs.Get(nsPath, "t2")
	moved, err := ingestStateOf(renamed)
	require.NoError(t, err)
	assert.Equal(t, state.LockName(), moved.LockName())
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, moved.Fence, "the rename ran the handshake")
	assert.Equal(t, state.LockName(), TableLockName(renamed))
	assert.Empty(t, TableLockName(fs.Get(nsPath, "t")), "the old name keeps no mark")

	_, err = fs.Client.UpdateEntry(context.Background(), &filer_pb.UpdateEntryRequest{Directory: nsPath, Entry: renamed})
	assert.Equal(t, codes.FailedPrecondition, status.Code(err), "a write naming no lock is refused at the new name")
	held, err := cluster.NewLockClientVia(fs.Client).NewBlockingLongLivedLockWithin(state.LockName(), "worker", 0, time.Second)
	require.NoError(t, err)
	defer held.Stop()
	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, GetTablePath(renameTestBucket, "ns", "t2"), held, func(entry *filer_pb.Entry) error {
		entry.Extended[ExtendedKeyPolicy] = []byte(`{}`)
		return nil
	}))
}

// The mark of a table its MQ topic left belongs to the table: a rename
// carries it to the new name, so the topic's copier still refuses the table
// there, and leaves nothing at the old name, which the table can take back.
func TestRenameCarriesTheTopicDetachedMark(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	extended := fs.Get(nsPath, "t").Extended
	extended[ExtendedKeyTopicDetached] = []byte("mq.events left")
	fs.Put(nsPath, "t", extended)

	rename := func(from, to string) error {
		return runRename(t, m, fs, &RenameTableRequest{
			TableBucketARN:  mustBucketARN(t),
			SourceNamespace: []string{"ns"}, SourceName: from,
			DestNamespace: []string{"ns"}, DestName: to,
		})
	}
	require.NoError(t, rename("t", "t2"))
	assert.NotContains(t, fs.Get(nsPath, "t").Extended, ExtendedKeyTopicDetached, "the old name keeps no mark")
	assert.Equal(t, []byte("mq.events left"), fs.Get(nsPath, "t2").Extended[ExtendedKeyTopicDetached])

	require.NoError(t, rename("t2", "t"), "renaming the table back to its old name")
	assert.Equal(t, []byte("mq.events left"), fs.Get(nsPath, "t").Extended[ExtendedKeyTopicDetached])
	assert.NotContains(t, fs.Get(nsPath, "t2").Extended, ExtendedKeyTopicDetached)
}

// A rename of a marked table that clears the source but cannot publish the
// destination puts the source back, mark included.
func TestFailedRenameRestoresAMarkedSource(t *testing.T) {
	fs, m := startRenameManager(t)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	state := newIngestState(nil)
	data, err := state.Encode()
	require.NoError(t, err)
	extended := fs.Get(nsPath, "t").Extended
	extended[ExtendedKeyIngest] = data
	extended[filer_pb.ExtLockRequiredKey] = []byte(state.LockName())
	fs.Put(nsPath, "t", extended)
	before := fs.Get(nsPath, "t").Extended

	// Once the source is cleared, every write of the destination loses its
	// compare, so the publish fails.
	bumps := 0
	fs.OnUpdate = func(dir, name string) {
		if dir != nsPath || name != "t2" {
			return
		}
		if _, cleared := fs.Get(nsPath, "t").Extended[ExtendedKeyMetadata]; cleared {
			return
		}
		dest := fs.Get(nsPath, "t2").Extended
		bumps++
		dest[ExtendedKeyMaintenanceStatus] = []byte(strconv.Itoa(bumps))
		fs.Put(nsPath, "t2", dest)
	}
	err = runRename(t, m, fs, &RenameTableRequest{
		TableBucketARN:  mustBucketARN(t),
		SourceNamespace: []string{"ns"}, SourceName: "t",
		DestNamespace: []string{"ns"}, DestName: "t2",
	})
	require.Error(t, err)
	require.Positive(t, bumps)

	restored := fs.Get(nsPath, "t").Extended
	for _, key := range []string{ExtendedKeyMetadata, filer_pb.ExtLockRequiredKey} {
		assert.Equal(t, before[key], restored[key], key)
	}
	kept, err := ingestStateOf(fs.Get(nsPath, "t"))
	require.NoError(t, err)
	assert.Equal(t, state.LockName(), kept.LockName())
	assert.Equal(t, Fence{State: FenceOpen, Epoch: 1}, kept.Fence, "the failed rename released its fence")
	assert.NotContains(t, restored, ExtendedKeyDeleting)
}

// An UpdateEntry the filer refuses because the entry was marked since it was
// read is a lock refusal, not a lost compare: the mutation reads again and
// writes under the lock.
func TestCatalogMutationTakesTheLockOnceMarked(t *testing.T) {
	fs, tablePath, lockName := startMarkedTable(t, false)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	marked := false
	fs.OnUpdate = func(dir, name string) {
		if !marked {
			marked = true
			extended := fs.Get(nsPath, "t").Extended
			extended[filer_pb.ExtLockRequiredKey] = []byte(lockName)
			fs.Put(nsPath, "t", extended)
		}
	}
	require.NoError(t, MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, increment))
	assert.True(t, marked)
	assert.Equal(t, 1, counterOf(fs))
	assert.False(t, fs.LockHeld(lockName), "the lock is given back")
}

// A filer that cannot apply lock-named writes, because a lock ring peer may
// run on another store, fails the mutation at once without writing.
func TestCatalogMutationStoreNotShared(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	fs.StoreNotShared = true
	calls := 0
	err := MutateCatalogEntry(context.Background(), fs.Client, tablePath, nil, func(entry *filer_pb.Entry) error {
		calls++
		return increment(entry)
	})
	require.ErrorIs(t, err, filer_pb.ErrStoreNotShared)
	assert.Equal(t, 1, calls, "not retried")
	assert.Equal(t, 0, counterOf(fs))
}

// A marked table can be deleted: the delete's writes name its lock, and the
// record's removal drops the mark before the directory goes.
func TestDeleteAMarkedTable(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	require.NoError(t, runDeleteTable(t, m, fs, "ns", "t"))
	assert.Nil(t, fs.Get(GetNamespacePath(renameTestBucket, "ns"), "t"))
	assert.False(t, fs.LockHeld(lockName))
}

// A namespace or bucket delete removes what is under it without naming any
// table's lock, so neither goes while it holds a marked table: the table is
// a child that makes it not empty.
func TestParentOfAMarkedTableIsNotDeleted(t *testing.T) {
	fs, m := startRenameManager(t)
	markTable(t, fs, true)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	table := fs.Get(nsPath, "t")

	code, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
	assert.Equal(t, http.StatusConflict, code)
	assert.Equal(t, ErrCodeNamespaceNotEmpty, resp.Type)

	code, resp = runHandler(t, m, fs.Client, "DeleteTableBucket", &DeleteTableBucketRequest{TableBucketARN: mustBucketARN(t)})
	assert.Equal(t, http.StatusConflict, code)
	assert.Equal(t, ErrCodeBucketNotEmpty, resp.Type)

	assert.True(t, proto.Equal(table, fs.Get(nsPath, "t")), "the table is untouched")
}

// A rename of a marked table puts its destination up marked, under the
// rename's claim. A namespace delete takes an unfinished record with the
// namespace, which would remove this one without naming its lock, so it
// refuses instead.
func TestNamespaceWithAMarkedUnfinishedRecordIsNotDeleted(t *testing.T) {
	fs, m := startRenameManager(t)
	lockName := markTable(t, fs, true)
	nsPath := GetNamespacePath(renameTestBucket, "ns")
	fs.Put(nsPath, "t", map[string][]byte{ExtendedKeyDeleting: []byte(renameDestClaim)})
	extended := fs.Get(nsPath, "t").Extended
	extended[ExtendedKeyMetadata] = []byte(`{"name":"t","namespace":["ns"]}`)
	extended[filer_pb.ExtLockRequiredKey] = []byte(lockName)
	fs.Put(nsPath, "t", extended)

	code, resp := runHandler(t, m, fs.Client, "DeleteNamespace", deleteNamespaceRequest(t))
	assert.Equal(t, http.StatusConflict, code)
	assert.Equal(t, ErrCodeNamespaceNotEmpty, resp.Type)
	assert.NotNil(t, fs.Get(nsPath, "t"))
}

// A rename takes a name over from an orphan ingest attribute, or from an
// abandoned create, as a create does: the table keeps its own attribute there.
func TestRenameTakesOverAnOrphanIngestAttribute(t *testing.T) {
	for name, left := range map[string]map[string][]byte{
		"orphan":           {},
		"abandoned create": {ExtendedKeyMetadata: []byte(`{}`), ExtendedKeyDeleting: []byte(createClaim)},
	} {
		t.Run(name, func(t *testing.T) {
			fs, m := startRenameManager(t)
			nsPath := GetNamespacePath(renameTestBucket, "ns")
			orphan, err := newIngestState(nil).Encode()
			require.NoError(t, err)
			left[ExtendedKeyIngest] = orphan
			fs.Put(nsPath, "left", left)
			source, err := newIngestState(nil).Encode()
			require.NoError(t, err)
			extended := fs.Get(nsPath, "t").Extended
			extended[ExtendedKeyIngest] = source
			fs.Put(nsPath, "t", extended)

			require.NoError(t, runRename(t, m, fs, &RenameTableRequest{
				TableBucketARN:  mustBucketARN(t),
				SourceNamespace: []string{"ns"}, SourceName: "t",
				DestNamespace: []string{"ns"}, DestName: "left",
			}))
			assert.Equal(t, source, fs.Get(nsPath, "left").Extended[ExtendedKeyIngest])
		})
	}
}

// handoffClient fails lock-named creates with refusal, without applying
// them, as a filer does while the lock moves between primaries.
type handoffClient struct {
	filer_pb.SeaweedFilerClient
	refusals int
	refusal  error
}

func (c *handoffClient) CreateEntry(ctx context.Context, in *filer_pb.CreateEntryRequest, opts ...grpc.CallOption) (*filer_pb.CreateEntryResponse, error) {
	if in.LockName != "" && c.refusals > 0 {
		c.refusals--
		return nil, c.refusal
	}
	return c.SeaweedFilerClient.CreateEntry(ctx, in, opts...)
}

// A write refused while the table lock moves between primaries is read and
// tried again; one that keeps being refused reports Unavailable.
func TestCatalogMutationRetriesALockHandoff(t *testing.T) {
	fs, tablePath, _ := startMarkedTable(t, true)
	client := &handoffClient{SeaweedFilerClient: fs.Client, refusals: 2, refusal: filer_pb.LockUnsettledError("lock moving to a new primary")}
	calls := 0
	err := MutateCatalogEntry(context.Background(), client, tablePath, nil, func(entry *filer_pb.Entry) error {
		calls++
		return increment(entry)
	})
	require.NoError(t, err)
	assert.Equal(t, 3, calls)
	assert.Equal(t, 1, counterOf(fs))

	client.refusals = 1 << 10
	err = MutateCatalogEntry(context.Background(), client, tablePath, nil, increment)
	assert.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
	assert.NotErrorIs(t, err, ErrConcurrentUpdate)
	assert.Equal(t, 1, counterOf(fs))

	// gRPC's own Unavailable may follow a write that landed, so it is not
	// applied again.
	client.refusals, client.refusal, calls = 1, status.Error(codes.Unavailable, "transport is closing"), 0
	err = MutateCatalogEntry(context.Background(), client, tablePath, nil, func(entry *filer_pb.Entry) error {
		calls++
		return increment(entry)
	})
	assert.Equal(t, codes.Unavailable, status.Code(err), "%v", err)
	assert.Equal(t, 1, calls)
	assert.Equal(t, 1, counterOf(fs))
}

// A catalog write outlives its client, but not its deadline, and has one when
// the request set none.
func TestWriteContextIsAlwaysLimited(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	writeCtx, done := WriteContext(ctx)
	defer done()
	_, limited := writeCtx.Deadline()
	assert.True(t, limited)
	assert.NoError(t, writeCtx.Err())

	deadline := time.Now().Add(time.Hour)
	ctx, cancel = context.WithDeadline(context.Background(), deadline)
	defer cancel()
	writeCtx, done = WriteContext(ctx)
	defer done()
	kept, _ := writeCtx.Deadline()
	assert.Equal(t, deadline, kept)
}
