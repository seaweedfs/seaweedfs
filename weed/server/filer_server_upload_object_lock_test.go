package weed_server

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/operation"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
	"github.com/seaweedfs/seaweedfs/weed/util"
	"github.com/stretchr/testify/require"
)

// hookedBody calls onRead before its first byte is read.
type hookedBody struct {
	io.Reader
	once   sync.Once
	onRead func()
}

func (b *hookedBody) Read(p []byte) (int, error) {
	b.once.Do(b.onRead)
	return b.Reader.Read(p)
}

// An entry that comes under Object Lock while the body of an upload is read is
// not replaced, if the upload asks for that.
func TestUploadRefusesEntryLockedDuringItsBody(t *testing.T) {
	until := func(d time.Duration) []byte { return []byte(strconv.FormatInt(time.Now().Add(d).Unix(), 10)) }
	retained := func(d time.Duration) map[string][]byte {
		return map[string][]byte{s3_constants.ExtObjectLockModeKey: []byte(s3_constants.RetentionModeCompliance), s3_constants.ExtRetentionUntilDateKey: until(d)}
	}
	held := map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
	for _, tc := range []struct {
		name     string
		query    string
		absent   bool // before the upload
		extended map[string][]byte
		want     int
	}{
		{name: "legal hold", query: "?refuseObjectLocked=true", extended: held, want: http.StatusForbidden},
		{name: "retention", query: "?refuseObjectLocked=true", extended: retained(time.Hour), want: http.StatusForbidden},
		{name: "new file with retention", query: "?refuseObjectLocked=true", absent: true, extended: retained(time.Hour), want: http.StatusForbidden},
		{name: "append", query: "?op=append&refuseObjectLocked=true", extended: held, want: http.StatusForbidden},
		{name: "retention is over", query: "?refuseObjectLocked=true", extended: retained(-time.Hour), want: http.StatusCreated},
		{name: "no lock", query: "?refuseObjectLocked=true", want: http.StatusCreated},
		{name: "not asked for", extended: held, want: http.StatusCreated},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const p = "/dir/f"
			store := newRenameTestStore()
			fs := &FilerServer{
				filer:          newRenameTestFiler(t, store),
				option:         &FilerOption{MaxMB: 1, SaveToFilerLimit: 1 << 10},
				entryLockTable: util.NewLockTable[util.FullPath](),
			}
			put := func(extended map[string][]byte) {
				e := newFileEntry(p, 7)
				e.Content, e.FileSize, e.Extended = []byte("old"), 3, extended
				require.NoError(t, store.InsertEntry(t.Context(), e))
			}
			if !tc.absent {
				put(nil)
			}
			body := &hookedBody{Reader: strings.NewReader("new data"), onRead: func() { put(tc.extended) }}
			recorder := httptest.NewRecorder()
			fs.autoChunk(t.Context(), recorder, httptest.NewRequest(http.MethodPut, p+tc.query, body), -1, &operation.StorageOption{})
			require.Equal(t, tc.want, recorder.Code, recorder.Body.String())
			stored, err := store.FindEntry(t.Context(), p)
			require.NoError(t, err)
			if tc.want == http.StatusForbidden {
				require.Equal(t, "old", string(stored.Content))
				require.Equal(t, tc.extended, stored.Extended)
			} else {
				require.Equal(t, "new data", string(stored.Content))
			}
		})
	}
}

// With several filers the write owner of the path decides, as it stores the lock.
func TestUploadRefusesEntryLockedAtItsWriteOwner(t *testing.T) {
	for _, locked := range []bool{false, true} {
		t.Run(strconv.FormatBool(locked), func(t *testing.T) {
			c := newTwoFilers(t)
			sharedWriteRing(c)
			p := c.keyOwnedBy(t, c.addrB, c.addrB)
			old := newFileEntry(string(p), 7)
			old.FileSize, old.Chunks = 3, []*filer_pb.FileChunk{{FileId: "3,01", Size: 3}}
			require.NoError(t, c.store.InsertEntry(t.Context(), old))
			reached := 0
			c.callsB.onForwardedWrite(func() {
				reached++
				if locked {
					withHold := old.ShallowClone()
					withHold.Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
					_ = c.store.InsertEntry(context.Background(), withHold)
				}
			})
			r := httptest.NewRequest(http.MethodPut, string(p)+"?refuseObjectLocked=true", nil)
			_, err, uncommitted := c.fsA.saveMetaData(t.Context(), r, p.Name(), "", &operation.StorageOption{}, 4, nil, []*filer_pb.FileChunk{{FileId: "3,02", Size: 3}}, 3, nil)
			require.Equal(t, 1, reached)
			stored, findErr := c.store.FindEntry(t.Context(), p)
			require.NoError(t, findErr)
			if !locked {
				require.NoError(t, err)
				require.Equal(t, "3,02", stored.Chunks[0].GetFileIdString())
				return
			}
			require.EqualError(t, err, "operation not permitted")
			require.Equal(t, "3,01", stored.Chunks[0].GetFileIdString())
			require.Len(t, uncommitted, 1, "the new chunk is given back")
		})
	}
}

// A filer with its own store answers a transaction that is only a condition from
// the entry of the write owner.
func TestConditionIsCheckedAtTheWriteOwner(t *testing.T) {
	c := newTwoFilers(t)
	own := newRenameTestFiler(t, newRenameTestStore())
	own.Dlm = c.fsA.filer.Dlm
	c.fsA.filer = own
	sharedWriteRing(c)
	p := c.keyOwnedBy(t, c.addrB, c.addrB)
	stored := newFileEntry(string(p), 7)
	stored.Extended = map[string][]byte{"id": []byte("mine")}
	require.NoError(t, c.store.InsertEntry(t.Context(), stored))
	for id, want := range map[string]filer_pb.FilerError{"mine": filer_pb.FilerError_PRECONDITION_FAILED, "other": filer_pb.FilerError_OK} {
		resp, err := c.fsA.ObjectTransaction(t.Context(), &filer_pb.ObjectTransactionRequest{
			LockKey:  string(p),
			RouteKey: entryRouteKey(p),
			Condition: &filer_pb.WriteCondition{Clauses: []*filer_pb.WriteCondition_Clause{{
				Kind: filer_pb.WriteCondition_IF_EXTENDED_NOT_EQUAL, ExtKey: "id", ExtValue: id,
			}}},
		})
		require.NoError(t, err)
		require.Equal(t, want, resp.ErrorCode, id)
	}
}

// handedOverStore refuses the first insert, as the copy of a bucket that got
// another owner does, after calling onRefusal.
type handedOverStore struct {
	*renameTestStore
	once      sync.Once
	onRefusal func()
}

func (s *handedOverStore) InsertEntry(ctx context.Context, entry *filer.Entry) (err error) {
	s.once.Do(func() {
		s.onRefusal()
		err = filer.ErrFollowsLog
	})
	if err != nil {
		return err
	}
	return s.renameTestStore.InsertEntry(ctx, entry)
}

// An upload whose bucket is handed over when it is stored is checked again at
// the new owner.
func TestUploadAfterHandoverChecksObjectLock(t *testing.T) {
	for _, locked := range []bool{false, true} {
		t.Run(strconv.FormatBool(locked), func(t *testing.T) {
			const p = "/dir/f"
			store := &handedOverStore{renameTestStore: newRenameTestStore()}
			require.NoError(t, store.renameTestStore.InsertEntry(t.Context(), newDirectoryEntry("/dir", 2)))
			store.onRefusal = func() {
				if locked {
					held := newFileEntry(p, 7)
					held.Extended = map[string][]byte{s3_constants.ExtLegalHoldKey: []byte(s3_constants.LegalHoldOn)}
					_ = store.renameTestStore.InsertEntry(context.Background(), held)
				}
			}
			fs := &FilerServer{
				filer:          newRenameTestFiler(t, store),
				option:         &FilerOption{},
				entryLockTable: util.NewLockTable[util.FullPath](),
			}
			r := httptest.NewRequest(http.MethodPut, p+"?refuseObjectLocked=true", nil)
			_, err, _ := fs.saveMetaData(t.Context(), r, "f", "", &operation.StorageOption{}, 4, nil, nil, 3, []byte("new"))
			stored, findErr := store.FindEntry(t.Context(), p)
			require.NoError(t, findErr)
			if locked {
				require.EqualError(t, err, "operation not permitted")
				require.Empty(t, stored.Content)
				return
			}
			require.NoError(t, err)
			require.Equal(t, "new", string(stored.Content))
		})
	}
}
