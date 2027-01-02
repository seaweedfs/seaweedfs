package weed_server

import (
	"encoding/hex"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestScopePosixLockOperationsUseReadWriteGrants(t *testing.T) {
	const key = scopePosixLockKeyPrefix + aliceWS + "/file"
	operations := []struct {
		name  string
		op    filer_pb.PosixLockOp
		write bool
	}{
		{name: "get lock", op: filer_pb.PosixLockOp_GET_LK},
		{name: "try lock", op: filer_pb.PosixLockOp_TRY_LOCK, write: true},
		{name: "unlock", op: filer_pb.PosixLockOp_UNLOCK, write: true},
		{name: "release posix owner", op: filer_pb.PosixLockOp_RELEASE_POSIX_OWNER, write: true},
		{name: "release flock owner", op: filer_pb.PosixLockOp_RELEASE_FLOCK_OWNER, write: true},
		{name: "keep alive", op: filer_pb.PosixLockOp_KEEP_ALIVE, write: true},
	}

	for _, tc := range operations {
		t.Run(tc.name, func(t *testing.T) {
			h := newScopeHarness(t)
			c := h.client(scopedToken("alice", time.Hour, nil, []string{aliceWS}))
			call := func() error {
				_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
					Key: key,
					Op:  tc.op,
					Lock: &filer_pb.PosixLockRange{
						Start: 1,
						End:   2,
					},
				})
				return err
			}
			if tc.write {
				expectScopeDenied(t, h, "PosixLock", "write operation under read-only prefix", call)
				return
			}
			expectScopeForwarded(t, h, "PosixLock", "GET_LK under read-only prefix", call)
		})

		t.Run(tc.name+" with write grant", func(t *testing.T) {
			h := newScopeHarness(t)
			c := h.client(scopedToken("alice", time.Hour, []string{aliceWS}, nil))
			expectScopeForwarded(t, h, "PosixLock", "operation under read-write prefix", func() error {
				_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
					Key: key,
					Op:  tc.op,
					Lock: &filer_pb.PosixLockRange{
						Start: 1,
						End:   2,
					},
				})
				return err
			})
		})
	}
}

func TestScopePosixLockHardLinkOperationsRequireWriteGrant(t *testing.T) {
	id, record := scopeLinkRecord(t)
	key := scopePosixLockKeyPrefix + "hl:" + hex.EncodeToString(id)

	readOnly := newScopeHarness(t)
	readOnly.fake.putKV(id, record)
	readOnlyClient := readOnly.client(scopedToken("alice", time.Hour, nil, []string{aliceWS}))
	expectScopeForwarded(t, readOnly, "PosixLock", "GET_LK on a known hard link with a read-only grant", func() error {
		_, err := readOnlyClient.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
			Key:  key,
			Op:   filer_pb.PosixLockOp_GET_LK,
			Lock: &filer_pb.PosixLockRange{},
		})
		return err
	})
	expectScopeDenied(t, readOnly, "PosixLock", "mutating a hard-link lock with only a read-only grant", func() error {
		_, err := readOnlyClient.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
			Key:  key,
			Op:   filer_pb.PosixLockOp_TRY_LOCK,
			Lock: &filer_pb.PosixLockRange{},
		})
		return err
	})

	write := newScopeHarness(t)
	write.fake.putKV(id, record)
	writeClient := write.client(scopedToken("alice", time.Hour, []string{aliceWS}, nil))
	expectScopeForwarded(t, write, "PosixLock", "mutating a hard-link lock with a write grant", func() error {
		_, err := writeClient.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
			Key:  key,
			Op:   filer_pb.PosixLockOp_TRY_LOCK,
			Lock: &filer_pb.PosixLockRange{},
		})
		return err
	})
}

// A refusal has a mount with -dlm.locks keep the lock to itself.
func TestScopePosixLockHardLinkThatCannotBeRead(t *testing.T) {
	id, record := scopeLinkRecord(t)
	h := newScopeHarness(t)
	h.fake.putKV(id, record)
	h.fake.setFindErr(errors.New("store is away"))
	c := h.client(scopedToken("alice", time.Hour, []string{aliceWS}, nil))
	_, err := c.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
		Key:  scopePosixLockKeyPrefix + "hl:" + hex.EncodeToString(id),
		Op:   filer_pb.PosixLockOp_UNLOCK,
		Lock: &filer_pb.PosixLockRange{},
	})
	if status.Code(err) != codes.Unavailable || h.fake.total() != 0 {
		t.Fatalf("got %v with %d calls let through, want Unavailable and none", err, h.fake.total())
	}
}

func scopeLinkRecord(t *testing.T) (id, record []byte) {
	t.Helper()
	id = filer.NewHardLinkId()
	record, err := (&filer.Entry{FullPath: "/buckets/t2/linked", HardLinkId: id, HardLinkCounter: 2}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatalf("encode link record: %v", err)
	}
	return id, record
}

// Stores keep entries next to key-value records, so a key that is no link gets
// one answer whether or not something is stored under it.
func TestScopePosixLockHardLinkIdOfSomethingElse(t *testing.T) {
	entryRecord, err := (&filer.Entry{FullPath: "/buckets/t2/file"}).EncodeAttributesAndChunks()
	if err != nil {
		t.Fatal(err)
	}
	_, otherLink := scopeLinkRecord(t)
	for name, tc := range map[string]struct {
		stored, missing string
		value           []byte
	}{
		"entry key":             {"/buckets/t2\x00file", "/buckets/t2\x00none", entryRecord},
		"entry key like an id":  {"/buckets/t2/abcd\x01", "/buckets/t2/efgh\x01", entryRecord},
		"record of another id":  {"/buckets/t2/abcd\x01", "/buckets/t2/efgh\x01", otherLink},
		"value that is no link": {"/buckets/t2/abcd\x01", "/buckets/t2/efgh\x01", []byte("value")},
	} {
		t.Run(name, func(t *testing.T) {
			h := newScopeHarness(t)
			h.fake.putKV([]byte(tc.stored), tc.value)
			client := h.client(scopedToken("alice", time.Hour, nil, []string{aliceWS}))
			answer := func(id string) string {
				key := scopePosixLockKeyPrefix + "hl:" + hex.EncodeToString([]byte(id))
				_, err := client.PosixLock(scopeCtx(t), &filer_pb.PosixLockRequest{
					Key:  key,
					Op:   filer_pb.PosixLockOp_GET_LK,
					Lock: &filer_pb.PosixLockRange{},
				})
				if status.Code(err) != codes.PermissionDenied {
					t.Errorf("%q: got %v, want a refusal", id, err)
				}
				return strings.ReplaceAll(status.Convert(err).Message(), hex.EncodeToString([]byte(id)), "ID")
			}
			if stored, missing := answer(tc.stored), answer(tc.missing); stored != missing {
				t.Errorf("stored key is answered %q, missing one %q", stored, missing)
			}
		})
	}
}
