package lock_manager

import (
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/pb"
	"github.com/stretchr/testify/require"
)

func newSingleDLM(t *testing.T) *DistributedLockManager {
	t.Helper()
	dlm := NewDistributedLockManager("primary:8888")
	dlm.LockRing.SetSnapshot([]pb.ServerAddress{dlm.Host}, 1)
	return dlm
}

// withLockRan reports whether WithLock ran fn, and its error.
func withLockRan(dlm *DistributedLockManager, key, token string) (bool, pb.ServerAddress, error) {
	ran := false
	movedTo, err := dlm.WithLock(key, token, func() { ran = true })
	return ran, movedTo, err
}

func TestDLM_WithLockChecksAcquisition(t *testing.T) {
	dlm := newSingleDLM(t)
	expires := time.Now().Add(time.Minute).UnixNano()
	_, token, _, _, err := dlm.LockWithTimeout("key", expires, "", "alice")
	require.NoError(t, err)
	_, renewed, _, _, err := dlm.LockWithTimeout("key", expires, token, "alice")
	require.NoError(t, err)
	require.NotEqual(t, token, renewed)

	for name, presented := range map[string]string{"current": renewed, "renewed away": token} {
		ran, _, err := withLockRan(dlm, "key", presented)
		require.NoError(t, err, name)
		require.True(t, ran, name)
	}
	for name, tc := range map[string]struct {
		key, token string
		want       error
	}{
		"unknown lock":        {"other", renewed, LockNotFound},
		"another acquisition": {"key", "other-id/secret", LockErrorTokenMismatch},
		"no token":            {"key", "", LockErrorTokenMismatch},
	} {
		ran, _, err := withLockRan(dlm, tc.key, tc.token)
		require.ErrorIs(t, err, tc.want, name)
		require.False(t, ran, name)
	}

	_, err = dlm.Unlock("key", renewed)
	require.NoError(t, err)
	ran, _, err := withLockRan(dlm, "key", renewed)
	require.ErrorIs(t, err, LockNotFound, "released")
	require.False(t, ran)
}

func TestDLM_WithLockRefusesExpiredAndRegranted(t *testing.T) {
	dlm := newSingleDLM(t)
	_, token, _, _, err := dlm.LockWithTimeout("key", time.Now().Add(50*time.Millisecond).UnixNano(), "", "alice")
	require.NoError(t, err)
	time.Sleep(100 * time.Millisecond)
	ran, _, err := withLockRan(dlm, "key", token)
	require.ErrorIs(t, err, LockNotFound, "expired")
	require.False(t, ran)

	_, _, _, _, err = dlm.LockWithTimeout("key", time.Now().Add(time.Minute).UnixNano(), "", "bob")
	require.NoError(t, err)
	ran, _, err = withLockRan(dlm, "key", token)
	require.ErrorIs(t, err, LockErrorTokenMismatch, "granted to another holder")
	require.False(t, ran)
}

// A lease that runs out while a write holds it cannot be granted to another
// holder until the write returns; the stale holder's next write is refused.
func TestDLM_WithLockHoldsExpiryAndRenewal(t *testing.T) {
	dlm := newSingleDLM(t)
	waiting := make(chan string, 4)
	dlm.onMutationWait = func(key string) { waiting <- key }
	lease := 300 * time.Millisecond
	_, token, _, _, err := dlm.LockWithTimeout("key", time.Now().Add(lease).UnixNano(), "", "alice")
	require.NoError(t, err)

	type grant struct {
		token string
		err   error
	}
	renewal, takeover := make(chan grant, 1), make(chan grant, 1)
	_, err = dlm.WithLock("key", token, func() {
		go func() {
			_, renewed, _, _, err := dlm.LockWithTimeout("key", time.Now().Add(time.Minute).UnixNano(), token, "alice")
			renewal <- grant{renewed, err}
		}()
		<-waiting
		time.Sleep(lease)
		go func() {
			_, granted, _, _, err := dlm.LockWithTimeout("key", time.Now().Add(time.Minute).UnixNano(), "", "bob")
			takeover <- grant{granted, err}
		}()
		<-waiting
		select {
		case <-renewal:
			t.Error("a renewal completed inside the write")
		case <-takeover:
			t.Error("the lease was granted again inside the write")
		case <-time.After(100 * time.Millisecond):
		}
	})
	require.NoError(t, err)

	first, second := <-renewal, <-takeover
	// The gate admits either waiter first. The renewal of an expired lease
	// fails; a renewal that follows the new grant mismatches it.
	if first.err == nil {
		t.Fatalf("an expired lease was renewed: %+v", first)
	}
	require.NoError(t, second.err)
	require.NotEmpty(t, second.token)
	ran, _, err := withLockRan(dlm, "key", token)
	require.ErrorIs(t, err, LockErrorTokenMismatch)
	require.False(t, ran)
	ran, _, err = withLockRan(dlm, "key", second.token)
	require.NoError(t, err)
	require.True(t, ran)
}

func TestDLM_WithLockRenewalWaitsForWrite(t *testing.T) {
	dlm := newSingleDLM(t)
	waiting := make(chan string, 1)
	dlm.onMutationWait = func(key string) { waiting <- key }
	_, token, _, _, err := dlm.LockWithTimeout("key", time.Now().Add(time.Minute).UnixNano(), "", "alice")
	require.NoError(t, err)

	renewed := make(chan string, 1)
	wrote := false
	_, err = dlm.WithLock("key", token, func() {
		go func() {
			_, next, _, _, err := dlm.LockWithTimeout("key", time.Now().Add(time.Minute).UnixNano(), token, "alice")
			if err != nil {
				next = ""
			}
			renewed <- next
		}()
		<-waiting
		select {
		case <-renewed:
			t.Error("the renewal completed inside the write")
		case <-time.After(50 * time.Millisecond):
		}
		wrote = true
	})
	require.NoError(t, err)
	require.True(t, wrote)
	next := <-renewed
	require.NotEmpty(t, next)
	for _, presented := range []string{token, next} {
		ran, _, err := withLockRan(dlm, "key", presented)
		require.NoError(t, err)
		require.True(t, ran)
	}
}

func TestDLM_WithLockRefusesOffPrimaryAndDuringHandoff(t *testing.T) {
	dlm := newSingleDLM(t)
	expires := time.Now().Add(time.Minute).UnixNano()
	_, token, _, _, err := dlm.LockWithTimeout("key", expires, "", "alice")
	require.NoError(t, err)
	target := NewDistributedLockManager("target:8888")

	moveAway(t, dlm, "key", false)
	dlm.TransferFn = func(_ pb.ServerAddress, lock *Lock) error {
		target.InsertLock(lock.Key, lock.ExpiredAtNs, lock.Token, lock.PrevToken, lock.Owner, lock.Generation, lock.Seq)
		return errors.New("acknowledgement lost")
	}
	ran, _, err := withLockRan(dlm, "key", token)
	require.ErrorIs(t, err, LockHandoffPending, "a write off the primary hands the lease on first")
	require.False(t, ran)

	// Back on the old ring the frozen copy refuses, like a renewal would.
	dlm.LockRing.SetSnapshot([]pb.ServerAddress{dlm.Host}, dlm.LockRing.Version()+1)
	ran, _, err = withLockRan(dlm, "key", token)
	require.ErrorIs(t, err, LockHandoffPending)
	require.False(t, ran)

	other := newSingleDLM(t)
	_, otherToken, _, _, err := other.LockWithTimeout("key", expires, "", "alice")
	require.NoError(t, err)
	moveAway(t, other, "key", false)
	primary := other.LockRing.GetPrimary("key")
	other.TransferFn = func(pb.ServerAddress, *Lock) error { return nil }
	ran, movedTo, err := withLockRan(other, "key", otherToken)
	require.NoError(t, err)
	require.Equal(t, primary, movedTo)
	require.False(t, ran, "a filer that is not the primary must not apply the write")
}
