package redis3

import (
	"context"
	"fmt"
	"time"

	redsync "github.com/go-redsync/redsync/v4"
	"github.com/redis/go-redis/v9"
	"github.com/seaweedfs/seaweedfs/weed/filer"
	"github.com/seaweedfs/seaweedfs/weed/glog"
	"github.com/seaweedfs/seaweedfs/weed/util"
)

const maxNameBatchSizeLimit = 1000000

// insertChild adds name to the list at key. A non-nil write runs under the
// list's lock once the name is listed, so no removeChild of the name runs
// between the two.
func insertChild(ctx context.Context, redisStore *UniversalRedis3Store, key string, name string, write func() error) (err error) {

	// lock and unlock
	mutex := redisStore.redsync.NewMutex(key + "lock")
	if err := mutex.Lock(); err != nil {
		return fmt.Errorf("lock %s: %v", key, err)
	}
	relist := false
	defer func() {
		if !relist {
			mutex.Unlock()
		} else if relistErr := unlockOrRelist(ctx, redisStore, mutex, key, name); err == nil {
			err = relistErr
		}
	}()

	client := redisStore.Client
	data, err := client.Get(ctx, key).Result()
	if err != nil {
		if err != redis.Nil {
			return fmt.Errorf("read %s: %v", key, err)
		}
	}
	store := newSkipListElementStore(key, client)
	nameList := LoadItemList([]byte(data), key, client, store, maxNameBatchSizeLimit)

	relist = true
	if err := nameList.WriteName(name); err != nil {
		glog.ErrorfCtx(ctx, "add %s %s: %v", key, name, err)
		return err
	}

	if nameList.HasChanges() {
		if err := client.Set(ctx, key, nameList.ToBytes(), 0).Err(); err != nil {
			return err
		}
	}

	if write != nil {
		return write()
	}
	return nil
}

// unlockOrRelist releases mutex after a change to name's listing or value, or a
// check of its value, made under it. If the lock's lease ran out first, another
// filer may have changed the list in between and dropped name, so name is
// listed again: the next listing removes a name without a value, but nothing
// lists a value whose name is missing.
func unlockOrRelist(ctx context.Context, redisStore *UniversalRedis3Store, mutex *redsync.Mutex, key string, name string) error {
	if held, err := mutex.Unlock(); held && err == nil {
		return nil
	}
	return util.Retry("relist "+key+" "+name, func() error {
		return insertChild(ctx, redisStore, key, name, nil)
	})
}

// removeChild removes name from the list at key. A non-nil keep runs under the
// list's lock, so no insertChild of the name runs during it, and a true from it
// leaves the name in place.
func removeChild(ctx context.Context, redisStore *UniversalRedis3Store, key string, name string, keep func() (bool, error)) (err error) {

	// lock and unlock
	mutex := redisStore.redsync.NewMutex(key + "lock")
	if err := mutex.Lock(); err != nil {
		return fmt.Errorf("lock %s: %v", key, err)
	}
	relist := false
	defer func() {
		if !relist {
			mutex.Unlock()
		} else if relistErr := unlockOrRelist(ctx, redisStore, mutex, key, name); err == nil {
			err = relistErr
		}
	}()

	if keep != nil {
		if kept, err := keep(); err != nil || kept {
			return err
		}
		relist = true
	}

	client := redisStore.Client
	data, err := client.Get(ctx, key).Result()
	if err != nil {
		if err != redis.Nil {
			return fmt.Errorf("read %s: %v", key, err)
		}
	}
	store := newSkipListElementStore(key, client)
	nameList := LoadItemList([]byte(data), key, client, store, maxNameBatchSizeLimit)

	if err := nameList.DeleteName(name); err != nil {
		return err
	}
	if !nameList.HasChanges() {
		// Nothing to remove. If the list is empty anyway, its header outlived the
		// removal of the last name - a delete that failed here before - so take it
		// now rather than leaving the key behind for good.
		if nameList.IsEmpty() {
			return client.Del(ctx, key).Err()
		}
		return nil
	}

	// An emptied list reads the same as no list at all, and keeping the header would
	// leave a key behind for every directory that is emptied.
	if nameList.IsEmpty() {
		return client.Del(ctx, key).Err()
	}

	if err := client.Set(ctx, key, nameList.ToBytes(), 0).Err(); err != nil {
		return err
	}

	return nil
}

func removeChildren(ctx context.Context, redisStore *UniversalRedis3Store, key string, onDeleteFn func(name string) error) error {

	// lock and unlock
	mutex := redisStore.redsync.NewMutex(key + "lock")
	if err := mutex.Lock(); err != nil {
		return fmt.Errorf("lock %s: %v", key, err)
	}
	defer mutex.Unlock()

	client := redisStore.Client
	data, err := client.Get(ctx, key).Result()
	if err != nil {
		if err != redis.Nil {
			return fmt.Errorf("read %s: %v", key, err)
		}
	}
	store := newSkipListElementStore(key, client)
	nameList := LoadItemList([]byte(data), key, client, store, maxNameBatchSizeLimit)

	var deleteErr error
	extendAt := time.Now().Add(time.Until(mutex.Until()) / 2)
	if err = nameList.ListNames("", func(name string) bool {
		if time.Now().After(extendAt) {
			if deleteErr = extendLock(mutex, key); deleteErr != nil {
				return false
			}
			extendAt = time.Now().Add(time.Until(mutex.Until()) / 2)
		}
		if deleteErr = onDeleteFn(name); deleteErr != nil {
			glog.ErrorfCtx(ctx, "delete %s child %s: %v", key, name, deleteErr)
			return false
		}
		return true
	}); err != nil {
		return err
	}
	if deleteErr != nil {
		return deleteErr
	}

	// a name added after the lock was lost would go with the list
	if err = extendLock(mutex, key); err != nil {
		return err
	}
	if err = nameList.RemoteAllListElement(); err != nil {
		return err
	}

	// before the lock is released: the list may get a new name right after
	return client.Del(ctx, key).Err()
}

func extendLock(mutex *redsync.Mutex, key string) error {
	if held, err := mutex.Extend(); err != nil || !held {
		return fmt.Errorf("lost the lock of %s: %v", key, err)
	}
	return nil
}

func hasChild(ctx context.Context, redisStore *UniversalRedis3Store, key string, name string) (bool, error) {
	client := redisStore.Client
	data, err := client.Get(ctx, key).Result()
	if err != nil {
		if err != redis.Nil {
			return false, fmt.Errorf("read %s: %v", key, err)
		}
	}
	store := newSkipListElementStore(key, client)
	nameList := LoadItemList([]byte(data), key, client, store, maxNameBatchSizeLimit)
	return nameList.ContainsName(name)
}

func listChildren(ctx context.Context, redisStore *UniversalRedis3Store, key string, startFileName string, eachFn func(name string) bool) error {
	client := redisStore.Client
	data, err := client.Get(ctx, key).Result()
	if err != nil && err != redis.Nil && redisStore.replicaClient != nil && filer.IsReplicaRead(ctx) {
		// a listing that may lag is still served while the master is unreachable
		client = redisStore.replicaClient
		data, err = client.Get(ctx, key).Result()
	}
	if err != nil {
		if err != redis.Nil {
			return fmt.Errorf("read %s: %v", key, err)
		}
	}
	store := newSkipListElementStore(key, client)
	nameList := LoadItemList([]byte(data), key, client, store, maxNameBatchSizeLimit)

	if err = nameList.ListNames(startFileName, func(name string) bool {
		return eachFn(name)
	}); err != nil {
		return err
	}

	return nil

}
