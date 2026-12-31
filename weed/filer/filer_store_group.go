package filer

import (
	"context"
	"errors"
	"fmt"
	"strconv"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// FilerStoreGroup is the key of the filer group that a store belongs to.
const FilerStoreGroup = "filer.store.group"

// FilerStoreGroupValue is what the store has for a group. The default group,
// whose name is empty, needs a value too: an empty one is no value.
func FilerStoreGroupValue(filerGroup string) []byte {
	return []byte(strconv.Quote(filerGroup))
}

// claimStoreForGroup keeps the filers of two groups apart that are set to use one
// store: they would show the same files, without the locks and events of one
// another, and put the chunks into other collections. A store without a group
// gets the one of its first filer.
func (f *Filer) claimStoreForGroup(store FilerStore) error {
	filerGroup := f.MasterClient.FilerGroup
	value, err := store.KvGet(context.Background(), []byte(FilerStoreGroup))
	if errors.Is(err, ErrKvNotFound) || err == nil && len(value) == 0 {
		if err = store.KvPut(context.Background(), []byte(FilerStoreGroup), FilerStoreGroupValue(filerGroup)); err != nil {
			return fmt.Errorf("set %s=%q: %w", FilerStoreGroup, filerGroup, err)
		}
		glog.V(0).Infof("the store belongs to filer group %q from now on", filerGroup)
		return nil
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", FilerStoreGroup, err)
	}
	owner, err := strconv.Unquote(string(value))
	if err != nil {
		return fmt.Errorf("%s=%q: %w", FilerStoreGroup, value, err)
	}
	if owner != filerGroup {
		return fmt.Errorf("the filer store belongs to filer group %q, but this filer is in %q: start it with -filerGroup=%s or on another store. To rename the group, run fs.group.rename in weed shell first", owner, filerGroup, owner)
	}
	return nil
}
