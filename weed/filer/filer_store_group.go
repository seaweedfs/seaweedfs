package filer

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/glog"
)

// FilerStoreGroup is the key of the filer group that a store belongs to.
const FilerStoreGroup = "filer.store.group"

// FilerStoreGroupValue is what the store has for a group. The default group,
// whose name is empty, needs a value too: an empty one is no value.
func FilerStoreGroupValue(filerGroup string) []byte {
	return []byte(strconv.Quote(filerGroup))
}

// FilerStoreGroupNames is the key of the names that the filer group of a store
// has had, a FilerGroupNames in JSON.
const FilerStoreGroupNames = "filer.store.group.names"

// FilerGroupNames tells when the group of a store got its name, and the names
// before. The chunks written under those are in collections named after them.
type FilerGroupNames struct {
	SinceNs int64              `json:"sinceNs,omitempty"` // zero: from before this was kept
	Former  []FormerFilerGroup `json:"former,omitempty"`
}

type FormerFilerGroup struct {
	FilerGroup string `json:"filerGroup"`
	SinceNs    int64  `json:"sinceNs,omitempty"`
	UntilNs    int64  `json:"untilNs"`
}

func ParseFilerGroupNames(value []byte) (names FilerGroupNames, err error) {
	if len(value) == 0 {
		return names, nil
	}
	if err = json.Unmarshal(value, &names); err != nil {
		err = fmt.Errorf("%s=%q: %w", FilerStoreGroupNames, value, err)
	}
	return
}

// Rename ends the time of a name. Filers that share a store do it one by one,
// with the same time.
func (names *FilerGroupNames) Rename(from string, atNs int64) {
	if names.SinceNs >= atNs {
		return
	}
	names.Former = append(names.Former, FormerFilerGroup{FilerGroup: from, SinceNs: names.SinceNs, UntilNs: atNs})
	names.SinceNs = atNs
}

// WasNamed tells whether one of the groups had this name at a time.
func WasNamed(former []FormerFilerGroup, filerGroup string, atNs int64) bool {
	return slices.ContainsFunc(former, func(f FormerFilerGroup) bool {
		return f.FilerGroup == filerGroup && f.SinceNs < atNs && atNs < f.UntilNs
	})
}

// startGroupNames notes when a new store got its group: another group may have
// had the name before, and its chunks are not of this store.
func startGroupNames(store FilerStore) error {
	value, err := json.Marshal(FilerGroupNames{SinceNs: time.Now().UnixNano()})
	if err != nil {
		return err
	}
	return store.KvPut(context.Background(), []byte(FilerStoreGroupNames), value)
}

// claimStoreForGroup keeps the filers of two groups apart that are set to use one
// store: they would show the same files, without the locks and events of one
// another, and put the chunks into other collections. A store without a group
// gets the one of its first filer, and claimed tells that this filer set it.
func (f *Filer) claimStoreForGroup(store FilerStore) (claimed bool, err error) {
	filerGroup := f.MasterClient.FilerGroup
	value, err := store.KvGet(context.Background(), []byte(FilerStoreGroup))
	if errors.Is(err, ErrKvNotFound) || err == nil && len(value) == 0 {
		if err = store.KvPut(context.Background(), []byte(FilerStoreGroup), FilerStoreGroupValue(filerGroup)); err != nil {
			return false, fmt.Errorf("set %s=%q: %w", FilerStoreGroup, filerGroup, err)
		}
		glog.V(0).Infof("the store belongs to filer group %q from now on", filerGroup)
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("read %s: %w", FilerStoreGroup, err)
	}
	owner, err := strconv.Unquote(string(value))
	if err != nil {
		return false, fmt.Errorf("%s=%q: %w", FilerStoreGroup, value, err)
	}
	if owner != filerGroup {
		return false, fmt.Errorf("the filer store belongs to filer group %q, but this filer is in %q: start it with -filerGroup=%s or on another store. To rename the group, run fs.group.rename in weed shell first", owner, filerGroup, owner)
	}
	return false, nil
}
