package storage

import "errors"

// chunkFormatLevelTestFloor, set by this package's tests only, raises the
// format level every attach runs at (withV11Format, and the package's v1.1
// mode). Production attaches run at their config's FormatLevel.
var chunkFormatLevelTestFloor uint8

// attachFormat is an attach's format decision from its level and the store's
// marker. The level only decides whether the attach may RAISE a volume's
// format (FormatGate's Upgrade1, only at level 1); a format never goes down.
// At level 0 a store already marked v1.1 runs v1.1, but only over a HEAD
// already at version 1 (checkHead: the attach confirms it after reading
// HEAD); never max(level, marker).
func attachFormat(level uint8, marked bool) (v11, checkHead bool) {
	if chunkFormatLevelTestFloor > level {
		level = chunkFormatLevelTestFloor
	}
	switch {
	case level >= 1:
		return true, false
	case !marked:
		return false, false
	default:
		return true, true
	}
}

// ErrFormatLevelBehindStore refuses an attach at level 0 of a store already
// upgraded to v1.1 whose HEAD is still version 0: serving it would write a
// version-1 HEAD at level 0, or downgrade the store, and both are refused.
// An attach at level 1 opens it normally.
var ErrFormatLevelBehindStore = errors.New("storage: format_level_behind_store: the store is on the v1.1 format, its HEAD is not, and the assigned format level is 0")

// ChunkHeadFormatter is a remote whose HEAD format follows the attach: the
// layer sets the write format once at attach, before any HEAD write (a layer
// on the v1.0 format writes a v1.0 HEAD, one on v1.1 a v1.1 HEAD), and asks
// whether the HEAD it read at attach is already version 1.
type ChunkHeadFormatter interface {
	SetHeadFormatV11(v11 bool)
	HeadV11() bool
}
