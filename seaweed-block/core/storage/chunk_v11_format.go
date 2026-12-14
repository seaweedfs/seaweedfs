package storage

import "errors"

// chunkFormatLevelTestFloor, set by this package's tests only, raises the
// format level every attach runs at (withV11Format, and the package's v1.1
// mode). Production attaches run at their config's FormatLevel.
var chunkFormatLevelTestFloor uint8

// attachLevelV11 says whether an attach at level runs the v1.1 format from
// the start (level 1: it may raise the volume's format, FormatGate's
// Upgrade1). At level 0 the attach decides after reading HEAD
// (levelZeroFormat): the level only decides whether an attach may RAISE a
// volume's format, and a format never goes down.
func attachLevelV11(level uint8) bool { return attachLevel(level) >= 1 }

// attachLevel is the format level an attach runs at: its config's, raised
// by this package's tests only (chunkFormatLevelTestFloor).
func attachLevel(level uint8) uint8 {
	return max(level, chunkFormatLevelTestFloor)
}

// levelZeroFormat is a level-0 attach's format once it read HEAD: over a
// version-1 HEAD the volume is already v1.1, so it runs v1.1 (behind: the
// assigned level lags the volume; the store is upgraded if it is not yet,
// which raises no volume's format); over a version-0 HEAD a store already
// marked v1.1 is refused (serving it would write a version-1 HEAD at level
// 0, or downgrade the store); otherwise v1.0. Never max(level, marker).
func levelZeroFormat(headV11, marked bool) (v11, behind bool, err error) {
	switch {
	case headV11:
		return true, true, nil
	case marked:
		return false, false, ErrFormatLevelBehindStore
	default:
		return false, false, nil
	}
}

// ErrHeadFormatUnsupported refuses a v1.1 attach whose remote cannot take
// the HEAD format (it is no ChunkHeadFormatter): it would write v1.0 HEADs
// over a v1.1 store.
var ErrHeadFormatUnsupported = errors.New("storage: head_format_unsupported: the remote cannot write the v1.1 HEAD format the attach runs")

// ErrFormatLevelBehindStore refuses an attach at level 0 of a store already
// upgraded to v1.1 whose HEAD is still version 0: serving it would write a
// version-1 HEAD at level 0, or downgrade the store, and both are refused.
// An attach at level 1 opens it normally.
var ErrFormatLevelBehindStore = errors.New("storage: format_level_behind_store: the store is on the v1.1 format, its HEAD is not, and the assigned format level is 0")

// ChunkHeadFormatter is a remote whose HEAD format follows the attach: the
// layer sets the write format and its format level once at attach, before
// any HEAD write (a layer on the v1.0 format writes a v1.0 HEAD, one on v1.1
// a v1.1 HEAD; the level is what the HEAD write guard checks), and asks
// whether the HEAD it read at attach is already version 1. SetHeadFormat
// reports whether the remote takes the format: a wrapper over a remote that
// cannot write a v1.1 HEAD answers false, and a v1.1 attach then refuses.
type ChunkHeadFormatter interface {
	SetHeadFormat(v11 bool, level uint8) bool
	HeadV11() bool
}
