package frontend

import "context"

// ByteRange is a part of a volume.
type ByteRange struct{ Offset, Length uint64 }

// DiscardLimit is the most that one discard may name, in bytes, all its ranges
// together.
const DiscardLimit = 32 << 20

// Discarder is an optional part of a Backend: the guest says that it does not
// need the content of some ranges any more.
type Discarder interface {
	// DiscardUnit is the size in bytes of the aligned pieces that a discard
	// gives back, or 0 when this backend takes no discard.
	DiscardUnit() uint32
	// Discard makes every whole piece inside ranges read as zeros, and leaves
	// the rest of them as it is. It is a write: it passes the same doors, also
	// when there is nothing to write. After an error some pieces may be zero.
	// The caller has checked the ranges and DiscardLimit.
	Discard(ctx context.Context, ranges []ByteRange) error
}
