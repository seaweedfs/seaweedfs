package frontend

// WriteThrougher is an optional part of a Backend: it says whether the volume
// has a volatile write cache.
type WriteThrougher interface {
	// WriteThrough reports whether a write that succeeds is as durable as
	// after a Sync. It does not change while the volume serves.
	WriteThrough() bool
}

// WritesThrough reports whether b completes a write only once it is durable.
// The guest is then told that the volume has no volatile write cache.
func WritesThrough(b Backend) bool {
	w, ok := b.(WriteThrougher)
	return ok && w.WriteThrough()
}
