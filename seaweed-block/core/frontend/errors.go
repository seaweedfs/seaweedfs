package frontend

import "errors"

// ErrStalePrimary is returned by Backend.Read / Backend.Write
// when the current projection lineage no longer matches the
// backend's Identity (sketch §7). Every operation re-reads the
// projection; open-time validation alone is insufficient.
var ErrStalePrimary = errors.New("frontend: stale primary lineage")

// ErrEffectUncertain is joined to a refusal that came after the operation may
// have taken effect. ErrStalePrimary alone refuses before any effect, so a
// session may repeat that operation on a reopened backend; with this one beside
// it, it must not.
var ErrEffectUncertain = errors.New("frontend: the operation may have taken effect")

// ErrNotReady is returned by Provider.Open when the projection
// never reports healthy before the context deadline, and by a Backend
// while local recovery or chunk attachment is not yet operational.
var ErrNotReady = errors.New("frontend: volume not ready")

// ErrBackendClosed is returned by Backend.Read / Backend.Write
// after Backend.Close has been invoked.
var ErrBackendClosed = errors.New("frontend: backend closed")

// ErrBackendBusy is a transient local admission timeout. Retry may succeed;
// it must not be used for a sticky persistence or integrity fault.
var ErrBackendBusy = errors.New("frontend: backend temporarily busy")
