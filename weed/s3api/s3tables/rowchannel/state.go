// Package rowchannel is the write-ahead log behind PutRows: a table
// incarnation's channel entry, its validated batches and the pages its ring
// of recent batch references is moved into. Every channel entry write is a
// durable compare-and-swap naming the table lock.
package rowchannel

import (
	"encoding/json"
	"errors"
	"fmt"
	"path"
	"slices"
	"time"

	"github.com/seaweedfs/seaweedfs/weed/s3api/s3tables"
)

// IngestRoot holds every table's private ingest directory, outside the
// client-visible bucket paths.
const IngestRoot = "/etc/s3tables/ingest"

const (
	channelName = "channel"
	batchesDir  = "batches"
	pagesDir    = "pages"
	// trimmedDir keeps the pages a trim removed for revokedRetention, so a
	// publication rerun after a lost reply still finds its reference.
	trimmedDir = "trimmed"

	stateVersion = 1
)

// The channel's admission states: open, closed by a fence at its epoch or
// by a disable, and deleting once its table's delete closed it.
const (
	StateOpen     = "open"
	StateClosed   = "closed"
	StateDeleting = "deleting"
)

// Defaults of a channel's limits.
const (
	DefaultRingCapacity       = 256
	DefaultMaxReservations    = 64
	DefaultMaxReservedBytes   = 4 << 30
	DefaultReservationTimeout = 5 * 60 // seconds
	MaxReservationTimeout     = 24 * 60 * 60
)

var (
	// ErrNotEnabled is a table with no channel entry.
	ErrNotEnabled = errors.New("row ingestion is not enabled for this table")
	// ErrThrottled is an admission refused because the ring or the
	// reservations are full; the caller answers 429.
	ErrThrottled = errors.New("the channel is full; retry later")
	// ErrClosed is a channel that does not admit in the generation the
	// request was validated for.
	ErrClosed = errors.New("the channel is not admitting rows")
	// ErrRevoked is a reservation revoked before its batch was published.
	ErrRevoked = errors.New("reservation revoked")
	// ErrInvalidState is a channel entry that cannot be decoded or does not
	// belong to the table.
	ErrInvalidState = errors.New("invalid channel state")
	// ErrPageMismatch is a page whose references do not match the ring.
	ErrPageMismatch = errors.New("page does not match the ring")
)

// Table names one table incarnation's channel.
type Table struct {
	Owner       string
	TableUUID   string
	Incarnation string
}

// TableOf is the channel of the table incarnation state records.
func TableOf(owner string, state s3tables.IngestState) Table {
	return Table{Owner: owner, TableUUID: state.TableUUID, Incarnation: state.Incarnation}
}

// Root is the table incarnation's private ingest directory.
func (t Table) Root() string {
	return path.Join(IngestRoot, t.Owner, t.TableUUID, t.Incarnation)
}

// LockName is the table lock every channel write names.
func (t Table) LockName() string {
	return s3tables.IngestState{TableUUID: t.TableUUID, Incarnation: t.Incarnation}.LockName()
}

func (t Table) batchesDir() string { return path.Join(t.Root(), batchesDir) }
func (t Table) pagesDir() string   { return path.Join(t.Root(), pagesDir) }
func (t Table) trimmedDir() string { return path.Join(t.Root(), trimmedDir) }

func (t Table) validate() error {
	for _, part := range []string{t.Owner, t.TableUUID, t.Incarnation} {
		if part == "" || part == "." || part == ".." || path.Base(part) != part {
			return fmt.Errorf("%w: table %q/%q/%q", ErrInvalidState, t.Owner, t.TableUUID, t.Incarnation)
		}
	}
	return nil
}

// Head is how far the channel has admitted: the last batch sequence and the
// rows and bytes admitted through it. It never decreases.
type Head struct {
	Sequence uint64 `json:"sequence"`
	Rows     uint64 `json:"rows"`
	Bytes    uint64 `json:"bytes"`
}

// BatchRef is a published batch.
type BatchRef struct {
	Sequence   uint64 `json:"sequence"`
	BatchID    string `json:"batchId"`
	Rows       uint64 `json:"rows"`
	Bytes      uint64 `json:"bytes"`
	SchemaID   int    `json:"schemaId"`
	SpecID     int    `json:"specId"`
	AdmittedNs int64  `json:"admittedNs"`
}

// Reservation is a batch ID reserved before its upload. Only the holder of
// Token publishes it, and only while it is still reserved.
type Reservation struct {
	BatchID    string `json:"batchId"`
	Token      string `json:"token"`
	Generation uint64 `json:"generation"`
	DeadlineNs int64  `json:"deadlineNs"`
	Bytes      uint64 `json:"bytes"`
	// After is the head sequence when it was reserved: the batch, once
	// published, has a later sequence.
	After uint64 `json:"after"`
}

// Limits bound a channel.
type Limits struct {
	RingCapacity       int    `json:"ringCapacity"`
	MaxReservations    int    `json:"maxReservations"`
	MaxReservedBytes   uint64 `json:"maxReservedBytes"`
	ReservationTimeout int64  `json:"reservationTimeoutSeconds"`
}

func (l Limits) withDefaults() Limits {
	if l.RingCapacity <= 0 {
		l.RingCapacity = DefaultRingCapacity
	}
	if l.MaxReservations <= 0 {
		l.MaxReservations = DefaultMaxReservations
	}
	if l.MaxReservedBytes == 0 {
		l.MaxReservedBytes = DefaultMaxReservedBytes
	}
	if l.ReservationTimeout <= 0 {
		l.ReservationTimeout = DefaultReservationTimeout
	}
	return l
}

// pageSize is how many of the oldest references one page takes.
func (l Limits) pageSize() int {
	return max(1, l.RingCapacity/4)
}

// abovePagingMark reports whether a ring of n references should be paged.
func (l Limits) abovePagingMark(n int) bool {
	return n > l.RingCapacity/2
}

// State is the channel entry's content.
type State struct {
	Version     int    `json:"version"`
	TableUUID   string `json:"tableUuid"`
	Incarnation string `json:"incarnation"`
	// State and Generation are where admission stands: a request validated
	// in one generation reserves and publishes only in it.
	State      string `json:"state"`
	Generation uint64 `json:"generation"`
	// Epoch is the catalog fence epoch the channel last took.
	Epoch uint64 `json:"epoch"`
	// DeletedFrom is the catalog path of the table whose delete set the
	// channel deleting.
	DeletedFrom string `json:"deletedFrom,omitempty"`
	Head        Head   `json:"head"`
	// PagedThrough is the last sequence moved from the ring into pages.
	PagedThrough uint64 `json:"pagedThrough"`
	// Collection and Replication place every batch and page.
	Collection   string        `json:"collection"`
	Replication  string        `json:"replication"`
	Limits       Limits        `json:"limits"`
	Reservations []Reservation `json:"reservations,omitempty"`
	Ring         []BatchRef    `json:"ring,omitempty"`
	// Revoked records the revoked reservations, the evidence that a batch
	// missing from the ring and its pages was never published, while their
	// uploads may still complete.
	Revoked []Revocation `json:"revoked,omitempty"`
}

// Revocation is a revoked reservation's batch ID and deadline.
type Revocation struct {
	BatchID    string `json:"batchId"`
	DeadlineNs int64  `json:"deadlineNs"`
}

// Admitted reports whether a batch was ever published, which is when the
// channel becomes visible.
func (s *State) Admitted() bool {
	return s.Head.Sequence > 0
}

func (s *State) reservedBytes() uint64 {
	var n uint64
	for _, r := range s.Reservations {
		n += r.Bytes
	}
	return n
}

func (s *State) reservation(batchID string) int {
	for i, r := range s.Reservations {
		if r.BatchID == batchID {
			return i
		}
	}
	return -1
}

const (
	// revokedRetention is how long past its deadline a revocation is kept:
	// longer than an upload outlives its reservation. A publication after
	// that is answered from complete pages, or fails.
	revokedRetention = time.Hour
	// maxRevokedKept bounds State.Revoked together with the reservations,
	// any of which may be revoked: a reservation that would pass it is
	// throttled, so no revocation is dropped before its retention.
	maxRevokedKept = 1024
)

func (s *State) revoked(batchID string) bool {
	return slices.ContainsFunc(s.Revoked, func(r Revocation) bool { return r.BatchID == batchID })
}

// pruneRevoked drops the revocations past their retention.
func (s *State) pruneRevoked(now time.Time) {
	s.Revoked = slices.DeleteFunc(s.Revoked, func(old Revocation) bool {
		return now.UnixNano()-old.DeadlineNs > int64(revokedRetention)
	})
}

func (s *State) ringRef(batchID string) (BatchRef, bool) {
	for _, ref := range s.Ring {
		if ref.BatchID == batchID {
			return ref, true
		}
	}
	return BatchRef{}, false
}

func (s *State) clone() *State {
	c := *s
	c.Reservations = append([]Reservation(nil), s.Reservations...)
	c.Ring = append([]BatchRef(nil), s.Ring...)
	c.Revoked = append([]Revocation(nil), s.Revoked...)
	return &c
}

func (s *State) encode() ([]byte, error) {
	return json.Marshal(s)
}

func decodeState(t Table, data []byte) (*State, error) {
	var s State
	if err := json.Unmarshal(data, &s); err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidState, err)
	}
	if s.Version != stateVersion {
		return nil, fmt.Errorf("%w: version %d", ErrInvalidState, s.Version)
	}
	if s.TableUUID != t.TableUUID || s.Incarnation != t.Incarnation {
		return nil, fmt.Errorf("%w: channel of %s.%s read for %s.%s", ErrInvalidState, s.TableUUID, s.Incarnation, t.TableUUID, t.Incarnation)
	}
	if err := s.checkRing(); err != nil {
		return nil, err
	}
	return &s, nil
}

// checkRing verifies that the ring holds consecutive sequences ending at
// the head and starting after the paged sequences.
func (s *State) checkRing() error {
	next := s.PagedThrough + 1
	for _, ref := range s.Ring {
		if ref.Sequence != next {
			return fmt.Errorf("%w: ring holds sequence %d where %d belongs", ErrInvalidState, ref.Sequence, next)
		}
		next++
	}
	if next-1 != s.Head.Sequence {
		return fmt.Errorf("%w: ring ends at %d, head at %d", ErrInvalidState, next-1, s.Head.Sequence)
	}
	return nil
}
