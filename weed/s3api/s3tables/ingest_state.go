package s3tables

import (
	"encoding/json"
	"errors"
	"fmt"

	"github.com/google/uuid"
	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
	"github.com/seaweedfs/seaweedfs/weed/s3api/s3_constants"
)

// ExtendedKeyIngest holds a table's IngestState. A table gets one when its
// record is created, or on its first write after that for an older table.
const ExtendedKeyIngest = s3_constants.ExtS3TablesPrefix + "ingest"

// FenceState is where a table's closing handshake stands.
type FenceState string

const (
	FenceOpen      FenceState = "open"
	FenceClosing   FenceState = "closing"
	FenceReleasing FenceState = "releasing"
)

// Fence is the catalog side of the closing handshake: State at Epoch. An
// attempt takes a new epoch, so a delayed requester cannot act on a later
// attempt's fence. A closing or releasing fence names its Requester, the
// DeadlineNs after which anyone may abort it, and the Token of the
// acquisition that wrote it.
type Fence struct {
	State      FenceState `json:"state"`
	Epoch      uint64     `json:"epoch"`
	Requester  string     `json:"requester,omitempty"`
	DeadlineNs int64      `json:"deadlineNs,omitempty"`
	Token      string     `json:"token,omitempty"`
}

// Watermark is how far row ingestion has committed: the last committed
// batch sequence and the rows and bytes committed through it. It never
// decreases.
type Watermark struct {
	Sequence uint64 `json:"sequence"`
	Rows     uint64 `json:"rows"`
	Bytes    uint64 `json:"bytes"`
}

// IngestState is a table's ingestion record on its catalog entry.
// TableUUID and Incarnation name the table lock and stay with the table
// across renames; a table deleted and created again gets a new Incarnation.
type IngestState struct {
	TableUUID   string    `json:"tableUuid"`
	Incarnation string    `json:"incarnation"`
	Fence       Fence     `json:"fence"`
	Watermark   Watermark `json:"watermark"`
}

var ErrInvalidIngestState = errors.New("invalid ingest state")

// newIngestState starts the ingestion record of the table whose attributes
// are extended: open at epoch zero with nothing committed. The table UUID is
// the Iceberg table-uuid when the record holds Iceberg metadata.
func newIngestState(extended map[string][]byte) IngestState {
	tableUUID := icebergTableUUID(extended[ExtendedKeyMetadata])
	if tableUUID == "" {
		tableUUID = generateVersionToken()
	}
	return IngestState{
		TableUUID:   tableUUID,
		Incarnation: generateVersionToken(),
		Fence:       Fence{State: FenceOpen},
	}
}

// NewIngestState starts the ingestion record of a table written before the
// record existed; see newIngestState.
func NewIngestState(extended map[string][]byte) IngestState {
	return newIngestState(extended)
}

// LockName is the name of the table's lock.
func (s IngestState) LockName() string {
	return "s3tables.table." + s.TableUUID + "." + s.Incarnation
}

func (s IngestState) Encode() ([]byte, error) {
	if err := s.validate(); err != nil {
		return nil, err
	}
	return json.Marshal(s)
}

func DecodeIngestState(data []byte) (IngestState, error) {
	var s IngestState
	if err := json.Unmarshal(data, &s); err != nil {
		return IngestState{}, fmt.Errorf("%w: %v", ErrInvalidIngestState, err)
	}
	return s, s.validate()
}

func (s IngestState) validate() error {
	if s.TableUUID == "" || s.Incarnation == "" {
		return fmt.Errorf("%w: no table uuid or incarnation", ErrInvalidIngestState)
	}
	switch s.Fence.State {
	case FenceOpen, FenceClosing, FenceReleasing:
	default:
		return fmt.Errorf("%w: fence state %q", ErrInvalidIngestState, s.Fence.State)
	}
	if s.Fence.State != FenceOpen && s.Fence.Epoch == 0 {
		return fmt.Errorf("%w: %s at epoch 0", ErrInvalidIngestState, s.Fence.State)
	}
	return nil
}

// ValidateTransition reports whether next may replace s: the same table and
// incarnation, a watermark that does not move back, and a fence that stays
// or takes one step of the handshake, open(e) to closing(E>e) to
// releasing(E) to open(E).
func (s IngestState) ValidateTransition(next IngestState) error {
	if err := next.validate(); err != nil {
		return err
	}
	if next.TableUUID != s.TableUUID || next.Incarnation != s.Incarnation {
		return fmt.Errorf("%w: table %s.%s cannot become %s.%s", ErrInvalidIngestState, s.TableUUID, s.Incarnation, next.TableUUID, next.Incarnation)
	}
	w, n := s.Watermark, next.Watermark
	if n.Sequence < w.Sequence || n.Rows < w.Rows || n.Bytes < w.Bytes {
		return fmt.Errorf("%w: watermark %+v cannot move back to %+v", ErrInvalidIngestState, w, n)
	}
	if n.Sequence == w.Sequence && n != w {
		return fmt.Errorf("%w: watermark %+v grows without a new sequence", ErrInvalidIngestState, n)
	}
	from, to := s.Fence, next.Fence
	if from.State == to.State && from.Epoch == to.Epoch {
		return nil
	}
	switch {
	case from.State == FenceOpen && to.State == FenceClosing && to.Epoch > from.Epoch:
	case from.State == FenceClosing && to.State == FenceReleasing && to.Epoch == from.Epoch:
	case from.State == FenceReleasing && to.State == FenceOpen && to.Epoch == from.Epoch:
	default:
		return fmt.Errorf("%w: fence %s(%d) cannot become %s(%d)", ErrInvalidIngestState, from.State, from.Epoch, to.State, to.Epoch)
	}
	return nil
}

// RecordTableUUID is the UUID of the Iceberg table a catalog entry records,
// or "" when it records none. A record tracking its table by metadata
// location alone keeps the UUID beside the location.
func RecordTableUUID(entry *filer_pb.Entry) string {
	record := entry.GetExtended()[ExtendedKeyMetadata]
	if id := icebergTableUUID(record); id != "" {
		return id
	}
	var stored struct {
		Metadata *TableMetadata `json:"metadata"`
	}
	if json.Unmarshal(record, &stored) != nil || stored.Metadata == nil || stored.Metadata.Iceberg == nil {
		return ""
	}
	return stored.Metadata.Iceberg.TableUUID
}

// SameTableUUID reports whether a and b name the same table UUID, however
// each is spelled; two strings that do not parse must be equal.
func SameTableUUID(a, b string) bool {
	ua, errA := uuid.Parse(a)
	ub, errB := uuid.Parse(b)
	if errA != nil || errB != nil {
		return a == b
	}
	return ua == ub
}

func icebergTableUUID(record []byte) string {
	var stored struct {
		Metadata *struct {
			FullMetadata struct {
				TableUUID string `json:"table-uuid"`
			} `json:"fullMetadata"`
		} `json:"metadata"`
	}
	if json.Unmarshal(record, &stored) != nil || stored.Metadata == nil {
		return ""
	}
	return stored.Metadata.FullMetadata.TableUUID
}
