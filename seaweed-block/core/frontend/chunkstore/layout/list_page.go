package layout

import (
	"bytes"
	"encoding/json"
	"fmt"
	"strings"
)

// These are format ceilings, not work timeouts. Reading one page never
// requires materializing its chain. A producer must stop before exceeding
// them; it may not truncate a list or omit required candidates.
const (
	ListPageVersion      = 1
	ListDir              = "lists"
	MaxListPageBytes     = 1 << 20
	MaxListPageEntries   = 4096
	MaxListPages         = 4096
	MaxListProducerBytes = 256
)

type ListKind string

const (
	ListDrop                 ListKind = "drop"
	ListUploadIntent         ListKind = "upload-intent"
	ListSnapshotDeleteIntent ListKind = "snapshot-delete-intent"
)

// ListRef binds the exact bytes and remaining page count. Pages decreases
// strictly along Next, so a reader never follows an unbounded/cyclic chain.
type ListRef struct {
	Hash  string `json:"hash"`
	Pages uint32 `json:"pages"`
}

func (r ListRef) check() error {
	h, err := parseHash(r.Hash)
	if err != nil || h.String() != r.Hash || r.Pages == 0 || r.Pages > MaxListPages {
		return fmt.Errorf("%w: invalid list reference", ErrMalformed)
	}
	return nil
}
func (r ListRef) Path() (string, error) {
	if err := r.check(); err != nil {
		return "", err
	}
	return ListDir + "/" + r.Hash, nil
}

// SnapshotTarget is an admitted snapshot incarnation, never a resolution
// of the name made again by a later executor. VolumeID is on its page.
type SnapshotTarget struct {
	Name string `json:"name"`
	Gen  uint64 `json:"gen"`
}

// ListPage is immutable metadata. Its presence grants no delete/upload
// authority. A writer publishes its reference through HEAD only after the
// page is durable; producer and consumer wiring is a separate transition.
type ListPage struct {
	VolumeID   VolumeID
	Kind       ListKind
	Producer   string
	Generation uint64
	Pages      uint32
	Next       *ListRef
	Target     *SnapshotTarget
	Entries    []string
}

type listPageDoc struct {
	Version    int             `json:"version"`
	VolumeID   string          `json:"volume_id"`
	Kind       ListKind        `json:"kind"`
	Producer   string          `json:"producer"`
	Generation uint64          `json:"generation"`
	Pages      uint32          `json:"pages"`
	Next       *ListRef        `json:"next,omitempty"`
	Target     *SnapshotTarget `json:"target,omitempty"`
	Entries    []string        `json:"entries"`
}

func (p ListPage) check() error {
	if p.VolumeID.IsZero() || p.Generation == 0 || p.Pages == 0 || p.Pages > MaxListPages {
		return fmt.Errorf("%w: list page identity or page count", ErrMalformed)
	}
	if err := checkListContext(p.Kind, p.Producer, p.Generation, p.Target); err != nil {
		return err
	}
	if p.Next == nil {
		if p.Pages != 1 {
			return fmt.Errorf("%w: list chain ends before its declared count", ErrMalformed)
		}
	} else {
		if err := p.Next.check(); err != nil {
			return err
		}
		if p.Pages != p.Next.Pages+1 {
			return fmt.Errorf("%w: list page count does not decrease by one", ErrMalformed)
		}
	}
	if len(p.Entries) == 0 || len(p.Entries) > MaxListPageEntries {
		return fmt.Errorf("%w: list page entry count", ErrMalformed)
	}
	for i, rel := range p.Entries {
		if i > 0 && p.Entries[i-1] >= rel {
			return fmt.Errorf("%w: list names not sorted and unique", ErrMalformed)
		}
		if err := checkListObjectPath(rel); err != nil {
			return err
		}
	}
	return nil
}

// checkListObjectPath accepts canonical content-named data objects only.
// HEAD, VOLUME, another list, arbitrary paths and foreign directories are
// never candidates merely because a page contains a string naming them.
func checkListObjectPath(rel string) error {
	parts := strings.Split(rel, "/")
	if len(parts) == 2 {
		switch parts[0] {
		case RootDir:
			n, err := ParseRootName(parts[1])
			if err == nil && n.Path() == rel {
				return nil
			}
		case SegDir:
			n, err := ParseSegName(parts[1])
			if err == nil && n.Path() == rel {
				return nil
			}
		}
	}
	if len(parts) == 3 && parts[0] == PoolDir {
		n, err := ParseChunkName(parts[2])
		if err == nil && n.Path() == rel {
			return nil
		}
	}
	return fmt.Errorf("%w: list candidate %q is not a canonical object path", ErrMalformed, rel)
}

func (p ListPage) Encode() ([]byte, error) {
	if err := p.check(); err != nil {
		return nil, err
	}
	d := listPageDoc{Version: ListPageVersion, VolumeID: p.VolumeID.String(), Kind: p.Kind, Producer: p.Producer, Generation: p.Generation, Pages: p.Pages, Next: p.Next, Target: p.Target, Entries: p.Entries}
	b, err := json.Marshal(d)
	if err == nil && len(b) > MaxListPageBytes {
		return nil, fmt.Errorf("%w: list page exceeds byte limit", ErrMalformed)
	}
	return b, err
}

func listPageHash(raw []byte) string {
	return Sum(append([]byte("swblock:list-page:v1\x00"), raw...)).String()
}
func (p ListPage) Ref() (ListRef, error) {
	raw, err := p.Encode()
	if err != nil {
		return ListRef{}, err
	}
	return ListRef{Hash: listPageHash(raw), Pages: p.Pages}, nil
}

var ErrListPageNewerVersion = fmt.Errorf("%w: list page written by a newer version: use a newer binary", ErrMalformed)

// DecodeListPage checks one bounded page against the reference and full
// volume identity before any consumer can interpret its candidates.
func DecodeListPage(raw []byte, ref ListRef, volume VolumeID) (ListPage, error) {
	if len(raw) > MaxListPageBytes {
		return ListPage{}, fmt.Errorf("%w: list page exceeds byte limit", ErrMalformed)
	}
	if err := ref.check(); err != nil {
		return ListPage{}, err
	}
	if listPageHash(raw) != ref.Hash {
		return ListPage{}, fmt.Errorf("%w: list page content hash mismatch", ErrCorrupt)
	}
	var probe struct {
		Version int `json:"version"`
	}
	if err := json.Unmarshal(raw, &probe); err != nil {
		return ListPage{}, fmt.Errorf("%w: list page: %v", ErrMalformed, err)
	}
	if probe.Version > ListPageVersion {
		return ListPage{}, ErrListPageNewerVersion
	}
	if probe.Version != ListPageVersion {
		return ListPage{}, fmt.Errorf("%w: list page version %d", ErrMalformed, probe.Version)
	}
	var d listPageDoc
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return ListPage{}, fmt.Errorf("%w: list page: %v", ErrMalformed, err)
	}
	id, err := ParseVolumeID(d.VolumeID)
	if err != nil {
		return ListPage{}, err
	}
	if volume.IsZero() || id != volume {
		return ListPage{}, ErrIdentity
	}
	p := ListPage{VolumeID: id, Kind: d.Kind, Producer: d.Producer, Generation: d.Generation, Pages: d.Pages, Next: d.Next, Target: d.Target, Entries: d.Entries}
	if p.Pages != ref.Pages {
		return ListPage{}, fmt.Errorf("%w: list reference page count mismatch", ErrMalformed)
	}
	canon, err := p.Encode()
	if err != nil {
		return ListPage{}, err
	}
	if !bytes.Equal(canon, raw) {
		return ListPage{}, fmt.Errorf("%w: list page is not canonical", ErrMalformed)
	}
	return p, nil
}

func checkListContext(kind ListKind, producer string, generation uint64, target *SnapshotTarget) error {
	if generation == 0 {
		return fmt.Errorf("%w: list generation zero", ErrMalformed)
	}
	if producer == "" || len(producer) > MaxListProducerBytes {
		return fmt.Errorf("%w: list page producer", ErrMalformed)
	}
	if err := validName("list producer", producer); err != nil {
		return err
	}
	switch kind {
	case ListDrop:
	case ListUploadIntent:
		if target != nil {
			return fmt.Errorf("%w: upload intent has a snapshot target", ErrMalformed)
		}
	case ListSnapshotDeleteIntent:
		if target == nil {
			return fmt.Errorf("%w: snapshot-delete intent needs its captured target", ErrMalformed)
		}
	default:
		return fmt.Errorf("%w: unknown list kind %q", ErrMalformed, kind)
	}
	if target != nil {
		if target.Gen == 0 {
			return fmt.Errorf("%w: list snapshot target generation zero", ErrMalformed)
		}
		if err := CheckSnapshot(target.Name, SnapshotMeta{}); err != nil {
			return err
		}
	}
	return nil
}
