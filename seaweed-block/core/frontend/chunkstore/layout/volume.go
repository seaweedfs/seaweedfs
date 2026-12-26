package layout

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
)

// VolumeName is the entry, under the volume root, that holds the volume's
// identity: written once, never changed.
const VolumeName = "VOLUME"

// HeadName is the entry, under the volume root, that holds the volume's
// HEAD; it is never removed (a deleted volume keeps its deleted HEAD).
const HeadName = "HEAD"

// VolumeID is a volume's identity: random, chosen when the volume is
// created. A volume's name is a path and can be created again after a
// delete; its id cannot, so a volume created again satisfies no reference
// to the old one.
type VolumeID [16]byte

// NewVolumeID returns a random volume id.
func NewVolumeID() (VolumeID, error) {
	var id VolumeID
	if _, err := rand.Read(id[:]); err != nil {
		return VolumeID{}, fmt.Errorf("layout: volume id: %w", err)
	}
	return id, nil
}

func (id VolumeID) String() string { return hex.EncodeToString(id[:]) }

// IsZero reports whether id is unset; the zero id names no volume.
func (id VolumeID) IsZero() bool { return id == VolumeID{} }

// ParseVolumeID parses 32 lower-case hex digits; the zero id is refused.
func ParseVolumeID(s string) (VolumeID, error) {
	var id VolumeID
	if len(s) != 2*len(id) || s != string(bytes.ToLower([]byte(s))) {
		return VolumeID{}, fmt.Errorf("%w: volume id %q is not 32 lower-case hex digits", ErrMalformed, s)
	}
	if _, err := hex.Decode(id[:], []byte(s)); err != nil {
		return VolumeID{}, fmt.Errorf("%w: volume id %q: %v", ErrMalformed, s, err)
	}
	if id.IsZero() {
		return VolumeID{}, fmt.Errorf("%w: zero volume id", ErrMalformed)
	}
	return id, nil
}

// An object-named volume (Block 1.2) has no VOLUME record. Its record is the
// entry <name> under NamedRecordDir, created exclusively, and its objects live
// under NamedObjectsDir in the directory named by the full volume id. The path
// is the mark: a record is named if and only if it is read from NamedRecordDir.
// A name there and the same spelling of an unnamed volume's name are two
// volumes; neither namespace is searched for the other.
const (
	NamedRecordDir  = "names"
	NamedObjectsDir = "ids"
)

// NamedRecordEntry is name as the record's entry under NamedRecordDir: one
// plain path element.
func NamedRecordEntry(name string) (string, error) {
	if err := checkOwner(name); err != nil {
		return "", err
	}
	return name, nil
}

// NamedObjectVolume is the directory, under NamedObjectsDir, of id's objects:
// the full id (32 hex), one path element as a Reader takes it, so two ids
// never share it (VolumeDir keeps only 8 hex digits).
func NamedObjectVolume(id VolumeID) (string, error) {
	if id.IsZero() {
		return "", fmt.Errorf("%w: zero volume id", ErrMalformed)
	}
	return id.String(), nil
}

// VolumeDir is the directory of a volume under the store's base:
// <name>-<first 8 hex of the volume id>. It is created exclusively and
// never reused, so a volume created again under a name gets another
// directory; it is resolved only from the master's volume record.
func VolumeDir(name string, id VolumeID) string {
	return name + "-" + id.String()[:8]
}

// VolumeFormat is the layout format a VOLUME record declares.
const VolumeFormat = 1

// VolumeFormatNamed declares an object-named volume (Block 1.2): every object
// a session writes carries the session's name. Code that does not read that
// form refuses such a volume.
const VolumeFormatNamed = 2

// Named reports whether v is an object-named volume.
func (v Volume) Named() bool { return v.Format == VolumeFormatNamed }

// Volume is the VOLUME record: the volume's id, its name when created, and
// the layout format.
// Geometry is immutable and lives only in VOLUME.
type Geometry struct {
	SizeBytes  uint64
	BlockSize  uint32
	ChunkBytes uint64
}

// ErrGeometryMismatch refuses local or restore geometry that differs from VOLUME.
var ErrGeometryMismatch = errors.New("layout: geometry_mismatch")

func (g Geometry) Check() error {
	if g.SizeBytes == 0 || g.BlockSize == 0 || g.ChunkBytes == 0 || g.SizeBytes%uint64(g.BlockSize) != 0 || g.ChunkBytes%uint64(g.BlockSize) != 0 {
		return fmt.Errorf("%w: size_bytes, block_size and chunk_bytes must be nonzero block multiples", ErrMalformed)
	}
	return nil
}

// CheckIdentity validates a volume reference without inventing geometry.
func (v Volume) CheckIdentity() error {
	if v.ID.IsZero() {
		return fmt.Errorf("%w: VOLUME without an id", ErrMalformed)
	}
	if err := checkOwner(v.Name); err != nil {
		return err
	}
	if err := validName("volume name", v.Name); err != nil {
		return err
	}
	if v.Format != VolumeFormat && v.Format != VolumeFormatNamed {
		return fmt.Errorf("%w: VOLUME format %d, want %d", ErrMalformed, v.Format, VolumeFormat)
	}
	return nil
}

type Volume struct {
	Geometry
	ID     VolumeID
	Name   string
	Format int
}

type volumeDoc struct {
	SizeBytes  uint64 `json:"size_bytes"`
	BlockSize  uint32 `json:"block_size"`
	ChunkBytes uint64 `json:"chunk_bytes"`
	ID         string `json:"id"`
	Name       string `json:"name"`
	Format     int    `json:"format"`
}

// Encode returns the record's canonical bytes.
func (v Volume) Encode() ([]byte, error) {
	if err := v.CheckIdentity(); err != nil {
		return nil, err
	}
	if err := v.Geometry.Check(); err != nil {
		return nil, err
	}
	return json.Marshal(volumeDoc{SizeBytes: v.SizeBytes, BlockSize: v.BlockSize, ChunkBytes: v.ChunkBytes, ID: v.ID.String(), Name: v.Name, Format: v.Format})
}

// DecodeVolume parses canonical VOLUME bytes.
func DecodeVolume(b []byte) (Volume, error) {
	var d volumeDoc
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&d); err != nil {
		return Volume{}, fmt.Errorf("%w: VOLUME: %v", ErrMalformed, err)
	}
	id, err := ParseVolumeID(d.ID)
	if err != nil {
		return Volume{}, err
	}
	v := Volume{ID: id, Name: d.Name, Format: d.Format, Geometry: Geometry{SizeBytes: d.SizeBytes, BlockSize: d.BlockSize, ChunkBytes: d.ChunkBytes}}
	again, err := v.Encode()
	if err != nil {
		return Volume{}, err
	}
	if !bytes.Equal(again, b) {
		return Volume{}, fmt.Errorf("%w: VOLUME bytes are not canonical", ErrMalformed)
	}
	return v, nil
}
