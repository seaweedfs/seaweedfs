package master

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/seaweedfs/seaweed-block/core/lifecycle"
	control "github.com/seaweedfs/seaweed-block/core/rpc/control"
	"github.com/seaweedfs/seaweed-block/core/rpc/lifecycleclient"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// nodeAttachmentFile holds the node of every attached volume, in the authority
// store directory. It is replaced as a whole.
const nodeAttachmentFile = "node-attachments.json"

// nodeAttachment says which node of the CSI driver may use a volume. A volume
// without one was never attached by this driver: nothing is known of its node.
type nodeAttachment struct {
	Node string `json:"node"` // "" after a detach: no node
	// Number is the change that made this record. No two changes have the same
	// number, also not those of a deleted volume and of a new one with its name,
	// or those before and after the file was lost (unless the clock has also
	// gone back since).
	Number uint64 `json:"number"`
}

type nodeAttachmentRecords struct {
	Last    uint64                    `json:"last"` // the last number given
	Volumes map[string]nodeAttachment `json:"volumes"`
}

// nodeAttachments is the master's record of the node that has each volume.
type nodeAttachments struct {
	mu   sync.Mutex
	dir  string // "": memory only
	last uint64
	vols map[string]nodeAttachment
	// unsure: a write of the file failed, and it may have gone to the disk all
	// the same; or the file was read at the start, and the process that wrote it
	// may have ended before it was synced. The next call writes the file again
	// before it answers.
	unsure bool
}

// errAttachedElsewhere refuses an attach while another node has the volume.
var errAttachedElsewhere = errors.New("the volume is attached to another node")

func loadNodeAttachments(dir string) (*nodeAttachments, error) {
	// From the clock: a file that is lost, or is an older copy, gives no number
	// a second time.
	a := &nodeAttachments{dir: dir, last: uint64(time.Now().UnixMicro()), vols: map[string]nodeAttachment{}}
	if dir == "" {
		return a, nil
	}
	path := filepath.Join(dir, nodeAttachmentFile)
	b, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return a, nil
	}
	if err != nil {
		return nil, fmt.Errorf("node attachments: %w", err)
	}
	var doc nodeAttachmentRecords
	if err := json.Unmarshal(b, &doc); err != nil {
		return nil, fmt.Errorf("node attachments %s: %w", path, err)
	}
	for volume, r := range doc.Volumes {
		if r.Number == 0 || r.Number > doc.Last {
			return nil, fmt.Errorf("node attachments %s: volume %q has number %d of %d", path, volume, r.Number, doc.Last)
		}
		a.vols[volume] = r
	}
	a.last, a.unsure = max(a.last, doc.Last), true
	return a, nil
}

// attach gives the volume to node, unless another node has it: then it answers
// with that node and errAttachedElsewhere.
func (a *nodeAttachments) attach(volume, node string) (holder string, err error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.settleLocked(); err != nil {
		return "", err
	}
	switch r := a.vols[volume]; r.Node {
	case node:
		return node, nil
	case "":
		return node, a.setLocked(volume, node)
	default:
		return r.Node, fmt.Errorf("%w: volume %q is attached to node %q, which must be detached first", errAttachedElsewhere, volume, r.Node)
	}
}

// detach takes the volume from node, or from any node if node is "".
func (a *nodeAttachments) detach(volume, node string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.settleLocked(); err != nil {
		return err
	}
	if r := a.vols[volume]; r.Node == "" || node != "" && node != r.Node {
		return nil
	}
	return a.setLocked(volume, "")
}

func (a *nodeAttachments) setLocked(volume, node string) error {
	vols, next := maps.Clone(a.vols), a.last+1
	vols[volume] = nodeAttachment{Node: node, Number: next}
	return a.storeLocked(next, vols)
}

// forget drops the record of a deleted volume.
func (a *nodeAttachments) forget(volume string) error {
	a.mu.Lock()
	defer a.mu.Unlock()
	if err := a.settleLocked(); err != nil {
		return err
	}
	if _, had := a.vols[volume]; !had {
		return nil
	}
	vols := maps.Clone(a.vols)
	delete(vols, volume)
	return a.storeLocked(a.last, vols)
}

// settleLocked makes the file say what is in memory again after a failed write.
// Without it an unpublish could find no record in memory and succeed, and the
// next start of blockmaster would find one on the disk.
func (a *nodeAttachments) settleLocked() error {
	if !a.unsure {
		return nil
	}
	return a.storeLocked(a.last, a.vols)
}

// storeLocked writes the records and then goes by them. After an error the old
// ones stay in memory.
func (a *nodeAttachments) storeLocked(last uint64, vols map[string]nodeAttachment) error {
	if a.dir != "" {
		b, err := json.Marshal(nodeAttachmentRecords{Last: last, Volumes: vols})
		if err != nil {
			return err
		}
		if err := lifecycle.WriteRecordFile(a.dir, nodeAttachmentFile, b); err != nil {
			a.unsure = true
			return err
		}
	}
	a.last, a.vols, a.unsure = last, vols, false
	return nil
}

// AttachVolume records the node that may use the volume.
func (s *services) AttachVolume(ctx context.Context, req *control.AttachVolumeRequest) (*control.AttachVolumeResponse, error) {
	volume, node := req.GetVolumeId(), req.GetNodeId()
	if volume == "" || node == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id and node_id are required")
	}
	// A delete forgets the record under the same lock.
	s.host.workspaceMu.Lock()
	defer s.host.workspaceMu.Unlock()
	if ctx.Err() != nil {
		// The caller has given up, and may have detached the node since.
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if line, ok := s.host.Publisher().VolumeAuthorityLine(volume); !ok || !line.Assigned {
		return nil, status.Errorf(codes.NotFound, "volume %q has no primary", volume)
	}
	holder, err := s.host.nodes.attach(volume, node)
	if errors.Is(err, errAttachedElsewhere) {
		return nil, lifecycleclient.WithReasonMetadata(status.New(codes.FailedPrecondition, err.Error()),
			lifecycleclient.ReasonAttachedElsewhere, map[string]string{lifecycleclient.NodeMetadata: holder}).Err()
	}
	if err != nil {
		return nil, status.Errorf(codes.Unavailable, "attach volume %q to node %q: %v", volume, node, err)
	}
	return &control.AttachVolumeResponse{}, nil
}

// DetachVolume takes the volume from the node.
func (s *services) DetachVolume(ctx context.Context, req *control.DetachVolumeRequest) (*control.DetachVolumeResponse, error) {
	volume, node := req.GetVolumeId(), req.GetNodeId()
	if volume == "" {
		return nil, status.Error(codes.InvalidArgument, "volume_id is required")
	}
	s.host.workspaceMu.Lock()
	defer s.host.workspaceMu.Unlock()
	if ctx.Err() != nil {
		// The caller has given up, and may have attached the node again since.
		return nil, status.FromContextError(ctx.Err()).Err()
	}
	if err := s.host.nodes.detach(volume, node); err != nil {
		return nil, status.Errorf(codes.Unavailable, "detach volume %q from node %q: %v", volume, node, err)
	}
	return &control.DetachVolumeResponse{}, nil
}
