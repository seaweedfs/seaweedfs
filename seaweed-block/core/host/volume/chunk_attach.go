package volume

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// VolumeRights is a target whose volume one host has the right to use
// (nvme.Target with UseRights).
type VolumeRights interface {
	Attach(expect, label string) (nvme.AttachedHost, error)
	Wake(expect, label string) (nvme.AttachedHost, error)
	Save(right string) error
	Right() nvme.RightState
	Addr() string
}

// The codes that an attach adds.
const (
	codeRightMismatch   = "right_mismatch"
	codeAttachBusy      = "attach_busy"
	codeAttachUncertain = "attach_record_uncertain"
	codeVolumeFaulted   = "volume_faulted"
	codeNotSaved        = "not_saved"
	codeRightNotAlive   = "right_not_alive"
)

// chunkAttachResponse is a done attach. HostNQN and HostID are what the host
// logs in with: whoever has them gets in, and nothing else shows them. With
// --nvme-login the host needs DHCHAPSecret too, and only that is its proof.
type chunkAttachResponse struct {
	VolumeID string `json:"volumeID"`
	Right    string `json:"right"`
	HostNQN  string `json:"hostNQN"`
	HostID   string `json:"hostID"`
	// DHCHAPSecret is in the form that a Linux host takes as dhchap_secret.
	DHCHAPSecret string `json:"dhchapSecret,omitempty"`
	Address      string `json:"address"`
}

// chunkSaveResponse is a done save. Only the caller that got it may wake.
type chunkSaveResponse struct {
	VolumeID string `json:"volumeID"`
	Right    string `json:"right"`
}

type chunkRightResponse struct {
	VolumeID  string `json:"volumeID"`
	Right     string `json:"right"`
	Label     string `json:"label"`
	Door      string `json:"door"`
	Connected bool   `json:"connected"`
	At        string `json:"at,omitempty"` // what a call that changes a named volume has to name: its holder, not this process
}

// SetVolumeRights serves /chunk/attach, /chunk/save and /chunk/sync from r.
func (s *StatusServer) SetVolumeRights(r VolumeRights) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.volumeRights = r
}

func (s *StatusServer) handleChunkAttach(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	rights := s.volumeRights
	s.mu.Unlock()
	if rights == nil {
		writeChunkNoRoute(w, r)
		return
	}
	if r.Method == http.MethodGet {
		if !s.chunkAdmit(w, r, http.MethodGet) {
			return
		}
		volume := r.URL.Query().Get("volume")
		ctl := s.chunkTarget(w, volume)
		if ctl == nil {
			return
		}
		state := rights.Right()
		a := chunkRightResponse{VolumeID: volume, Right: state.Right, Label: state.Label, Door: state.Door, Connected: state.Connected}
		if inc, ok := ctl.(interface {
			incarnation(context.Context, string) (namedIncarnation, bool, bool)
		}); ok {
			if at, known, _ := inc.incarnation(r.Context(), volume); known {
				a.At = at.String()
			}
		}
		writeChunkJSON(w, http.StatusOK, a)
		return
	}
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID string          `json:"volumeID"`
		At       json.RawMessage `json:"at,omitempty"`
		Expect   string          `json:"expect"`
		Host     string          `json:"host"`
		Wake     bool            `json:"wake,omitempty"`
		// TimeoutMs is what every command sends. An attach has its own bound.
		TimeoutMs int64 `json:"timeoutMs,omitempty"`
	}
	if !decodeChunkBody(w, r, &req) || s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At) == nil {
		return
	}
	address := rights.Addr()
	switch {
	case req.Expect == "":
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "expect is the current right, or %q; nothing was done", nvme.NoRight)
		return
	case !nvme.ValidRightLabel(req.Host):
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "host is a label of 1 to 64 printable characters; nothing was done")
		return
	case address == "":
		writeChunkErr(w, http.StatusConflict, codeAttachBusy, true, "the volume's target has not started yet; nothing was done")
		return
	}
	// It runs to its end when its client leaves: the platform then finds the
	// new right by a GET.
	attach := rights.Attach
	if req.Wake {
		attach = rights.Wake
	}
	host, err := attach(req.Expect, req.Host)
	if err != nil {
		writeRightErr(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, chunkAttachResponse{VolumeID: req.VolumeID, Right: host.Right, HostNQN: host.HostNQN, HostID: host.HostID, DHCHAPSecret: host.Secret, Address: address})
}

// handleChunkSave: the machine stands still and its memory is copied; from the
// answer on nobody writes until the next attach.
func (s *StatusServer) handleChunkSave(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	rights := s.volumeRights
	s.mu.Unlock()
	if rights == nil {
		writeChunkNoRoute(w, r)
		return
	}
	if !s.chunkAdmit(w, r, http.MethodPost) {
		return
	}
	var req struct {
		VolumeID  string          `json:"volumeID"`
		At        json.RawMessage `json:"at,omitempty"`
		Right     string          `json:"right"`
		TimeoutMs int64           `json:"timeoutMs,omitempty"` // as in an attach
	}
	if !decodeChunkBody(w, r, &req) || s.chunkMutationTarget(r.Context(), w, req.VolumeID, req.At) == nil {
		return
	}
	if req.Right == "" {
		writeChunkErr(w, http.StatusBadRequest, codeBadRequest, false, "right is the current right; nothing was done")
		return
	}
	if err := rights.Save(req.Right); err != nil {
		writeRightErr(w, err)
		return
	}
	writeChunkJSON(w, http.StatusOK, chunkSaveResponse{VolumeID: req.VolumeID, Right: req.Right})
}

// writeRightErr is the answer of an attach, a wake or a save that was not done.
func writeRightErr(w http.ResponseWriter, err error) {
	var mismatch *nvme.RightMismatchError
	switch {
	case errors.As(err, &mismatch):
		writeChunkJSON(w, http.StatusConflict, struct {
			chunkErrorBody
			Right string `json:"right"`
			Label string `json:"label"`
		}{chunkErrorBody{Code: codeRightMismatch, Message: err.Error() + "; nothing was done"}, mismatch.Right, mismatch.Label})
	case errors.Is(err, nvme.ErrAttachBusy):
		writeChunkErr(w, http.StatusConflict, codeAttachBusy, true, "%v; send the same call again", err)
	case errors.Is(err, nvme.ErrRightUncertain):
		writeChunkErr(w, http.StatusConflict, codeAttachUncertain, false, "%v", err)
	case errors.Is(err, nvme.ErrNotSaved):
		writeChunkErr(w, http.StatusConflict, codeNotSaved, false, "%v", err)
	case errors.Is(err, nvme.ErrRightNotAlive):
		writeChunkErr(w, http.StatusConflict, codeRightNotAlive, false, "%v", err)
	case errors.Is(err, nvme.ErrVolumeFaulted):
		writeChunkErr(w, http.StatusConflict, codeVolumeFaulted, false, "%v", err)
	case errors.Is(err, nvme.ErrTargetClosing):
		writeChunkErr(w, http.StatusConflict, codeClosing, false, "%v", err)
	default:
		writeChunkErr(w, http.StatusInternalServerError, codeInternal, false, "%v", err)
	}
}

func writeChunkNoRoute(w http.ResponseWriter, r *http.Request) {
	writeChunkErr(w, http.StatusNotFound, codeNotFound, false, "no /chunk route %q", r.URL.Path)
}
