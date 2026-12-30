package nvme

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
)

// restartNote is what a process that ended clean leaves to the next one of the
// same boot, so that the host's right goes on. It is no proof of descent: it finds
// another copy, another right and a disk that was written in between or put back.
type restartNote struct {
	Format    int    `json:"format"`
	Volume    string `json:"volume"`
	Copy      string `json:"copy"`
	Number    uint64 `json:"number"`
	Door      string `json:"door"`
	NextWrite uint64 `json:"nextWrite"`
	Login     string `json:"login,omitempty"`  // of an open door
	Secret    []byte `json:"secret,omitempty"` // of an open door with NeedLogin
}

func (n restartNote) encode() ([]byte, error) {
	line, err := json.Marshal(n)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "%s\n%x\n", line, sha256.Sum256(line)), nil
}

func decodeRestartNote(b []byte) (n restartNote, err error) {
	line, _, _ := bytes.Cut(b, []byte("\n"))
	if err := json.Unmarshal(line, &n); err != nil {
		return n, errors.New("the note is damaged")
	}
	if again, err := n.encode(); err != nil || !bytes.Equal(again, b) || n.Format != 1 {
		return n, errors.New("the note is damaged, or has a form that this program does not know")
	}
	return n, nil
}

// RestartNote is the note about the right as it is now, nil if nothing goes on.
// nextWrite is the store's NextLSN after its close. Call it after Close.
func (t *Target) RestartNote(nextWrite uint64) ([]byte, error) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	r := t.rights
	n := restartNote{Format: 1, Volume: r.volume, Copy: r.copyID, Number: r.number, Door: r.door, NextWrite: nextWrite}
	switch {
	case r.gate.Faulted() || r.door != DoorOpen && r.door != DoorSaved:
		return nil, nil
	case r.door == DoorOpen:
		n.Login = r.login
		if r.needLogin {
			n.Secret = r.secret[:]
		}
	}
	return n.encode()
}

// GoOn takes the right up where note says it was. nextWrite is the store's NextLSN
// after its recovery. With an error the right has ended, as without a note. Call it
// after UseRights and NeedLogin, before Start.
func (t *Target) GoOn(note []byte, nextWrite uint64) error {
	n, err := decodeRestartNote(note)
	if err != nil {
		return err
	}
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	r := t.rights
	secret := 0
	if n.Door == DoorOpen && r.needLogin {
		secret = loginHash
	}
	switch {
	case r.door != DoorEnded || n.Volume != r.volume || n.Copy != r.copyID || n.Number != r.number:
		return errors.New("the note is about another right")
	case n.NextWrite != nextWrite:
		return fmt.Errorf("the disk is not as the note says: its next write is %d, not %d", nextWrite, n.NextWrite)
	case n.Door != DoorOpen && n.Door != DoorSaved || (n.Login == "") != (n.Door == DoorSaved):
		return fmt.Errorf("the note says that the door is %q", n.Door)
	case len(n.Secret) != secret:
		return errors.New("the note is of a process that asked for another login")
	}
	r.door, r.login = n.Door, n.Login
	copy(r.secret[:], n.Secret)
	return nil
}
