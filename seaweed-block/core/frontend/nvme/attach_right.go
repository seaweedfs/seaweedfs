package nvme

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

// The right to use a volume (model AttachRight). One host has it. An attach
// takes it from the host before, waits until the last command of that host has
// ended, stores the new right, and only then answers. A right is COPY.NUMBER:
// the volume's local copy and a count for this copy, so a new copy voids it.
//
// A host shows its right by the name and identifier that the attach made for
// it. Whoever has them gets in: they are in the answer of the attach only, never
// in a log, a status or the record.
//
// A save ends the right's login and keeps the disk as it is, for a machine that
// sleeps with its memory; a wake is an attach that is done only over a saved
// right. The mark is one more value of the door: nothing of it is on the disk.
//
// Every start of the target begins with the door closed: no right goes on over
// the end of the process.

// The door of a volume with rights.
const (
	DoorOpen      = "open"
	DoorClosed    = "closed"
	DoorEnded     = "ended"     // the right ended with the process before
	DoorUncertain = "uncertain" // it is not known what the record on the disk is
	DoorSaved     = "saved"     // nobody has written since the save of the current right
	DoorFaulted   = "faulted"   // the right ended with the volume's local store
)

// NoRight is the right of a copy that no host has had yet.
const NoRight = "none"

// Why an attach was refused.
var (
	ErrAttachBusy     = errors.New("commands of the host before have not ended, or another attach or a detach is not over")
	ErrRightUncertain = errors.New("the local record of the right is not certain: detach and claim the volume, or restore it")
	ErrTargetClosing  = errors.New("the volume is closing")
	ErrNotSaved       = errors.New("the current right is not saved: attach without wake, and boot")
	ErrRightNotAlive  = errors.New("nothing is saved, and the memory image must not be used: the current right is not alive")
	ErrVolumeFaulted  = errors.New("the volume's local store has stopped after a disk error: this process gives no right any more, and the host before must boot again")
)

// RightMismatchError refuses an attach that did not name the current right.
type RightMismatchError struct{ Right, Label string }

func (e *RightMismatchError) Error() string {
	return fmt.Sprintf("the current right is %s, of %q, not the expected one", e.Right, e.Label)
}

// AttachedHost is the answer of an attach: the right, and what its host logs in
// with.
type AttachedHost struct {
	Right, HostNQN, HostID string
	// Secret is what the host logs in with (dhchap_secret), "" without NeedLogin.
	Secret string
}

// RightState is what may be shown of the right.
type RightState struct {
	Right, Label, Door string
	Connected          bool
}

// attachDrainWait is how long an attach waits for the last command of the host
// before. After it the door stays closed and the same call can be made again.
const attachDrainWait = 5 * time.Second

const (
	rightFile     = "attach-right"
	rightTempFile = "attach-right.tmp"
)

// VolumeGate is the volume's owner: whether it serves is its answer alone.
type VolumeGate interface {
	// Serves is asked with the target's lock held.
	Serves() bool
	// Hold keeps the volume serving until release: no detach begins, and none
	// is open. It does not wait. frontend.ErrNotReady: later perhaps; any other
	// error: not in this process any more.
	Hold() (release func(), err error)
	// Faulted: the volume's local store has stopped after an I/O error, for as
	// long as this process lives. Its host's right has ended.
	Faulted() bool
}

// hostRights is the right of a target's volume.
type hostRights struct {
	dir, volume, copyID string
	gate                VolumeGate
	needLogin           bool
	// testStep, test-only, runs before and after each step on the record, and
	// before the door opens.
	testStep func(step string) error

	// The rest is guarded by the target's ctrlMu.
	door   string
	number uint64          // 0: no right yet
	login  string          // of the current right in this process, else ""
	secret [loginHash]byte // of the same right, only here: every start ends the right
	label  string
}

func (r *hostRights) right() string {
	if r.number == 0 {
		return NoRight
	}
	return r.copyID + "." + strconv.FormatUint(r.number, 10)
}

// UseRights lets only the host in that an attach named. dir is the volume's own
// directory, copyID its claimed local copy. Call it before Start.
func (t *Target) UseRights(gate VolumeGate, dir, volume, copyID string) {
	t.useRights(&hostRights{gate: gate, dir: dir, volume: volume, copyID: copyID})
}

func (t *Target) useRights(r *hostRights) {
	r.door = DoorClosed
	doc, err := r.load()
	switch {
	case err != nil:
		r.door = DoorUncertain
		t.logger.Printf("nvme: volume %s: %v: %v", r.volume, ErrRightUncertain, err)
	case doc != nil:
		r.door, r.number, r.label = DoorEnded, doc.number, doc.Label
	}
	t.rights = r
}

// Right shows the current right.
func (t *Target) Right() RightState {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	r := t.rights
	s := RightState{Right: r.right(), Label: r.label, Door: r.door, Connected: len(t.ctrls) > 0}
	switch {
	case r.door == DoorUncertain:
		s.Right, s.Label = "", ""
	case (r.door == DoorOpen || r.door == DoorSaved) && !r.gate.Serves():
		s.Door = DoorClosed
	}
	if r.gate.Faulted() {
		s.Door = DoorFaulted
	}
	return s
}

// Attach gives the volume to a new host, labelled label for people, if expect is
// the current right. When it returns without an error no command of the host
// before runs any more, the new right is stored and the volume serves.
func (t *Target) Attach(expect, label string) (AttachedHost, error) {
	return t.attach(expect, label, "")
}

// Wake is Attach, but only if expect is saved: the disk is the one of the save.
// The first call that passes this question uses the save up, also if it fails later.
func (t *Target) Wake(expect, label string) (AttachedHost, error) {
	return t.attach(expect, label, DoorSaved)
}

// Save ends the login of right for good, waits until its last command has ended
// and syncs the volume. Without an error nobody can write until the next attach
// or wake. With ErrAttachBusy nothing has changed. After any other error the
// memory image that belongs to this save must not be used.
func (t *Target) Save(right string) error {
	r := t.rights
	if r.gate.Faulted() {
		return ErrVolumeFaulted
	}
	release, err := r.hold()
	if err != nil {
		return err
	}
	defer release()

	before, err := t.closeDoor(right, DoorOpen)
	if err != nil {
		return err
	}
	switch err := t.drain(before); {
	case errors.Is(err, ErrAttachBusy): // not to be sent again: the door never opens for this right
		return fmt.Errorf("%w: its last commands have not ended within %v", ErrRightNotAlive, attachDrainWait)
	case err != nil:
		return err
	}
	syncErr := t.syncVolume()

	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	if err := t.lastLook(); err != nil {
		return err
	}
	if syncErr != nil {
		return fmt.Errorf("%w: the sync of the volume: %v", ErrRightNotAlive, syncErr)
	}
	r.door = DoorSaved
	t.logger.Printf("nvme: volume %s: right %s saved", r.volume, right)
	return nil
}

// syncVolume makes every write that has ended durable. A disk that never answers
// the sync is a stated limit: nobody can end that call from outside, so the save
// keeps the volume held and has no answer. An attach is then refused as busy and a
// detach waits; the way out is to end the process, which ends the right (the manual says how). A sync
// that ends late lets the save go on: the disk is the one of the save.
func (t *Target) syncVolume() error {
	ctx, cancel := context.WithTimeout(context.Background(), attachDrainWait)
	defer cancel()
	b, err := t.cfg.Provider.Open(ctx, t.cfg.VolumeID)
	if err != nil {
		return err
	}
	return b.Sync(context.Background())
}

// lastLook is why nothing may be given or saved now, although the volume is
// held: a stop, a fence and a fault do not wait. The caller holds ctrlMu.
func (t *Target) lastLook() error {
	select {
	case <-t.closed:
		return ErrTargetClosing
	default:
	}
	serves := t.rights.gate.Serves()
	if t.rights.gate.Faulted() { // the last look: a fault may come at any time
		return ErrVolumeFaulted
	}
	if !serves {
		return ErrTargetClosing
	}
	return nil
}

// hold keeps the volume serving until release.
func (r *hostRights) hold() (release func(), err error) {
	release, err = r.gate.Hold()
	switch {
	case errors.Is(err, frontend.ErrNotReady):
		return nil, r.refusal(ErrAttachBusy)
	case err != nil:
		return nil, r.refusal(ErrTargetClosing)
	}
	return release, nil
}

// drain waits until every command of the login before has ended.
func (t *Target) drain(before *adminController) error {
	if before == nil {
		return nil
	}
	timer := time.NewTimer(attachDrainWait)
	defer timer.Stop()
	select {
	case <-before.ended:
		return nil
	case <-t.closed:
		return ErrTargetClosing
	case <-timer.C:
		return t.rights.refusal(ErrAttachBusy) // the door stays closed
	}
}

// attach asks for the door that closeDoor asks for.
func (t *Target) attach(expect, label, door string) (AttachedHost, error) {
	r := t.rights
	if r.gate.Faulted() {
		return AttachedHost{}, ErrVolumeFaulted
	}
	release, err := r.hold()
	if err != nil {
		return AttachedHost{}, err
	}
	defer release()

	before, err := t.closeDoor(expect, door)
	if err == nil {
		err = t.drain(before)
	}
	if err != nil {
		return AttachedHost{}, err
	}

	host, login, secret := newHost()
	next := rightRecord{Format: 1, Volume: r.volume, Copy: r.copyID, Login: login, Label: label, number: r.number + 1}
	if err := errors.Join(r.store(next), r.step("answer")); err != nil {
		// Whether the record is there now is not known, and a later success
		// would not tell.
		t.ctrlMu.Lock()
		r.door = DoorUncertain
		r.forgetLogin()
		t.ctrlMu.Unlock()
		t.logger.Printf("nvme: volume %s: attach for %q: %v: %v", r.volume, label, ErrRightUncertain, err)
		return AttachedHost{}, ErrRightUncertain
	}

	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	r.number, r.label = next.number, label
	r.forgetLogin()
	if err := t.lastLook(); err != nil {
		return AttachedHost{}, err
	}
	r.login, r.secret, r.door = login, secret, DoorOpen
	host.Right = r.right()
	if r.needLogin {
		host.Secret = loginSecretText(secret)
	}
	t.logger.Printf("nvme: volume %s: right %s for %q, before it %s", r.volume, host.Right, label, expect)
	return host, nil
}

// refusal is why an attach is refused: err, or that the store has stopped, after
// which no later attempt succeeds either.
func (r *hostRights) refusal(err error) error {
	if r.gate.Faulted() {
		return ErrVolumeFaulted
	}
	return err
}

// closeDoor is the one step that takes the right from its host: compare, close
// the door, end the login. It returns that login, or nil if there is none. door is
// what the door must be: DoorOpen for a save, DoorSaved for a wake, "" for any.
func (t *Target) closeDoor(expect, door string) (*adminController, error) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	r := t.rights
	switch {
	case r.door == DoorUncertain:
		return nil, ErrRightUncertain
	case expect != r.right():
		return nil, &RightMismatchError{Right: r.right(), Label: r.label}
	case door == DoorSaved && r.door != DoorSaved:
		return nil, ErrNotSaved
	case door == DoorOpen && r.door != DoorOpen:
		return nil, ErrRightNotAlive
	}
	if door == DoorOpen {
		r.forgetLogin() // it never gets in again: refused for good, not told to try again
	}
	r.door = DoorClosed
	for _, ctrl := range t.ctrls {
		ctrl.endLogin(nil)
		return ctrl, nil
	}
	return nil, nil
}

// forgetLogin: nobody gets in with the right any more. The caller holds ctrlMu.
func (r *hostRights) forgetLogin() { r.login, r.secret = "", [loginHash]byte{} }

// refuse is the status of a Connect whose host may not get in, 0 for one that
// may. The caller holds ctrlMu and enters the session in the same step.
func (r *hostRights) refuse(cd *ConnectData) uint16 {
	switch {
	case r == nil:
		return 0
	case r.login == "" || r.login != loginDigest(cd.HostNQN, uuidText(cd.HostID)) || r.gate.Faulted():
		return MakeStatusField(SCTCommandSpecific, SCConnectInvalidHost, true)
	case r.door != DoorOpen || !r.gate.Serves():
		return MakeStatusField(SCTCommandSpecific, SCConnectControllerBusy, false)
	}
	return 0
}

// hostText is how a log names the host of a Connect: with rights never by its
// name.
func (t *Target) hostText(cd *ConnectData) string {
	if t == nil || t.rights == nil {
		return fmt.Sprintf("host=%q", cd.HostNQN)
	}
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	if r := t.rights; r.login != "" && r.login == loginDigest(cd.HostNQN, uuidText(cd.HostID)) {
		return "right=" + r.right()
	}
	return "host without the current right"
}

// newHost makes what a new right's host logs in with. Linux wants one
// identifier for one name, so both carry the same random UUID. Name and identifier
// cross a network in clear; the secret does not.
func newHost() (host AttachedHost, login string, secret [loginHash]byte) {
	var u [16]byte
	_, _ = rand.Read(u[:]) // never fails (crypto/rand)
	u[6], u[8] = u[6]&0x0f|0x40, u[8]&0x3f|0x80
	id := uuidText(u)
	_, _ = rand.Read(secret[:])
	host = AttachedHost{HostNQN: "nqn.2014-08.org.nvmexpress:uuid:" + id, HostID: id}
	return host, loginDigest(host.HostNQN, host.HostID), secret
}

func uuidText(u [16]byte) string {
	return fmt.Sprintf("%x-%x-%x-%x-%x", u[:4], u[4:6], u[6:8], u[8:10], u[10:])
}

func loginDigest(name, id string) string {
	sum := sha256.Sum256([]byte(name + "\n" + id))
	return hex.EncodeToString(sum[:])
}

// rightRecord is the record of the current right: one line of JSON, and a line
// with the SHA-256 of the first. The sum finds damage; it is no protection
// against somebody who may write the file.
type rightRecord struct {
	Format int    `json:"format"`
	Volume string `json:"volume"`
	Copy   string `json:"copy"`
	Number string `json:"number"`
	Login  string `json:"login"`
	Label  string `json:"label"`
	number uint64
}

func (d rightRecord) encode() ([]byte, error) {
	d.Number = strconv.FormatUint(d.number, 10)
	line, err := json.Marshal(d)
	if err != nil {
		return nil, err
	}
	return fmt.Appendf(nil, "%s\n%x\n", line, sha256.Sum256(line)), nil
}

func decodeRight(b []byte) (*rightRecord, error) {
	line, sum, _ := bytes.Cut(b, []byte("\n"))
	if string(sum) != fmt.Sprintf("%x\n", sha256.Sum256(line)) {
		return nil, errors.New("the record of the right is damaged: its sum is wrong")
	}
	var d rightRecord
	if err := json.Unmarshal(line, &d); err != nil {
		return nil, fmt.Errorf("the record of the right: %w", err)
	}
	var err error
	if d.number, err = strconv.ParseUint(d.Number, 10, 64); err != nil || d.number == 0 || d.Format != 1 {
		return nil, fmt.Errorf("the record of the right has format %d and number %q", d.Format, d.Number)
	}
	// What this program would not write, an unknown or repeated field among
	// it, it does not know.
	if again, err := d.encode(); err != nil || !bytes.Equal(again, b) {
		return nil, errors.New("the record of the right has a form that this program does not know")
	}
	return &d, nil
}

// load reads the record of this copy and makes sure that it is stored. nil: this
// copy has had no right.
func (r *hostRights) load() (*rightRecord, error) {
	f, err := os.OpenFile(filepath.Join(r.dir, rightFile), os.O_RDWR, 0)
	if errors.Is(err, os.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, 64<<10))
	if err != nil {
		return nil, err
	}
	d, err := decodeRight(b)
	if err != nil {
		return nil, err
	}
	if d.Volume != r.volume || d.Copy != r.copyID {
		return nil, nil
	}
	return d, errors.Join(r.do("sync", f.Sync), r.do("syncdir", r.syncDir))
}

// store puts d in the record's place. Without an error it outlives a power loss.
func (r *hostRights) store(d rightRecord) error {
	if d.number == 0 {
		return errors.New("the numbers of this copy are used up")
	}
	b, err := d.encode()
	if err != nil {
		return err
	}
	temp := filepath.Join(r.dir, rightTempFile)
	f, err := os.OpenFile(temp, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o600)
	if err != nil {
		return err
	}
	err = r.do("write", func() error { _, err := f.Write(b); return err })
	if err == nil {
		err = r.do("sync", f.Sync)
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := r.do("rename", func() error { return os.Rename(temp, filepath.Join(r.dir, rightFile)) }); err != nil {
		return err
	}
	return r.do("syncdir", r.syncDir)
}

func (r *hostRights) syncDir() error {
	if runtime.GOOS == "windows" {
		return nil // it cannot sync a directory; block volumes run on Linux
	}
	d, err := os.Open(r.dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}

func (r *hostRights) step(name string) error {
	if r.testStep == nil {
		return nil
	}
	return r.testStep(name)
}

func (r *hostRights) do(name string, step func() error) error {
	if err := r.step(name); err != nil {
		return err
	}
	if err := step(); err != nil {
		return fmt.Errorf("%s: %w", name, err)
	}
	_ = r.step(name + " done")
	return nil
}

// ValidRightLabel: up to 64 printable characters.
func ValidRightLabel(label string) bool {
	n := 0
	for _, c := range label {
		if !strconv.IsPrint(c) || c == '\uFFFD' {
			return false
		}
		n++
	}
	return n > 0 && n <= 64 && strings.TrimSpace(label) == label
}
