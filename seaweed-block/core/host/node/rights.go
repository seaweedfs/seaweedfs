package node

import (
	"bytes"
	"cmp"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"math"
	"net/http"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	rpcanswer "github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// Attach, save, wake and agentsync belong to the volume's own process. This program checks
// that the call is for the run that is there, passes it on once, and passes the
// answer back. It keeps nothing of it: not the right, and not the name that a host
// logs in with, which stands in the answer and nowhere else.

const (
	callAttach = "attach"
	callSave   = "save"
	callWake   = "wake"
	callSync   = "agentsync"

	outAttached = "attached"
	outSaved    = "saved"
	outWoken    = "woken"
	outInStore  = "in_store" // everything written before the call is in the object store
	outNotDone  = "not_done" // the process said no; the reason is its code. A save may have ended its right

	rightLimit = 30 * time.Second // of the call to the process, but not of agentsync; the wait for the volume's turn is not in it
)

var outOf = map[string]string{callAttach: outAttached, callSave: outSaved, callWake: outWoken, callSync: outInStore}

// noes are the refusals of the process that this program knows, each with its
// status and with whether the same call may be sent again. Every other answer that
// is not a done one leaves it open what happened.
var noes = map[string]struct {
	status int
	again  bool
	only   string // the one call that has this answer
	text   string
}{
	"right_mismatch":             {409, false, "", "another right is the current one; nothing was changed"},
	"attach_busy":                {409, true, "", "an attach, a save, a detach or the last commands of the host before are not over"},
	"attach_record_uncertain":    {409, false, "", "it is not certain what right is on the disk; detach and claim the volume"},
	"volume_faulted":             {409, false, "", "the volume's local store has stopped after a disk error"},
	"closing":                    {409, false, "", "the volume is closing"},
	"not_saved":                  {409, false, callWake, "the right is not saved: do not use the memory image; attach, and boot"},
	"right_not_alive":            {409, false, callSave, "nothing is saved: do not use the memory image; attach, and boot"},
	"not_in_store":               {409, true, callSync, "not everything is in the object store; send the same call again"},
	"stopping":                   {409, true, callSync, "the volume is being stopped; the answer of the stop says what is saved"},
	"named_incarnation_mismatch": {409, false, "", "the volume has another holder's number now; nothing was changed"},
	"volume_not_served":          {404, false, "", "the process does not serve this volume; nothing was changed"},
	"bad_request":                {400, false, "", "the process did not take the call; host is a label of 1 to 64 printable characters; nothing was changed"},
}

// causeForm is a code, and no text that could have a host's name in it.
var causeForm = regexp.MustCompile(`^[a-z][a-z_]{0,39}$`)

type rightCall struct {
	Volume string  `json:"volume"`
	Seen   *uint64 `json:"seen"`
	Expect string  `json:"expect"` // attach: the current right, or none
	Right  string  `json:"right"`  // save, wake, agentsync
	Host   string  `json:"host"`   // attach, wake: a label
}

func (c rightCall) badFor(call string) error {
	if err := badCall(c.Volume, c.Seen); err != nil {
		return err
	}
	if (c.Expect != "") != (call == callAttach) || (c.Right != "") != (call != callAttach) || (c.Host != "") != (call == callAttach || call == callWake) {
		return errors.New("beside volume and seen, attach needs expect and host, save and agentsync need right, wake needs right and host, and none takes another field")
	}
	return nil
}

func (n *Node) passRight(ctx context.Context, call string, c rightCall) Answer {
	v := n.volume(c.Volume)
	if a := n.takeFor(ctx, v); a != nil {
		return *a
	}
	disk := ""
	defer func() { n.wake(disk) }() // list shows the door soon
	done := sync.OnceFunc(v.done)
	defer done()
	d, w, _, bad := n.find(c.Volume)
	if bad != nil {
		return Answer{Outcome: outRefused, Reason: bad.reason, Detail: bad.detail}
	}
	disk = d.permit.ID
	err := n.makeSafe(v, d, &w)
	d.close()
	if err != nil {
		return Answer{Outcome: outNotKnown, Reason: "wish_not_safe", Detail: fmt.Sprintf("%s (%v)", notSafeText, err)}
	}
	refused := func(reason, format string, a ...any) Answer {
		return Answer{Outcome: outRefused, Reason: reason, Detail: fmt.Sprintf(format, a...), N: *w.N, Want: w.Want, Address: w.address()}
	}
	if *c.Seen != *w.N {
		return refused("another_number", "the volume's number is %d; you have seen %d", *w.N, *c.Seen)
	}
	if w.Want != wantRun {
		return refused("not_serving", "the volume is stopped")
	}
	if !w.hasRights() {
		return refused("no_rights", "the volume runs without --attach-rights or without --chunk-control-endpoint")
	}
	units, err := unitsOf(context.Background(), v.id)
	if err != nil {
		return refused("units_not_known", "systemd does not tell which processes of the volume run: %v", err)
	}
	// /status is not asked: it has no answer while the disk has none. The answer
	// for the door says more, and a process that is not ready refuses by itself.
	if _, there := find(units, unitName(v.id, *w.N)); !there {
		return refused("not_serving", "no process of the volume runs; read list")
	}
	of := context.Background()
	if call == callSync {
		of = ctx
		done() // it can take minutes, and a stop goes before it
	}
	a := askAndPass(of, w.wish, v.id, call, c)
	a.N, a.Want = *w.N, w.Want
	if a.Address == "" {
		a.Address = w.address()
	}
	return a
}

// askAndPass sends nothing to a process that does not tell whom a call has to name.
func askAndPass(ctx context.Context, w wish, id, call string, c rightCall) Answer {
	door, err := askDoor(ctx, w, id)
	if err != nil {
		return Answer{Outcome: outRefused, Reason: "right_not_known", Detail: fmt.Sprintf("the volume's process does not tell its right, and nothing was sent: %v", err)}
	}
	return passOn(ctx, w, call, c, door.At)
}

// limitOf: a save in the object store takes as long as it takes.
func limitOf(ctx context.Context, call string) (context.Context, context.CancelFunc) {
	if call == callSync {
		return context.WithCancel(ctx)
	}
	return context.WithTimeout(ctx, rightLimit)
}

// passOn sends the call to the volume's process, once.
func passOn(ctx context.Context, w wish, call string, c rightCall, at string) Answer {
	ctx, cancel := limitOf(ctx, call)
	defer cancel()
	path, body := "/chunk/attach", map[string]any{"volumeID": w.arg("--named-volume"), "at": at}
	switch call {
	case callAttach:
		body["expect"], body["host"] = c.Expect, c.Host
	case callSave:
		path, body["right"] = "/chunk/save", c.Right
	case callSync:
		path, body["right"] = "/chunk/sync", c.Right
	case callWake:
		body["expect"], body["host"], body["wake"] = c.Right, c.Host, true
	}
	lost := func(why string) Answer {
		if call == callSync {
			return Answer{Outcome: outNotKnown, Reason: call + "_not_answered", Again: true,
				Detail: "whether everything is in the object store is not known (" + why + "); send the same call again"}
		}
		return Answer{Outcome: outNotKnown, Reason: call + "_not_answered",
			Detail: "whether it was done is not known (" + why + "): do not use a memory image of this save or wake; attach with the right that list shows, and boot"}
	}
	b, err := json.Marshal(body)
	if err != nil {
		return Answer{Outcome: outRefused, Reason: "not_understood", Detail: err.Error()}
	}
	status, b, err := askVolume(ctx, w, http.MethodPost, path, b)
	if err != nil {
		return lost(err.Error())
	}
	var r struct {
		VolumeID, Right, HostNQN, HostID, DHCHAPSecret, Address string
		CutLSN                                                  *uint64
		HeadGen                                                 uint64
		Code, Cause                                             string
		Retryable                                               bool
	}
	if json.Unmarshal(b, &r) != nil { // no text of the answer is told: it may have the name
		return lost("its answer cannot be read")
	}
	named := r.HostNQN != "" || r.HostID != "" || r.DHCHAPSecret != ""
	if status != http.StatusOK {
		no, known := noes[r.Code]
		if !known || status != no.status || r.Retryable != no.again || no.only != "" && no.only != call || named {
			return lost("its answer is no refusal that this program knows")
		}
		a := Answer{Outcome: outNotDone, Reason: r.Code, Detail: no.text, Again: no.again}
		if causeForm.MatchString(r.Cause) {
			a.Detail += " (" + r.Cause + ")"
		}
		return a
	}
	fits := r.Code == "" && !r.Retryable && r.VolumeID == w.arg("--named-volume")
	switch call {
	case callSave:
		fits = fits && r.Right == c.Right && !named
	case callSync:
		fits = fits && r.Right == c.Right && !named && r.HeadGen > 0 && r.CutLSN != nil
	default:
		fits = fits && isNext(r.Right, cmp.Or(c.Expect, c.Right)) && r.HostID != "" && r.HostNQN == "nqn.2014-08.org.nvmexpress:uuid:"+r.HostID && sameAddress(r.Address, w.address())
		if w.on("--nvme-login") {
			fits = fits && isLoginSecret(r.DHCHAPSecret)
		} else {
			fits = fits && r.DHCHAPSecret == ""
		}
	}
	if !fits {
		return lost("its answer does not fit the call")
	}
	if call != callSync {
		r.CutLSN = nil
	}
	return Answer{Outcome: outOf[call], Position: r.CutLSN, Right: r.Right, HostNQN: r.HostNQN, HostID: r.HostID, DHCHAPSecret: r.DHCHAPSecret, Address: r.Address}
}

// isLoginSecret: DHHC-1:00:, 32 bytes with their checksum in base64, and a colon.
// A host takes no other one.
func isLoginSecret(s string) bool {
	s, begins := strings.CutPrefix(s, "DHHC-1:00:")
	s, ends := strings.CutSuffix(s, ":")
	b, err := base64.StdEncoding.DecodeString(s)
	return begins && ends && len(s) == 48 && err == nil && len(b) == 36 &&
		crc32.ChecksumIEEE(b[:32]) == binary.LittleEndian.Uint32(b[32:])
}

// sameAddress: the wish keeps an address as the set-up spells it, and the process
// tells the one of its listener.
func sameAddress(a, b string) bool {
	x, errX := netip.ParseAddrPort(a)
	y, errY := netip.ParseAddrPort(b)
	return errX == nil && errY == nil && x.Port() == y.Port() && x.Addr().Unmap() == y.Addr().Unmap()
}

// isNext: a right is "<copy>.<number>", and each attach or wake makes the next
// number of the same copy. The first one of a copy is 1; its name is new here.
func isNext(right, before string) bool {
	i := strings.LastIndexByte(right, '.')
	if i < 1 {
		return false
	}
	if before == "none" {
		return right[i+1:] == "1"
	}
	j := strings.LastIndexByte(before, '.')
	n, err := strconv.ParseUint(before[j+1:], 10, 64)
	return j > 0 && err == nil && n > 0 && n < math.MaxUint64 && right == before[:j+1]+strconv.FormatUint(n+1, 10)
}

// doorState is what a volume's process tells of its right. For the eye: no call
// decides from it, and saved here is no answer to a save.
type doorState struct{ VolumeID, Right, Door, At string }

func askDoor(ctx context.Context, w wish, id string) (s doorState, err error) {
	ctx, cancel := context.WithTimeout(ctx, probeLimit)
	defer cancel()
	status, b, err := askVolume(ctx, w, http.MethodGet, "/chunk/attach?volume="+url.QueryEscape(w.arg("--named-volume")), nil)
	if err == nil && status != http.StatusOK {
		err = fmt.Errorf("status %d", status)
	}
	if err == nil {
		err = json.Unmarshal(b, &s)
	}
	if err == nil && (s.VolumeID != w.arg("--named-volume") || s.Door == "" || !isHolder(s.At, id)) {
		err = errors.New("its answer is not one for this volume")
	}
	return s, err
}

// isHolder: at is "<id>,<epoch>" of this volume, as the process checks it.
func isHolder(at, id string) bool {
	of, text, _ := strings.Cut(at, ",")
	epoch, err := strconv.ParseUint(text, 10, 64)
	return of == id && err == nil && epoch > 0 && strconv.FormatUint(epoch, 10) == text
}

// volumeClient makes a connection for each request, so nothing is sent a second
// time over a new one, and it follows no answer to another place.
var volumeClient = &http.Client{Transport: &http.Transport{DisableKeepAlives: true},
	CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}

func askVolume(ctx context.Context, w wish, method, path string, body []byte) (int, []byte, error) {
	req, err := http.NewRequestWithContext(ctx, method, "http://"+w.arg("--status-addr")+path, bytes.NewReader(body))
	if err != nil {
		return 0, nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := rpcanswer.DoHTTP(volumeClient, req, rpcanswer.Unsent)
	if err != nil {
		return 0, nil, err
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, maxFile+1))
	if err == nil && len(b) > maxFile {
		err = errors.New("its answer is too long")
	}
	return resp.StatusCode, b, err
}

func (w wish) hasRights() bool { return w.on("--attach-rights") && w.on("--chunk-control-endpoint") }

// on: the last one counts, as for the process.
func (w wish) on(name string) (on bool) {
	for _, a := range w.Args {
		if word, value, joined := strings.Cut(a, "="); word == name {
			on = !joined || value == "true"
		}
	}
	return on
}
