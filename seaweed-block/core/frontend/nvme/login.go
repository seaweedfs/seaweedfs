package nvme

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"encoding/binary"
	"net"
	"time"
)

// The login of a volume with rights (NeedLogin; model LoginGate): first the
// proof, then the place. A Connect compares its right but enters nothing. The
// answer says "login needed", with a controller number that is only reserved.
// The proof is what takes the place, by the same step that a Connect without a
// login takes. Until then the connection has no part in the sessions and may
// send only the commands of the login. A login that fails ends its own
// connection and nothing else.

const (
	// loginTime is how long a connection may take from its accept to its proof.
	loginTime = 5 * time.Second
	// maxNotIn is how many connections of a volume may be not in yet. A Linux
	// host needs 9: one for the admin queue and one for each data queue.
	maxNotIn = 32
	// maxLoginMessage is what one answer to a host's receive command fills at most.
	maxLoginMessage = 4096
)

// The steps of a login: what the connection may send next.
type loginStep uint8

const (
	loginConnect   loginStep = iota // Connect
	loginNegotiate                  // its first message
	loginFetchChallenge
	loginReply // its proof
	loginFetchSuccess
	loginFetchFailure
)

// openLogin is a connection that is not in yet. It has one of the maxNotIn places.
type openLogin struct {
	until time.Time // the end of loginTime

	// Guarded by the target's ctrlMu.
	proven bool // the proof was right and in time: the time limit is over
	late   bool // the time limit was first: no proof counts any more
	left   bool // the place is given back
	number uint16

	// The rest belongs to the connection's own goroutine.
	step        loginStep
	connect     connect
	ctrl        *adminController // data queue: the login that had the place at the Connect
	right       string
	transaction uint16
	sequence    uint32
	challenge   [loginHash]byte
	reason      byte
	refused     uint16    // the right proof did not let it in: the answer to its fetch
	fetchUntil  time.Time // no answer to that fetch from then on
	why         string    // for the log; "" is told already
}

const notThrough = "it ended before its login was through"

// NeedLogin lets the host of the current right in only after it has shown that
// it holds the right's secret. Call it after UseRights and before Start.
func (t *Target) NeedLogin() { t.rights.needLogin = true }

// takePlace is asked before a worker is started for a connection. It returns nil
// and false if there is no place, nil and true without a login.
func (t *Target) takePlace() (*openLogin, bool) {
	if t.rights == nil || !t.rights.needLogin {
		return nil, true
	}
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	if t.notIn == maxNotIn {
		t.stats.loginsWithoutPlace.Add(1)
		return nil, false
	}
	t.notIn++
	return &openLogin{until: time.Now().Add(loginTime), why: notThrough}, true
}

// leavePlace gives the place back, once: when the session is in, or else when its
// worker has ended. The caller holds ctrlMu.
func (t *Target) leavePlace(l *openLogin) {
	if l == nil || l.left {
		return
	}
	l.left = true
	t.notIn--
	if l.number != 0 {
		delete(t.reserved, l.number)
	}
}

// endOpenLogin is called when the worker of a connection has ended.
func (t *Target) endOpenLogin(l *openLogin, conn net.Conn) {
	if l == nil {
		return
	}
	t.ctrlMu.Lock()
	in, late := l.left, l.late
	t.leavePlace(l)
	t.ctrlMu.Unlock()
	if in {
		return
	}
	t.stats.loginsFailed.Add(1)
	if l.why == "" {
		return
	}
	if late && l.why == notThrough {
		l.why = "it did not log in within " + loginTime.String()
	}
	right := l.right
	if right == "" {
		right = "not named"
	}
	t.logger.Printf("nvme: volume %s: connection of %s not let in, right %s, qid=%d: %s", t.rights.volume, conn.RemoteAddr(), right, l.connect.qid, l.why)
}

// loginLate is whether the time limit ends the connection of l: a proof that was
// first has ended the limit.
func (t *Target) loginLate(l *openLogin) bool {
	if hook := t.testBeforeLoginLate; hook != nil {
		hook()
	}
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	l.late = !l.proven
	return l.late
}

// reserve compares the Connect of l as an entry does and enters nothing. It
// returns the controller number for the answer, or 0 and the refusal.
func (t *Target) reserve(l *openLogin) (number uint16, refused uint16, reason string) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	cd := &l.connect.data
	if l.connect.qid != 0 {
		if l.ctrl, refused, reason = t.claimed(cd); l.ctrl == nil {
			return 0, refused, reason
		}
		number = l.ctrl.cntlID
	} else {
		if refused = t.rights.refuse(cd); refused != 0 {
			return 0, refused, ""
		}
		number = t.newCntlID()
		l.number = number
		t.reserved[number] = struct{}{}
	}
	l.right = t.rights.right()
	return number, 0, ""
}

// prove compares the host's proof, in one step with the time limit and with the
// right as it is now. It returns the status of a refusal, or else why the proof
// does not count.
func (t *Target) prove(l *openLogin, proof [loginHash]byte) (refused uint16, why string) {
	t.ctrlMu.Lock()
	defer t.ctrlMu.Unlock()
	r, cd := t.rights, &l.connect.data
	if refused := r.refuse(cd); refused != 0 {
		return refused, "its right ended before its proof came"
	}
	// The timer can be late, so the time itself is compared.
	if l.late || !time.Now().Before(l.until) {
		return 0, "its proof came too late"
	}
	want := loginProof(r.secret, l.challenge, l.sequence, l.transaction, cd.HostNQN, cd.SubNQN)
	if !hmac.Equal(want[:], proof[:]) {
		return 0, "its proof is wrong"
	}
	l.proven = true
	return 0, ""
}

// startLogin answers a Connect with a login still open.
func (s *Session) startLogin(req *Request, c connect) error {
	l := s.login
	l.connect = c
	number, refused, reason := s.target.reserve(l)
	if number == 0 {
		req.resp.Status, req.resp.DW0 = s.notEntered(&l.connect, refused, reason)
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	s.queueSize, s.flowCtlOff = c.queueSize, c.flowCtlOff
	s.advanceSQHD()
	l.step = loginNegotiate
	req.resp.DW0 = uint32(number) | loginNeeded
	s.enqueueResponse(&response{resp: req.resp})
	return nil
}

// dispatchBeforeLogin is the gate of a connection that is not in: one Connect,
// and then the commands of the login in their order. Anything else is refused,
// and so is a Connect that does not fit; either ends the connection.
func (s *Session) dispatchBeforeLogin(ctx context.Context, req *Request) error {
	l, cmd := s.login, &req.capsule
	if l.step == loginConnect {
		if cmd.OpCode == adminFabric && cmd.FCType == fcConnect {
			if err := s.handleFabric(ctx, req); err != nil || l.step != loginConnect {
				return err
			}
			l.why = "" // handleFabric has told it
			return errDisconnect
		}
		return s.refuseBeforeLogin(req, "it sent a command before its Connect")
	}
	s.advanceSQHD()
	send := l.step == loginNegotiate || l.step == loginReply
	switch {
	case cmd.OpCode != adminFabric || cmd.FCType != fcAuthSend && cmd.FCType != fcAuthReceive:
		return s.refuseBeforeLogin(req, "it sent another command before its login was through")
	case send != (cmd.FCType == fcAuthSend):
		return s.refuseBeforeLogin(req, "it sent the commands of the login in a wrong order")
	case cmd.D10>>8 != loginProtocol<<16|0x0101:
		return s.refuseBeforeLogin(req, "it asked for another protocol of login")
	case send:
		return s.receiveLogin(ctx, req)
	}
	return s.answerLogin(req)
}

func (s *Session) refuseBeforeLogin(req *Request, why string) error {
	s.login.why = why
	req.resp.Status = MakeStatusField(SCTCommandSpecific, SCAuthenticationRequired, true)
	s.enqueueResponse(&response{resp: req.resp})
	return errDisconnect // the answer goes out, and the connection ends
}

// receiveLogin takes a message of the host. One that does not fit gets its answer
// from the next command, the failure message.
func (s *Session) receiveLogin(ctx context.Context, req *Request) error {
	l := s.login
	if n := len(req.payload); n == 0 || uint64(req.capsule.D11) != uint64(n) {
		return s.refuseBeforeLogin(req, "the length of its login message is wrong")
	}
	if l.step == loginNegotiate {
		if l.transaction, l.reason = parseLoginNegotiate(req.payload); l.reason != 0 {
			l.step, l.why = loginFetchFailure, "its first login message does not fit"
		} else {
			l.step = loginFetchChallenge
		}
		s.enqueueResponse(&response{resp: req.resp})
		return nil
	}
	l.step, l.why = loginFetchFailure, "its login reply does not fit"
	var proof [loginHash]byte
	if proof, l.reason = parseLoginReply(req.payload, l.transaction); l.reason == 0 {
		l.reason = loginFailed
		l.refused, l.why = s.target.prove(l, proof)
		if l.why == "" {
			l.refused, _ = s.enter(ctx, &l.connect)
			l.step = loginFetchSuccess
		}
	}
	if l.refused != 0 {
		// A status and not the failure message: it says whether to try again. It is
		// told to the next command. As the answer to this one it would make a Linux
		// host send one more message and, the connection gone, wait a minute.
		l.step = loginFetchFailure
		// The proof has ended the first limit. This one is also for the answers: a
		// host that does not read them would keep its place.
		l.fetchUntil = time.Now().Add(loginTime)
		if err := s.conn.SetDeadline(l.fetchUntil); err != nil {
			return err
		}
	}
	s.enqueueResponse(&response{resp: req.resp})
	return nil
}

// answerLogin gives the host the message that it fetches.
func (s *Session) answerLogin(req *Request) error {
	l := s.login
	if l.refused != 0 {
		if !time.Now().Before(l.fetchUntil) { // the deadline can be late
			return errDisconnect
		}
		req.resp.Status = l.refused
		s.enqueueResponse(&response{resp: req.resp})
		if l.refused == MakeStatusField(SCTCommandSpecific, SCConnectControllerBusy, false) {
			// Linux sends this command again on the same connection, up to 5 times.
			// Each gets the same answer: without one it waits a minute.
			return nil
		}
		return errDisconnect
	}
	var message []byte
	var end error
	switch l.step {
	case loginFetchChallenge:
		var b [loginHash + 4]byte
		_, _ = rand.Read(b[:]) // never fails (crypto/rand)
		copy(l.challenge[:], b[4:])
		l.sequence = binary.LittleEndian.Uint32(b[:]) | 1 // 0 has a meaning of its own
		message = loginChallenge(l.transaction, l.sequence, l.challenge)
	case loginFetchSuccess:
		message = loginSuccess(l.transaction)
	default:
		message, end = loginFailure(l.transaction, l.reason), errDisconnect
	}
	size := min(int64(req.capsule.D11), maxLoginMessage)
	if size < int64(len(message)) {
		return s.refuseBeforeLogin(req, "it left no room for the login message")
	}
	switch l.step {
	case loginFetchChallenge:
		l.step = loginReply
	case loginFetchSuccess:
		s.login = nil
	}
	s.enqueueResponse(&response{resp: req.resp, c2hData: append(message, make([]byte, int(size)-len(message))...)})
	return end
}
