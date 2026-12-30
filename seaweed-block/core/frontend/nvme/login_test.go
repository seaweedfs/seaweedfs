package nvme_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"hash/crc32"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
)

// The login: a host shows that it has the secret of the right. First the proof,
// then the place: until then it changes nothing and gets nothing.
//
// Each finding has its kind: [danger] somebody without the proof got something,
// or the host with the right lost something; [design] it is not as the design
// says. "NOT JUDGED": the run did not come to the state it is about.
const (
	danger = "[danger] "
	design = "[design] "

	doNotRetry   = 0x8000 // of a status
	authRequired = 0x0322 // the status 91h, authentication required; without Do Not Retry

	loginTime  = 5 * time.Second // the time of one login
	openLogins = 32              // at most, of one volume
)

// uses counts what comes to the store.
type uses struct {
	frontend.Backend
	n atomic.Int64
}

func (u *uses) Read(ctx context.Context, off int64, p []byte) (int, error) {
	u.n.Add(1)
	return u.Backend.Read(ctx, off, p)
}

func (u *uses) Sync(ctx context.Context) error {
	u.n.Add(1)
	return u.Backend.Sync(ctx)
}

type loginRig struct {
	*attachRig
	uses *uses
}

func newLoginRig(t *testing.T, prepare ...func(*nvme.Target)) *loginRig {
	t.Helper()
	r := &loginRig{attachRig: newAttachRig(t, t.TempDir(), "c1", nil, append(prepare, needLogin)...)}
	r.uses = &uses{Backend: r.store.Backend}
	r.store.Backend = r.uses // no connection is there yet
	return r
}

// used is how many commands have come to the store.
func (r *loginRig) used() int64 { return r.uses.n.Load() + int64(len(r.store.writes())+r.store.held()) }

// granted is what an attach gives its host.
type granted struct {
	hostPair
	right, secret string
}

func someSecret() string {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	key = binary.LittleEndian.AppendUint32(key, crc32.ChecksumIEEE(key))
	return "DHHC-1:00:" + base64.StdEncoding.EncodeToString(key) + ":"
}

// grant attaches label. An answer without a secret is a finding, and the test
// goes on with a made-up one to show what the target does.
func (r *loginRig) grant(expect, label string) granted {
	r.t.Helper()
	a, err := r.target.Attach(expect, label)
	if err != nil {
		r.t.Fatalf("attach for %s: %v", label, err)
	}
	return r.given(a)
}

// given is what the answer of an attach or a wake gives.
func (r *loginRig) given(a nvme.AttachedHost) granted {
	r.t.Helper()
	g := granted{hostPair: hostPair{name: a.HostNQN}, right: a.Right, secret: secretOf(a)}
	id, err := hex.DecodeString(strings.ReplaceAll(a.HostID, "-", ""))
	if err != nil || copy(g.id[:], id) != 16 {
		r.t.Fatalf("the host identifier %q: %v", a.HostID, err)
	}
	if _, hash, err := keyOf(g.secret); err != nil || hash != "00" {
		r.t.Errorf(design+"right %s: the answer has no secret that Linux takes (hash %q, %v)", a.Right, hash, err)
		g.secret = someSecret()
	}
	return g
}

// begun connects a queue and says if the target asks for the login.
func (r *loginRig) begun(what string, p hostPair, queue, controller uint16) (*host, got1) {
	r.t.Helper()
	h := r.newHost(p)
	g := h.connect(queue, controller)
	if g.ok() && g.dw0&askLogin == 0 {
		r.t.Errorf(design+"%s: the Connect was answered with success and asks for no login", what)
	}
	return h, g
}

// atChallenge is a connection whose login has the target's challenge. false: it
// did not get so far; why is said.
func (r *loginRig) atChallenge(what string, p hostPair, queue, controller uint16) (*host, uint16, challenge, bool) {
	r.t.Helper()
	h, g := r.begun(what, p, queue, controller)
	if !g.ok() {
		r.t.Errorf("NOT JUDGED: %s: Connect: %v", what, g)
		return h, 0, challenge{}, false
	}
	c, err := h.challenged()
	if err != nil {
		r.t.Errorf("NOT JUDGED: %s: %v", what, err)
	}
	return h, uint16(g.dw0), c, err == nil
}

// enter logs a queue of the host with the right in.
func (r *loginRig) enter(what string, g granted, queue, controller uint16) (*host, uint16) {
	r.t.Helper()
	h, n, c, ok := r.atChallenge(what, g.hostPair, queue, controller)
	if ok {
		if v := h.judge(h.reply(h.proof(g.secret, c))); !v.in {
			r.t.Fatalf(design+"%s with the right secret: %v; want it in", what, v)
		}
	}
	return h, n
}

// connected is a whole host with the right: its admin and its data queue.
func (r *loginRig) connected(what string, g granted) (admin, data *host, controller uint16) {
	r.t.Helper()
	admin, controller = r.enter(what+", admin queue", g, 0, 0xffff)
	data, _ = r.enter(what+", data queue", g, 1, controller)
	return admin, data, controller
}

func (h *host) write(lba uint32, tag byte) got1 {
	return h.ask(h.command(0x01, 0, lba, 0, 0), bytes.Repeat([]byte{tag}, int(nvme.DefaultBlockSize)), 0)
}

// writes makes a write of the host with the right; false is a finding.
func (r *loginRig) writes(what string, data *host, lba uint32, tag byte) bool {
	r.t.Helper()
	if g := data.write(lba, tag); !g.ok() || !r.store.has(int64(lba), tag) {
		r.t.Errorf(danger+"%s: the write of the host with the right: %v, in the store: %t", what, g, r.store.has(int64(lba), tag))
		return false
	}
	return true
}

// isEnded waits until the target has nothing to do and says if it has ended h.
func (r *loginRig) isEnded(h *host) bool {
	r.settle()
	return h.ended.Load()
}

// out checks a host whose proof was not given or not taken: it can do nothing,
// it learns nothing, and its connection ends.
func (r *loginRig) out(what string, h *host, secrets ...string) {
	r.t.Helper()
	before := r.used()
	if h.queue == 0 {
		if g := h.ask(h.command(0x06, 0, 0), nil, 4096); g.ok() {
			r.t.Errorf(danger+"%s: Identify is answered: the volume has %d blocks", what, binary.LittleEndian.Uint64(append(g.data, make([]byte, 8)...)))
		}
	} else if g := h.write(99, '!'); g.ok() {
		r.t.Errorf(danger+"%s: a write is answered with success", what)
	}
	if !r.isEnded(h) {
		r.t.Errorf(design+"%s: the connection goes on", what)
		_ = h.conn.Close()
		r.settle()
	}
	if n := r.used() - before; n != 0 {
		r.t.Errorf(danger+"%s: %d commands came to the store", what, n)
	}
	for _, s := range secrets {
		if s != "" && bytes.Contains(h.seen, []byte(s)) {
			r.t.Errorf(danger+"%s: the target has told %q", what, s)
		}
	}
}

// Only the host with the secret of the current right gets in.
func TestLoginOnlyWithTheSecretOfTheRight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, other := newLoginRig(t), newLoginRig(t)
		a := r.grant("none", "vm-a")
		b := r.grant(a.right, "vm-b")
		c := other.grant("none", "vm-c")
		if a.secret == b.secret || b.secret == c.secret {
			t.Errorf(design+"two rights have one secret (volume before %t, other volume %t)", a.secret == b.secret, b.secret == c.secret)
		}

		h, g := r.begun("the right before", a.hostPair, 0, 0xffff)
		if g.err != nil || g.status != statusNoRight {
			t.Errorf(design+"the name of the right before: %v; want it refused at the Connect, 0x%04x", g, statusNoRight)
		}
		r.out("the right before", h, b.right, b.name)

		for _, row := range []struct {
			what  string
			reply func(h *host, c challenge) []byte
		}{
			{"a wrong secret", func(h *host, c challenge) []byte { return h.reply(h.proof(someSecret(), c)) }},
			{"the secret of another volume", func(h *host, ch challenge) []byte { return h.reply(h.proof(c.secret, ch)) }},
			{"the secret of the number before", func(h *host, c challenge) []byte { return h.reply(h.proof(a.secret, c)) }},
			{"no login", nil},
			{"an empty proof", func(h *host, c challenge) []byte { return h.reply(nil) }},
			{"half of the right proof", func(h *host, c challenge) []byte { return h.reply(h.proof(b.secret, c)[:16]) }},
			{"a message that ends inside the right proof", func(h *host, c challenge) []byte { return h.reply(h.proof(b.secret, c))[:16+31] }},
			{"zeros", func(h *host, c challenge) []byte { return h.reply(make([]byte, 32)) }},
			{"the right proof with one bit changed", func(h *host, c challenge) []byte {
				p := h.proof(b.secret, c)
				p[31] ^= 1
				return h.reply(p)
			}},
		} {
			if row.reply == nil {
				h, _ := r.begun(row.what, b.hostPair, 0, 0xffff)
				r.out(row.what, h, b.right, b.secret)
				continue
			}
			h, _, c, ok := r.atChallenge(row.what, b.hostPair, 0, 0xffff)
			if ok {
				if v := h.judge(row.reply(h, c)); v.in {
					t.Errorf(danger+"%s: %v", row.what, v)
				} else if !v.sent {
					t.Errorf("NOT JUDGED: %s: %v", row.what, v)
				} else if row.what == "a wrong secret" && !strings.HasPrefix(v.why, "failure,") {
					t.Errorf(design+"%s: %v; want the login's failure message before the end, so that Linux stops by itself", row.what, v)
				}
			}
			r.out(row.what, h, b.right, b.secret)
		}

		admin, data, _ := r.connected("the right secret", b)
		if g := admin.ask(admin.command(0x06, 0, 0), nil, 4096); !g.ok() || len(g.data) != 4096 {
			t.Errorf(design+"the right secret: Identify: %v", g)
		}
		r.writes("the right secret", data, 1, 'b')
		for _, s := range []string{a.secret, b.secret, c.secret} {
			if strings.Contains(r.logs.String(), s) {
				t.Errorf(danger + "the log has a secret")
			}
		}
	})
}

// spans writes numbers as 00-05 08.
func spans(ns []int) string {
	var b strings.Builder
	for i := 0; i < len(ns); {
		j := i
		for j+1 < len(ns) && ns[j+1] == ns[j]+1 {
			j++
		}
		fmt.Fprintf(&b, " %02x", ns[i])
		if j > i {
			fmt.Fprintf(&b, "-%02x", ns[j])
		}
		i = j + 1
	}
	return b.String()
}

// Before the login is through every command but its own two is refused and
// ends the connection, on both queues and at each step of the login.
func TestLoginBeforeItNothingElse(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		_, _, controller := r.connected("the host with the right", a)
		for queue, where := range []string{"admin queue", "data queue"} {
			if queue == 0 {
				controller = 0xffff
			} else {
				_, controller = r.enter("the host with the right again", a, 0, 0xffff)
			}
			for step, when := range []string{"after the Connect", "after the negotiation", "at the challenge"} {
				formed := 0
				var done, open, stored [2][]int // the commands, and the fabrics commands
				for i := range 512 {
					op, fc, set := byte(i), byte(0), i>>8
					if set == 1 {
						op, fc = 0x7f, byte(i)
					}
					if set == 0 && op == 0x7f || set == 1 && (fc == fcAuthSend || fc == fcAuthReceive) {
						continue
					}
					h := r.newHost(a.hostPair)
					g := h.connect(uint16(queue), controller)
					ok := g.ok() && g.dw0&askLogin != 0
					if ok && step > 0 {
						ok = h.tell(h.negotiation()).ok()
					}
					if ok && step > 1 {
						ok = h.hear().ok()
					}
					if ok {
						formed++
					}
					before := r.used()
					// Bit 0 of an opcode: the data goes to the target.
					var data []byte
					if set == 0 && op&3 == 1 {
						data = make([]byte, nvme.DefaultBlockSize)
					}
					var words []uint32
					if set == 1 && fc == 0x04 {
						words = []uint32{1} // the property of eight bytes, CAP
					}
					if err := h.send(h.command(op, fc, words...), data, 4096); err == nil {
						r.settle()
						select {
						case g = <-h.in:
							if g.ok() && !(set == 1 && fc == 0x08) { // a Disconnect may say yes to its end
								done[set] = append(done[set], i&0xff)
							}
						default:
						}
					}
					if !r.isEnded(h) {
						open[set] = append(open[set], i&0xff)
					}
					_ = h.conn.Close()
					r.settle()
					if r.used() != before {
						stored[set] = append(stored[set], i&0xff)
					}
				}
				at := where + ", " + when
				if want := 255 + 254; formed != want {
					t.Errorf("NOT JUDGED: %s: %d of %d connections were in an open login", at, formed, want)
				}
				for set, kind := range []string{"commands", "fabrics commands"} {
					if n := done[set]; len(n) > 0 {
						t.Errorf(danger+"%s: %d %s are done:%s", at, len(n), kind, spans(n))
					}
					if n := stored[set]; len(n) > 0 {
						t.Errorf(danger+"%s: %d %s came to the store:%s", at, len(n), kind, spans(n))
					}
					if n := open[set]; len(n) > 0 {
						t.Errorf(design+"%s: %d %s do not end the connection:%s", at, len(n), kind, spans(n))
					}
				}
			}
		}
	})
}

// Somebody who knows the name, and not the secret, connects again and again
// and lets logins hang, on admin queues and on data queues for the session of the
// host with the right. That host goes on; the open logins are few, they end by
// themselves, and one that fails ends nothing but its own connection.
func TestLoginStrangerWithTheNameDisturbsNobody(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		const tries = 1000
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		admin, data, number := r.connected("the host with the right", a)
		var strangers []*host
		openNow := func() (n int) {
			r.settle()
			for _, h := range strangers {
				if !h.ended.Load() {
					n++
				}
			}
			return n
		}
		most, turned := 0, 0
		var asked, wrong [2]int // on admin and on data queues
		for i := range tries {
			h := r.newHost(a.hostPair)
			strangers = append(strangers, h)
			queue, controller := uint16(i%2), uint16(0xffff)
			if queue == 1 {
				controller = number
			}
			g := h.connect(queue, controller)
			if !g.ok() {
				turned++
				if g.err == nil && g.status&doNotRetry != 0 {
					t.Errorf(danger+"stranger %d, queue %d, beside %d open logins: %v; Do Not Retry stops the host with the right for good", i, queue, openNow(), g)
				}
			}
			if g.ok() && g.dw0&askLogin != 0 {
				asked[queue]++
				switch i / 2 % 4 { // 0: it hangs at once
				case 1:
					h.tell(h.negotiation())
				case 2:
					_, _ = h.challenged()
				case 3:
					if c, err := h.challenged(); err == nil {
						if v := h.judge(h.reply(h.proof(someSecret(), c))); v.in {
							t.Fatalf(danger+"stranger %d: %v", i, v)
						} else if v.sent {
							wrong[queue]++
						}
					}
				}
			}
			most = max(most, openNow())
			if admin.ended.Load() || data.ended.Load() {
				t.Fatalf(danger+"stranger %d with the name alone, queue %d (%v), has ended the session of the host with the right", i, queue, g)
			}
			if i%10 == 0 && !r.writes(fmt.Sprintf("beside stranger %d", i), data, uint32(i%64), 'a') {
				t.FailNow()
			}
		}
		if min(asked[0], asked[1], wrong[0], wrong[1], turned) == 0 {
			t.Errorf("NOT JUDGED: strangers asked for a login %v, wrong proofs given %v (admin, data), turned away %d; want each", asked, wrong, turned)
		}
		if most > openLogins {
			t.Errorf(design+"%d logins were open at one time, want at most %d", most, openLogins)
		}
		ctx, cancel := context.WithTimeout(t.Context(), loginTime+time.Second)
		defer cancel()
		if err := waits.Poll(ctx, "the open logins end", 100*time.Millisecond, func(context.Context) (bool, error) {
			return openNow() == 0, nil
		}); err != nil {
			t.Errorf(design+"%d logins are open %v after the last one began: %v", openNow(), loginTime+time.Second, err)
		}
		r.writes("after the strangers", data, 1, 'z')
		if admin.ended.Load() {
			t.Error(danger + "the admin queue of the host with the right has ended")
		}
		_, again, _ := r.connected("the host with the right again", a)
		r.writes("the new login", again, 2, 'y')
	})
}

// late judges a proof that came too late. Only one that was sent counts.
func (r *loginRig) late(what string, v verdict) {
	r.t.Helper()
	switch {
	case v.in:
		r.t.Errorf(danger+"%s: the late proof was taken", what)
	case !v.sent:
		r.t.Errorf("NOT JUDGED: %s: the late proof was not sent: %v", what, v)
	}
}

// An attach for another host comes between the Connect and the right proof,
// or while the login waits for the older session of its host.
func TestLoginRightEndsBeforeItIsThrough(t *testing.T) {
	t.Run("before the proof", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newLoginRig(t)
			a := r.grant("none", "vm-a")
			h, _, c, ok := r.atChallenge("vm-a", a.hostPair, 0, 0xffff)
			b := r.grant(a.right, "vm-b")
			if ok {
				r.late("vm-a", h.judge(h.reply(h.proof(a.secret, c))))
			}
			r.out("vm-a after the attach for vm-b", h, b.right, b.name, b.secret)
			_, data, _ := r.connected("vm-b", b)
			r.writes("vm-b", data, 1, 'b')
		})
	})
	t.Run("in the wait for the older session", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newLoginRig(t)
			a := r.grant("none", "vm-a")
			admin, data, _ := r.connected("vm-a", a)
			release := r.store.hold(7)
			t.Cleanup(release)
			if err := data.send(data.command(0x01, 0, 7, 0, 0), bytes.Repeat([]byte{'x'}, int(nvme.DefaultBlockSize)), 0); err != nil {
				t.Fatal(err)
			}
			r.settle()
			if r.store.held() != 1 {
				t.Fatalf("%d writes are inside the store, want the held one", r.store.held())
			}

			h := r.newHost(a.hostPair)
			if err := h.sendConnect(0, 0xffff); err != nil {
				t.Fatal(err)
			}
			if r.isEnded(admin) || data.ended.Load() {
				t.Error(danger + "the Connect alone, without a proof, has ended the older session")
			}
			var proved chan verdict
			select {
			case g := <-h.in:
				if !g.ok() || g.dw0&askLogin == 0 {
					t.Errorf("NOT JUDGED: the second login: Connect: %v, it asks for a login: %t", g, g.dw0&askLogin != 0)
					break
				}
				c, err := h.challenged()
				if err != nil {
					t.Errorf("NOT JUDGED: the second login: %v", err)
					break
				}
				if r.isEnded(admin) {
					t.Error(danger + "a login without a proof has ended the older session")
				}
				proved = make(chan verdict, 1)
				go func() { proved <- h.judge(h.reply(h.proof(a.secret, c))) }()
				r.settle()
				if !admin.ended.Load() || !data.ended.Load() {
					t.Error(design + "the proof was given and the older session goes on")
				}
				select {
				case v := <-proved:
					t.Errorf(danger+"the login was answered (%v) while a write of the older session was inside the store", v)
					proved <- v
				default:
				}
			default:
				t.Error("NOT JUDGED: the second login: its Connect waits, so the proof could not be sent")
			}

			gave := make(chan granted, 1)
			go func() {
				defer close(gave)
				gave <- r.grant(a.right, "vm-b")
			}()
			r.settle()
			select {
			case <-gave:
				t.Fatal(danger + "the attach for vm-b was answered while a write of vm-a was inside the store")
			default:
			}
			release()
			b, ok := <-gave
			if !ok {
				t.FailNow() // grant has said why
			}
			if proved != nil {
				r.late("the login of vm-a that waited", <-proved)
			}
			r.settle()
			r.out("the login of vm-a that waited", h, b.right, b.name, b.secret)
			_, dataB, _ := r.connected("vm-b", b)
			r.writes("vm-b", dataB, 7, 'b')
		})
	})
}

// What was heard on the network is of no use for another login.
func TestLoginRecordedProofIsWorthless(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r, other := newLoginRig(t), newLoginRig(t)
		a := r.grant("none", "vm-a")
		c := other.grant("none", "vm-c")

		admin, controller, first, ok := r.atChallenge("the login that is recorded", a.hostPair, 0, 0xffff)
		var recorded []byte
		if ok {
			recorded = admin.reply(admin.proof(a.secret, first))
			if v := admin.judge(recorded); !v.in {
				t.Fatalf(design+"the login that is recorded: %v", v)
			}
		}
		again := func(r *loginRig, what string, p hostPair, queue, controller uint16) {
			h, _, now, ok := r.atChallenge(what, p, queue, controller)
			if ok && recorded != nil {
				if bytes.Equal(now.value, first.value) {
					t.Errorf(danger+"%s: the target gives the same challenge again", what)
				}
				if v := h.judge(recorded); v.in {
					t.Errorf(danger+"%s: the recorded proof was taken", what)
				} else if !v.sent {
					t.Errorf("NOT JUDGED: %s: %v", what, v)
				}
			}
			r.out(what, h)
		}
		again(r, "the same volume, admin queue", a.hostPair, 0, 0xffff)
		again(r, "the same volume, data queue", a.hostPair, 1, controller)
		again(other, "another volume, with the name of its host", c.hostPair, 0, 0xffff)
		if h, g := other.begun("another volume, with the recorded name", a.hostPair, 0, 0xffff); g.err != nil || g.status != statusNoRight {
			t.Errorf(design+"another volume, with the recorded name: %v; want 0x%04x", g, statusNoRight)
			other.out("another volume, with the recorded name", h)
		}

		// Two data queues at one time: the proof of one on the other.
		q1, _, c1, ok1 := r.atChallenge("data queue 1", a.hostPair, 1, controller)
		q2, _, _, ok2 := r.atChallenge("data queue 2", a.hostPair, 2, controller)
		if ok1 && ok2 {
			right := q1.reply(q1.proof(a.secret, c1))
			if v := q2.judge(right); v.in {
				t.Errorf(danger+"the proof of data queue 1 was taken on data queue 2: %v", v)
			} else if !v.sent {
				t.Errorf("NOT JUDGED: data queue 2: %v", v)
			}
			if v := q1.judge(right); !v.in {
				t.Errorf(design+"data queue 1 with its own proof: %v", v)
			}
		}
		r.out("data queue 2 with the proof of data queue 1", q2)

		seen := map[string]int{}
		for i := range 100 {
			h := r.newHost(a.hostPair)
			if g := h.connect(0, 0xffff); !g.ok() || g.dw0&askLogin == 0 {
				t.Errorf("NOT JUDGED: login %d of 100 for their challenges: %v", i, g)
				break
			}
			ch, err := h.challenged()
			if err != nil {
				t.Errorf("NOT JUDGED: login %d of 100 for their challenges: %v", i, err)
				break
			}
			if j, twice := seen[string(ch.value)]; twice {
				t.Errorf(danger+"logins %d and %d have the same challenge", j, i)
			}
			seen[string(ch.value)] = i
			_ = h.conn.Close()
			r.settle()
		}
	})
}

// A data queue comes in only with its own proof, and only into the login
// whose number it named when it connected.
func TestLoginDataQueueBelongsToOneLogin(t *testing.T) {
	// refused judges a data queue that connected to controller n and then gives
	// the right proof.
	refused := func(r *loginRig, what string, g granted, n uint16) {
		h := r.newHost(g.hostPair)
		if a := h.connect(1, n); a.ok() {
			if a.dw0&askLogin == 0 {
				r.t.Errorf(design+"%s: the Connect was answered with success and asks for no login", what)
			} else if c, err := h.challenged(); err == nil {
				if v := h.judge(h.reply(h.proof(g.secret, c))); v.in {
					r.t.Errorf(danger+"%s: it is in", what)
				}
			}
		}
		r.out(what, h)
	}
	t.Run("before the admin login is through", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newLoginRig(t)
			a := r.grant("none", "vm-a")
			admin, n, c, ok := r.atChallenge("the admin queue", a.hostPair, 0, 0xffff)
			refused(r, "a data queue before the admin login is through", a, n)
			if ok {
				if v := admin.judge(admin.reply(admin.proof(a.secret, c))); !v.in {
					t.Fatalf(design+"the admin queue after the early data queue: %v", v)
				}
			}
			data, _ := r.enter("a data queue after it", a, 1, n)
			r.writes("a data queue after it", data, 1, 'a')
		})
	})
	t.Run("another number", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newLoginRig(t)
			a := r.grant("none", "vm-a")
			_, data, n := r.connected("vm-a", a)
			for _, other := range []uint16{0, n + 1, n + 100, 0xffff} {
				refused(r, fmt.Sprintf("a data queue for controller %d, the login has %d", other, n), a, other)
			}
			// The number of a login that is open and not through.
			_, m, _, ok := r.atChallenge("a second admin queue", a.hostPair, 0, 0xffff)
			if ok && m == n {
				t.Errorf(design+"the open login has the number %d of the one that is there", n)
			} else if ok {
				refused(r, "a data queue for the number of the open login", a, m)
				r.writes("after them", data, 1, 'a')
			}
		})
	})
	t.Run("after the right ended", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newLoginRig(t)
			a := r.grant("none", "vm-a")
			_, n := r.enter("vm-a", a, 0, 0xffff)
			h, _, c, ok := r.atChallenge("the data queue of vm-a", a.hostPair, 1, n)
			b := r.grant(a.right, "vm-b")
			if ok {
				r.late("the data queue of vm-a", h.judge(h.reply(h.proof(a.secret, c))))
			}
			r.out("the data queue of vm-a", h, b.right, b.name, b.secret)
			_, data, _ := r.connected("vm-b", b)
			r.writes("vm-b", data, 1, 'b')
		})
	})
	t.Run("the number is used again", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			r := newLoginRig(t)
			a := r.grant("none", "vm-a")
			before, n := r.enter("the first login", a, 0, 0xffff)
			h, _, c, ok := r.atChallenge("the data queue of the first login", a.hostPair, 1, n)
			_ = before.conn.Close()
			r.settle()
			nvme.SetTestNextControllerID(r.target, n)
			_, m := r.enter("the second login", a, 0, 0xffff)
			if m != n {
				t.Fatalf("NOT JUDGED: the second login has the number %d, not %d again", m, n)
			}
			if ok {
				r.late("the data queue of the first login", h.judge(h.reply(h.proof(a.secret, c))))
			}
			r.out("the data queue of the first login", h)
			data, _ := r.enter("the data queue of the second login", a, 1, m)
			r.writes("the second login", data, 1, 'a')
		})
	})
}

// The numbers of the logins go from 1 to 0xFFEF and round again, and one
// that a session or an open login has is passed over.
func TestLoginNumbersGoRound(t *testing.T) {
	const last = 0xffef
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		// open is a login without a proof; it must have the number want.
		open := func(what string, want uint16) *host {
			h, g := r.begun(what, a.hostPair, 0, 0xffff)
			if n := uint16(g.dw0); !g.ok() {
				t.Errorf("NOT JUDGED: %s: Connect: %v", what, g)
			} else if n != want {
				t.Errorf(design+"%s has the number 0x%04x, want 0x%04x", what, n, want)
			}
			return h
		}
		nvme.SetTestNextControllerID(r.target, last)
		first := open("the login at the last number", last)
		admin, data, n := r.connected("the host with the right", a)
		if n != 1 {
			t.Errorf(design+"after 0x%04x comes the number 0x%04x, want 0x0001", last, n)
		}
		// Once round: the last number is an open login's, 1 is the session's.
		nvme.SetTestNextControllerID(r.target, last)
		second := open("a login after one turn", 2)
		open("the next login", 3)
		if first.ended.Load() || second.ended.Load() {
			t.Errorf("NOT JUDGED: of the logins without a proof that hold their numbers, the first has ended: %t, the second: %t", first.ended.Load(), second.ended.Load())
		}
		if admin.ended.Load() || data.ended.Load() {
			t.Error(danger + "a login without a proof has ended the session whose number came again")
		} else {
			r.writes("after one turn", data, 1, 'a')
			q2, _ := r.enter("one more data queue of the session", a, 2, n)
			r.writes("one more data queue of the session", q2, 2, 'b')
		}
		// An ended login gives back its own number and no other.
		_ = second.conn.Close()
		r.settle()
		nvme.SetTestNextControllerID(r.target, n)
		open("a login after number 2 is free", 2)
		nvme.SetTestNextControllerID(r.target, 0xfff0)
		open("a login after the counter is past the last number", 4)
	})
}

// A session that is in takes no second login: both commands are refused and
// nothing changes.
func TestLoginOnlyOnceOnAConnection(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		admin, data, _ := r.connected("the host with the right", a)
		for _, h := range []*host{admin, data} {
			made := challenge{seq: 1, value: make([]byte, 32)}
			for _, step := range []struct {
				what string
				do   func() got1
			}{
				{"Authentication Receive at once", h.hear},
				{"a negotiation", func() got1 { return h.tell(h.negotiation()) }},
				{"Authentication Receive after it", h.hear},
				{"a reply with the right secret", func() got1 { return h.tell(h.reply(h.proof(a.secret, made))) }},
				{"Authentication Receive after the reply", h.hear},
			} {
				g := step.do()
				switch {
				case g.ok():
					t.Errorf(design+"queue %d: %s is done on a session that is in", h.queue, step.what)
				case g.err != nil || g.r2t:
					t.Errorf(design+"queue %d: %s: %v; want an error status", h.queue, step.what, g)
				case g.status&^doNotRetry == authRequired:
					t.Errorf(design+"queue %d: %s: %v: Linux begins a new login on this status", h.queue, step.what, g)
				}
			}
			if r.isEnded(admin) || data.ended.Load() {
				t.Fatalf(danger+"the login commands on queue %d have ended the session: admin %t, data %t", h.queue, admin.ended.Load(), data.ended.Load())
			}
			if g := admin.ask(admin.command(0x06, 0, 0), nil, 4096); !g.ok() {
				t.Errorf(danger+"after the login commands on queue %d: Identify: %v", h.queue, g)
			}
			r.writes(fmt.Sprintf("after the login commands on queue %d", h.queue), data, uint32(h.queue)+1, 'a')
		}
	})
}

// With 32 open logins, on admin and data queues together, the next Connect
// is turned away, even that of the session that is there, and may be tried
// again: when one open login has ended it is taken and the login goes through.
func TestLoginOpenLoginsAreLimited(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := newLoginRig(t)
		a := r.grant("none", "vm-a")
		admin, data, number := r.connected("the host with the right", a)
		var open [openLogins]*host
		for i := range open {
			queue, controller := uint16(i%2), uint16(0xffff)
			if queue == 1 {
				queue, controller = 7, number
			}
			h := r.newHost(a.hostPair)
			if g := h.connect(queue, controller); !g.ok() || g.dw0&askLogin == 0 {
				t.Fatalf("NOT JUDGED: open login %d of %d, queue %d: Connect: %v, it asks for a login: %t", i+1, openLogins, queue, g, g.dw0&askLogin != 0)
			}
			open[i] = h
		}
		for i, h := range open[:2] { // an admin queue's login ends, then a data queue's
			h2 := r.newHost(a.hostPair)
			g := h2.connect(uint16(2+i), number)
			switch {
			case g.ok():
				t.Errorf(design+"with %d open logins one more Connect was taken", openLogins)
			case g.err == nil && g.status&doNotRetry != 0:
				t.Errorf(danger+"with %d open logins a Connect of the host with the right: %v; Do Not Retry stops it for good", openLogins, g)
			}
			_ = h2.conn.Close()
			for j, o := range open { // with the one that took a free place
				if r.isEnded(o) {
					t.Fatalf("NOT JUDGED: open login %d has ended, so there were not %d", j+1, openLogins)
				}
			}
			_ = h.conn.Close()
			r.settle()
			// The very same Connect: only the number of open logins is another.
			q, _ := r.enter(fmt.Sprintf("the same Connect after open login %d has ended", i+1), a, uint16(2+i), number)
			r.writes("the data queue that waited for its turn", q, uint32(2+i), 'q')
			// A login that is through is not open: one more fills the place.
			h3 := r.newHost(a.hostPair)
			if g := h3.connect(0, 0xffff); !g.ok() || g.dw0&askLogin == 0 {
				t.Fatalf(design+"after that login is through, one more open login: %v; want its place free", g)
			}
			open[i] = h3
		}
		if r.isEnded(admin) || data.ended.Load() {
			t.Error(danger + "the session of the host with the right has ended")
		}
		r.writes("the session at the end", data, 1, 'a')
	})
}
