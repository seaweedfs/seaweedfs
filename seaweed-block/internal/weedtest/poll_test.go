package weedtest

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"
)

// pollClock is a clock a test advances by hand; sleep advances it.
type pollClock struct {
	t      time.Time
	sleeps []time.Duration
}

func (c *pollClock) now() time.Time { return c.t }
func (c *pollClock) sleep(d time.Duration) {
	c.sleeps = append(c.sleeps, d)
	c.t = c.t.Add(d)
}

// step is one scripted attempt: it takes cost on the clock, is observed
// when it returns, meets the goal when done, then asks for wait.
type step struct {
	cost time.Duration
	done bool
	wait time.Duration
}

func script(c *pollClock, steps ...step) (func(time.Time) (time.Time, func() (bool, time.Duration)), *[]time.Duration) {
	var budgets []time.Duration
	n := 0
	return func(deadline time.Time) (time.Time, func() (bool, time.Duration)) {
		budgets = append(budgets, deadline.Sub(c.t))
		s := step{cost: time.Second, wait: 0}
		if n < len(steps) {
			s = steps[n]
		}
		n++
		c.t = c.t.Add(s.cost)
		return c.t, func() (bool, time.Duration) { return s.done, s.wait }
	}, &budgets
}

func TestBoundedPoll(t *testing.T) {
	start := time.Unix(1000, 0)
	deadline := start.Add(10 * time.Second)
	t.Run("a success observed just after the deadline is a timeout", func(t *testing.T) {
		c := &pollClock{t: start}
		try, _ := script(c, step{cost: 10*time.Second + time.Millisecond, done: true})
		p := BoundedPoll(deadline, c.now, c.sleep, try)
		if p.OK || p.Late != 1 || !strings.Contains(p.Why, "timeout") {
			t.Fatalf("%+v, want a named timeout with the late success not counted", p)
		}
	})
	t.Run("a success at the deadline counts", func(t *testing.T) {
		c := &pollClock{t: start}
		try, _ := script(c, step{cost: 10 * time.Second, done: true})
		if p := BoundedPoll(deadline, c.now, c.sleep, try); !p.OK {
			t.Fatalf("%+v, want OK", p)
		}
	})
	t.Run("nothing is dispatched at the deadline", func(t *testing.T) {
		c := &pollClock{t: start}
		try, budgets := script(c, step{cost: 5 * time.Second}, step{cost: 5 * time.Second}, step{cost: time.Second, done: true})
		p := BoundedPoll(deadline, c.now, c.sleep, try)
		if p.OK || len(*budgets) != 2 || p.Tries != 2 {
			t.Fatalf("%+v after %d attempts, want a timeout after 2", p, len(*budgets))
		}
	})
	t.Run("each attempt is handed the deadline", func(t *testing.T) {
		c := &pollClock{t: start}
		try, budgets := script(c, step{cost: 4 * time.Second}, step{cost: 4 * time.Second}, step{cost: time.Second, done: true})
		BoundedPoll(deadline, c.now, c.sleep, try)
		if got := *budgets; len(got) != 3 || got[0] != 10*time.Second || got[1] != 6*time.Second || got[2] != 2*time.Second {
			t.Fatalf("budgets %v, want [10s 6s 2s]", got)
		}
	})
	t.Run("the pause is clamped to what remains", func(t *testing.T) {
		c := &pollClock{t: start}
		try, _ := script(c, step{cost: 9*time.Second + 700*time.Millisecond, wait: 500 * time.Millisecond})
		p := BoundedPoll(deadline, c.now, c.sleep, try)
		if p.OK || len(c.sleeps) != 1 || c.sleeps[0] != 300*time.Millisecond || c.t.After(deadline) {
			t.Fatalf("%+v, sleeps %v, clock %v past start, want one 300ms pause ending at the deadline", p, c.sleeps, c.t.Sub(start))
		}
	})
}

// A master that answers slowly: the settle check's requests are clamped to
// its bound, so the check ends by it with a named timeout, never 2 x 5 s
// past it.
func TestAwaitMasterSettledClampsSlowRequests(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(3 * time.Second):
		case <-r.Context().Done():
		}
		_, _ = w.Write([]byte(`{"Leader":"x"}`))
	}))
	defer srv.Close()
	host := strings.TrimPrefix(srv.URL, "http://")
	t0 := time.Now()
	why := AwaitMasterSettled(host, []string{"rackA"}, time.Second)
	if took := time.Since(t0); took > 1500*time.Millisecond {
		t.Fatalf("the settle check took %s against a 1s bound", took)
	}
	if !strings.Contains(why, "timeout") {
		t.Fatalf("why %q, want a named timeout", why)
	}
}
