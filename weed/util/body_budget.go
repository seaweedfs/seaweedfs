package util

import (
	"context"
	"errors"
	"io"
	"net/http"
	"os"
	"sync"
	"time"
)

const (
	// bodyReadGrace plus the time the body takes at bodyReadBytesPerSecond is how
	// long a BodyBudget waits for a body. The idle timeout of a connection starts
	// again with each byte.
	bodyReadGrace          = time.Minute
	bodyReadBytesPerSecond = 256 << 10
)

// BodyBudget bounds the bytes of request bodies that servers keep in memory,
// those of requests whose signature is not checked yet included. A body counts
// with what has arrived of it, whatever length it declares, and the unchecked
// bodies of one client get at most a part of the budget.
type BodyBudget struct {
	maxBody, limit, clientLimit int64
	readGrace                   time.Duration

	cond      *sync.Cond
	inUse     int64
	unchecked map[string]int64 // by client
}

// NewBodyBudget returns a budget of limit bytes for bodies of up to maxBody.
func NewBodyBudget(limit, maxBody int64) *BodyBudget {
	return &BodyBudget{
		maxBody:     maxBody,
		limit:       limit,
		clientLimit: max(limit/4, min(maxBody, limit/2), 1),
		readGrace:   bodyReadGrace,
		cond:        sync.NewCond(&sync.Mutex{}),
		unchecked:   make(map[string]int64),
	}
}

// BudgetedBody is the body of one request in a BodyBudget.
type BudgetedBody struct {
	io.ReadCloser
	budget     *BodyBudget
	ctx        context.Context
	controller *http.ResponseController
	client     string
	deadline   time.Time // zero once the budget no longer waits for the body
	held, rest int64
	checked    bool
	timedOut   bool
}

// Wrap makes r's body count in the budget, for client, while it is read. The
// caller runs Release once the request is over.
func (b *BodyBudget) Wrap(w http.ResponseWriter, r *http.Request, client string) *BudgetedBody {
	body := &BudgetedBody{budget: b, ctx: r.Context(), controller: http.NewResponseController(w), client: client}
	if r.Body == nil || r.Body == http.NoBody {
		return body
	}
	size := r.ContentLength
	if size <= 0 || size > b.maxBody {
		size = b.maxBody
	}
	body.deadline = time.Now().Add(b.readGrace + time.Duration(size/bodyReadBytesPerSecond)*time.Second)
	_ = body.controller.SetReadDeadline(body.deadline)
	body.rest = min(size, b.limit)
	body.ReadCloser = r.Body
	r.Body = body
	return body
}

func (c *BudgetedBody) Read(p []byte) (int, error) {
	n, err := c.ReadCloser.Read(p)
	if chargeErr := c.charge(min(int64(n), c.rest)); chargeErr != nil {
		c.timedOut = true
		return 0, chargeErr
	}
	switch {
	case err == io.EOF:
		c.stopDeadline()
	case errors.Is(err, os.ErrDeadlineExceeded):
		c.timedOut = true
	}
	return n, err
}

// charge counts n more bytes once all that the body may still send has room.
// The body that was charged last can thus always be read to its end, so bodies
// read in part never all wait for one another.
func (c *BudgetedBody) charge(n int64) error {
	if n == 0 {
		return nil
	}
	b := c.budget
	b.cond.L.Lock()
	defer b.cond.L.Unlock()
	err := WaitUntil(c.ctx, b.cond, max(time.Until(c.deadline), 1), func() bool {
		if c.rest > b.limit-b.inUse {
			return false
		}
		// a body over the share of its client is read when it is the only one
		others := b.unchecked[c.client] - c.held
		return c.checked || others == 0 || c.held+c.rest+others <= b.clientLimit
	})
	if err != nil {
		return err
	}
	b.inUse += n
	c.held += n
	c.rest -= n
	if !c.checked {
		b.unchecked[c.client] += n
	}
	return nil
}

func (c *BudgetedBody) stopDeadline() {
	if !c.deadline.IsZero() {
		c.deadline = time.Time{}
		_ = c.controller.SetReadDeadline(time.Time{})
	}
}

// TimedOut reports whether the body did not arrive, or got no room, in time.
func (c *BudgetedBody) TimedOut() bool { return c.timedOut }

// Checked ends the share of the client: the signature of the request is good.
func (c *BudgetedBody) Checked() {
	c.budget.cond.L.Lock()
	defer c.budget.cond.L.Unlock()
	c.leaveClient()
}

func (c *BudgetedBody) leaveClient() {
	if c.checked {
		return
	}
	c.checked = true
	b := c.budget
	if b.unchecked[c.client] -= c.held; b.unchecked[c.client] == 0 {
		delete(b.unchecked, c.client)
	}
	b.cond.Broadcast()
}

// Release gives back what the body holds and ends its deadline.
func (c *BudgetedBody) Release() {
	c.stopDeadline()
	c.HandOver()
}

// HandOver gives back what the body holds, for a caller that counts it
// elsewhere. What is read later does not count, but has the same deadline.
func (c *BudgetedBody) HandOver() {
	c.budget.cond.L.Lock()
	defer c.budget.cond.L.Unlock()
	c.leaveClient()
	c.budget.inUse -= c.held
	c.held, c.rest = 0, 0
	c.budget.cond.Broadcast()
}
