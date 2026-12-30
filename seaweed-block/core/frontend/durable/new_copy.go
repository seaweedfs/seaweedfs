package durable

import (
	"errors"
	"sync"
)

// newCopy stands before OnDiskFault while a new copy is made: a fault then ends
// the start with its error and is told to nobody, for no guest had data in the
// copy and the record does not name it. The guard stays, as after any store that
// was not closed clean. nil: the copy was there before this start.
type newCopy struct {
	tell func(error) // OnDiskFault

	mu     sync.Mutex
	made   bool
	failed bool
}

func (c *newCopy) fault(err error) {
	c.mu.Lock()
	made := c.made
	c.failed = c.failed || !made
	c.mu.Unlock()
	if made {
		c.tell(err)
	}
}

// end is called right before the opening that lets the record name the copy: from
// here on a fault is told. After an error that opening must not be sent.
func (c *newCopy) end() error {
	if c == nil {
		return nil
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.failed {
		return errors.New("durable: a sync failed while the new copy was made; no opening was sent for it")
	}
	c.made = true
	return nil
}
