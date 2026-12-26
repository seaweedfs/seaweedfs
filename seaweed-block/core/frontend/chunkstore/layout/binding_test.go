package layout

import (
	"context"
	"errors"
)

// boundStore is a holder process's view of st through its Binding (a test
// double of the store-level binding in chunkstore).
type boundStore struct {
	HeadStore
	b *Binding
}

func BindStore(st HeadStore, b *Binding) HeadStore { return boundStore{st, b} }

func (s boundStore) ReadHead(context.Context) (Head, bool, error) {
	h, err := s.b.Head()
	return h, err == nil, err
}

func (s boundStore) UpdateHead(ctx context.Context, gen uint64, next Head, cause HeadWriteCause) error {
	unlock := s.b.LockSettle()
	defer unlock()
	resend, err := s.b.Before(gen, next)
	if err != nil {
		return err
	}
	err = s.HeadStore.UpdateHead(ctx, gen, next, cause)
	if err == nil {
		s.b.Accepted(gen, next)
		return nil
	}
	readNow, out := s.b.Failed(gen, next, cause, err, errors.Is(err, ErrPrecondition), resend)
	if !readNow {
		return out
	}
	h, found, rerr := s.HeadStore.ReadHead(ctx)
	return s.b.Resolve(gen, next, err, h, found, rerr)
}
