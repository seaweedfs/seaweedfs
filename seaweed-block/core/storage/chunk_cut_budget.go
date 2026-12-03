package storage

import (
	"context"
	"errors"
)

// ErrCutYielded ends a cut attempt that gave its host slot to a waiting cut,
// at a staging batch boundary. It is its own outcome, never a failed cut: the
// chunks the attempt staged are kept, and its next attempt stages the rest.
var ErrCutYielded = errors.New("storage: the cut yielded its host slot to a waiting cut")

// BudgetYield is a Budget that asks a long hold to yield its slot:
// ShouldYield must be nonblocking and cheap while the hold is young.
type BudgetYield interface {
	ShouldYield(ticket uint64) bool
}

// budgetYield is the question a cut asks at each staging batch boundary; nil
// when the Budget never asks a hold to yield.
func budgetYield(b Budget, ticket uint64) func() bool {
	if y, ok := b.(BudgetYield); ok {
		return func() bool { return y.ShouldYield(ticket) }
	}
	return nil
}

// Budget is the host limiter seam. Admit runs before staging or the cut
// barrier and reserves the configured payload ceiling. ReserveCOW accounts
// each saved chunk until Release. ReserveCOW and Release must be nonblocking
// and perform no I/O; Admit must honor ctx and undo a refused admission.
// The limiter may invoke abort on any admitted ticket (for example, the
// largest holder). Callbacks must not call back into the store. Release runs
// only after all local savers and remote workers for the ticket have joined.
// A nil Budget uses only the per-volume payload and side-file caps.
type Budget interface {
	Admit(ctx context.Context, payloadBytes int64, abort func(error)) (ticket uint64, err error)
	ReserveCOW(ticket uint64, bytes int64) error
	Release(ticket uint64)
}

// BudgetProgress is a Budget that renews a hold while its work progresses:
// Progress reports one unit of work done under ticket (a chunk compared,
// staged, uploaded or filled). It must be nonblocking and perform no I/O.
type BudgetProgress interface {
	Progress(ticket uint64)
}

// budgetProgress is the report that renews ticket's hold; a no-op when the
// Budget does not renew holds.
func budgetProgress(b Budget, ticket uint64) func() {
	if p, ok := b.(BudgetProgress); ok {
		return func() { p.Progress(ticket) }
	}
	return func() {}
}

// BudgetFetch is a Budget that caps the chunk fetches in flight on the host:
// HoldFetch holds one slot for one chunk transfer, waiting (bounded by ctx)
// when every slot is held; release gives it back.
type BudgetFetch interface {
	HoldFetch(ctx context.Context, key string) (release func(), err error)
}

type cutBudgetReservation struct {
	budget Budget
	ticket uint64
	ctx    context.Context
}

func (r *cutBudgetReservation) reserve(bytes int64) error {
	if cause := context.Cause(r.ctx); cause != nil {
		return cause
	}
	if err := r.budget.ReserveCOW(r.ticket, bytes); err != nil {
		return err
	}
	return context.Cause(r.ctx)
}
