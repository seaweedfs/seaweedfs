package layout

import (
	"context"
	"sync/atomic"
)

type maintenanceProgressKey struct{}
type maintenanceScopeKey struct{}
type maintenanceReadKey struct{}

// MaintenancePosition is the finite pass's (phase, outer page, page, stage, position).
// Positions are lexicographic, scheduling only, and never removal authority.
type MaintenancePosition [5]uint64

const (
	MaintenanceRetention uint64 = 1
	MaintenanceIntent    uint64 = 2
	MaintenanceSweep     uint64 = 3
)

func (p MaintenancePosition) After(old MaintenancePosition) bool {
	for i := range p {
		if p[i] != old[i] {
			return p[i] > old[i]
		}
	}
	return false
}

// WithMaintenanceProgress observes strict advances; the observer retains only
// its highest position. A failed request or retry of a position is not progress.
func WithMaintenanceProgress(ctx context.Context, completed func(MaintenancePosition)) context.Context {
	return context.WithValue(ctx, maintenanceProgressKey{}, completed)
}

func WithMaintenancePhase(ctx context.Context, phase uint64) context.Context {
	if !HasMaintenanceProgress(ctx) {
		return ctx
	}
	if p, ok := ctx.Value(maintenanceScopeKey{}).(MaintenancePosition); ok && p[0] == phase {
		return ctx
	}
	return context.WithValue(ctx, maintenanceScopeKey{}, MaintenancePosition{phase})
}

func maintenancePage(ctx context.Context, page uint64) context.Context {
	if !HasMaintenanceProgress(ctx) {
		return ctx
	}
	p, _ := ctx.Value(maintenanceScopeKey{}).(MaintenancePosition)
	p[2], p[3], p[4] = page, 0, 0
	return context.WithValue(ctx, maintenanceScopeKey{}, p)
}

// ReportMaintenanceStep is called after work at a finite-list position completes.
func ReportMaintenanceStep(ctx context.Context, stage, position uint64) {
	if f, ok := ctx.Value(maintenanceProgressKey{}).(func(MaintenancePosition)); ok && position != 0 {
		p, _ := ctx.Value(maintenanceScopeKey{}).(MaintenancePosition)
		p[3], p[4] = stage, position
		f(p)
	}
}

// maintenanceReads numbers completed reads in one finite reachability walk.
// It is reset for each page/replayed walk, never incremented on a request retry.
func maintenanceReads(ctx context.Context, stage uint64) context.Context {
	if !HasMaintenanceProgress(ctx) {
		return ctx
	}
	return context.WithValue(ctx, maintenanceReadKey{}, &maintenanceReadPosition{stage: stage})
}

type maintenanceReadPosition struct {
	stage uint64
	done  atomic.Uint64
}

func reportMaintenanceRead(ctx context.Context) {
	if p, ok := ctx.Value(maintenanceReadKey{}).(*maintenanceReadPosition); ok {
		ReportMaintenanceStep(ctx, p.stage, p.done.Add(1))
	}
}

func HasMaintenanceProgress(ctx context.Context) bool {
	_, ok := ctx.Value(maintenanceProgressKey{}).(func(MaintenancePosition))
	return ok
}

// WithMaintenanceIntentPage scopes a successfully advancing persisted-intent
// cursor in the finite chain. Request retries retain the same page number.
func WithMaintenanceIntentPage(ctx context.Context, page uint64) context.Context {
	if !HasMaintenanceProgress(ctx) {
		return ctx
	}
	ctx = WithMaintenancePhase(ctx, MaintenanceIntent)
	return context.WithValue(ctx, maintenanceScopeKey{}, MaintenancePosition{MaintenanceIntent, page})
}
