package layout

import (
	"context"
	"errors"
)

// ErrFormatLevelBelowHeadVersion refuses a HEAD write that would raise HEAD
// to version 1 while the cluster format level it runs at is below 1: a v1.0
// binary must still read every HEAD until the master's finalize.
var ErrFormatLevelBelowHeadVersion = errors.New("layout: format_level_below_head_version: the write would raise HEAD to version 1 below format level 1")

type formatLevelKey struct{}

// WithFormatLevel returns ctx carrying the cluster format level the HEAD
// writes under it run at. Every writer that may write a version-1 HEAD
// supplies it; a ctx without one runs at level 0 (fail closed).
func WithFormatLevel(ctx context.Context, level uint8) context.Context {
	return context.WithValue(ctx, formatLevelKey{}, level)
}

// FormatLevelOf is the format level ctx carries (0 when none).
func FormatLevelOf(ctx context.Context) uint8 {
	level, _ := ctx.Value(formatLevelKey{}).(uint8)
	return level
}

// checkFormatLevel is the guard every HEAD write passes (runTransition):
// below level 1 no write raises HEAD from version 0 to version 1. A HEAD
// already at version 1 keeps it (a version never goes down), whatever the
// level.
func checkFormatLevel(ctx context.Context, h, next Head) error {
	if next.Version >= HeadVersion1 && h.Version < HeadVersion1 && FormatLevelOf(ctx) < 1 {
		return ErrFormatLevelBelowHeadVersion
	}
	return nil
}
