package layout

import "context"

type headWriteObservationKey struct{}
type headWriteObservation struct {
	gen     uint64
	session string
}

// HeadWriteSession returns observational log metadata, including the session a
// successful transition just closed. It performs no read and grants no authority.
func HeadWriteSession(ctx context.Context, expectedGen uint64, next Head) string {
	if next.Activity.Session != "" {
		return next.Activity.Session
	}
	if before, ok := ctx.Value(headWriteObservationKey{}).(headWriteObservation); ok && before.gen == expectedGen {
		return before.session
	}
	return ""
}
