package command

import (
	"testing"
)

// A script or a service manager learns only from the exit status that the
// command never got to work.
func TestExitStatusWhenTheFilerIsUnreachable(t *testing.T) {
	const unreachable = "127.0.0.1:1.1" // nothing listens on port 1
	reachable := string(startCopyTestFiler(t, &copyTestFiler{}))
	oldStatus := commandExitStatus
	oldA, oldB, oldGateway, oldTail := *syncOptions.filerA, *syncOptions.filerB, *remoteGatewayOptions.filerAddress, *tailFiler
	t.Cleanup(func() {
		commandExitStatus = oldStatus
		*syncOptions.filerA, *syncOptions.filerB, *remoteGatewayOptions.filerAddress, *tailFiler = oldA, oldB, oldGateway, oldTail
	})

	for _, tc := range []struct {
		name string
		run  func()
	}{
		{"filer.sync, filer a", func() {
			*syncOptions.filerA, *syncOptions.filerB = unreachable, reachable
			runFilerSynchronize(cmdFilerSynchronize, nil)
		}},
		{"filer.sync, filer b", func() {
			*syncOptions.filerA, *syncOptions.filerB = reachable, unreachable
			runFilerSynchronize(cmdFilerSynchronize, nil)
		}},
		{"filer.remote.gateway", func() {
			*remoteGatewayOptions.filerAddress = unreachable
			runFilerRemoteGateway(cmdFilerRemoteGateway, nil)
		}},
		{"filer.meta.tail", func() {
			*tailFiler = unreachable
			runFilerMetaTail(cmdFilerMetaTail, nil)
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			commandExitStatus = 0
			tc.run()
			if got := CommandExitStatus(); got != 1 {
				t.Errorf("exit status = %d, want 1", got)
			}
		})
	}
}
