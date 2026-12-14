package frontend

import (
	"fmt"
	"time"
)

const walHoldHostMargin = 5 * time.Second

// WALHoldConfig describes the host timeout declared by the operator and the
// maximum time one command may wait for WAL capacity. A target cannot discover
// the initiator's timeout; HostIOTimeout must match the hosts using the volume.
type WALHoldConfig struct {
	MaxHold       time.Duration
	HostIOTimeout time.Duration
}

func DefaultWALHoldConfig() WALHoldConfig {
	return WALHoldConfig{MaxHold: 25 * time.Second, HostIOTimeout: 30 * time.Second}
}

// WALHoldConfigError is a startup refusal, not a runtime pressure outcome.
type WALHoldConfigError struct{ Config WALHoldConfig }

func (e *WALHoldConfigError) Error() string {
	return fmt.Sprintf("frontend: invalid WAL hold configuration: hold=%s host_io_timeout=%s; require positive hold and hold + 5s <= host_io_timeout", e.Config.MaxHold, e.Config.HostIOTimeout)
}

func (c WALHoldConfig) Validate() error {
	// Subtract only after checking the host value. Adding the margin to a
	// user-supplied duration could overflow and accept an unsafe configuration.
	if c.MaxHold <= 0 || c.HostIOTimeout <= walHoldHostMargin || c.MaxHold > c.HostIOTimeout-walHoldHostMargin {
		return &WALHoldConfigError{Config: c}
	}
	return nil
}
