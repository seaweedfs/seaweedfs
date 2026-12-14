package frontend

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestWALHoldConfigHostTimeoutMargin(t *testing.T) {
	cfg := DefaultWALHoldConfig()
	if cfg.MaxHold != 25*time.Second || cfg.HostIOTimeout != 30*time.Second {
		t.Fatalf("defaults: %+v", cfg)
	}
	for _, tc := range []struct {
		name       string
		hold, host time.Duration
		valid      bool
	}{
		{"default equality", 25 * time.Second, 30 * time.Second, true},
		{"raised host", 40 * time.Second, 45 * time.Second, true},
		{"lowered host", 10 * time.Second, 15 * time.Second, true},
		{"one nanosecond short", 25 * time.Second, 30*time.Second - time.Nanosecond, false},
		{"zero hold", 0, 30 * time.Second, false},
		{"negative hold", -time.Second, 30 * time.Second, false},
		{"zero host", 25 * time.Second, 0, false},
		{"negative host", time.Second, -time.Second, false},
		{"no room for hold", time.Nanosecond, 5 * time.Second, false},
		{"overflow must refuse", time.Duration(math.MaxInt64), 30 * time.Second, false},
		{"largest valid", time.Duration(math.MaxInt64) - 5*time.Second, time.Duration(math.MaxInt64), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := WALHoldConfig{MaxHold: tc.hold, HostIOTimeout: tc.host}
			err := cfg.Validate()
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
			} else {
				var invalid *WALHoldConfigError
				if !errors.As(err, &invalid) {
					t.Fatalf("want typed config refusal, got %v", err)
				}
				if invalid.Config != cfg {
					t.Fatalf("refusal lost supplied configuration: %+v", invalid)
				}
				if !strings.Contains(err.Error(), "host_io_timeout") {
					t.Fatalf("missing operator setting: %v", err)
				}
			}
		})
	}
}
