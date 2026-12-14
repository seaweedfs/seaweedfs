package main

import (
	"errors"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend"
)

func TestParseFlagsWALHoldHostTimeout(t *testing.T) {
	for _, tc := range []struct {
		name       string
		args       []string
		hold, host time.Duration
		valid      bool
	}{
		{"defaults", nil, 25 * time.Second, 30 * time.Second, true},
		{"explicit equality", []string{"--wal-hold-timeout", "10s", "--host-io-timeout", "15s"}, 10 * time.Second, 15 * time.Second, true},
		{"host lowered without hold", []string{"--host-io-timeout", "29s"}, 0, 0, false},
		{"hold above margin", []string{"--wal-hold-timeout", "25.000000001s"}, 0, 0, false},
		{"zero hold", []string{"--wal-hold-timeout", "0"}, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := append(requiredBlockvolumeArgs(), tc.args...)
			f, err := parseFlags(args)
			if tc.valid {
				if err != nil {
					t.Fatal(err)
				}
				if f.walHold.MaxHold != tc.hold || f.walHold.HostIOTimeout != tc.host {
					t.Fatalf("parsed policy: %+v", f.walHold)
				}
			} else {
				var invalid *frontend.WALHoldConfigError
				if !errors.As(err, &invalid) {
					t.Fatalf("want typed startup refusal, got %v", err)
				}
			}
		})
	}
}
