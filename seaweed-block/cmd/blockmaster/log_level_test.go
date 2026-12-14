package main

import "testing"

func TestLogLevelFlag(t *testing.T) {
	for _, level := range []string{"info", "debug"} {
		f, err := parseFlags([]string{"--version", "--log-level=" + level})
		if err != nil || f.logLevel != level {
			t.Fatalf("%s: flags=%+v error=%v", level, f, err)
		}
	}
	if _, err := parseFlags([]string{"--version", "--log-level=quiet"}); err == nil {
		t.Fatal("invalid log level accepted")
	}
}
