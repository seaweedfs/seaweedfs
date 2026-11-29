package logging

import (
	"bytes"
	"log"
	"regexp"
	"testing"
)

func TestLevelSwitchKeepsInfoAndAddsDebugWithUTCMicroseconds(t *testing.T) {
	old, flags := log.Writer(), log.Flags()
	defer func() { log.SetOutput(old); log.SetFlags(flags); debugEnabled.Store(false) }()
	var out bytes.Buffer
	log.SetOutput(&out)
	if err := Configure("info"); err != nil {
		t.Fatal(err)
	}
	log.Print("INFO visible")
	Debugf("hidden")
	if !regexp.MustCompile(`^\d{4}/\d{2}/\d{2} \d{2}:\d{2}:\d{2}\.\d{6} INFO visible\n$`).MatchString(out.String()) {
		t.Fatalf("info format or filtering: %q", out.String())
	}
	if log.Flags()&log.LUTC == 0 {
		t.Fatal("timestamp is not UTC")
	}
	out.Reset()
	if err := Configure("debug"); err != nil {
		t.Fatal(err)
	}
	Debugf("visible %d", 7)
	if !bytes.Contains(out.Bytes(), []byte("level=DEBUG visible 7")) {
		t.Fatalf("debug: %q", out.String())
	}
	if err := Configure("quiet"); err == nil {
		t.Fatal("unknown level accepted")
	}
	out.Reset()
	Debugf("still debug")
	if out.Len() == 0 {
		t.Fatal("invalid configuration changed the active level")
	}
}
