package main

import (
	"encoding/json"
	"strings"
	"testing"
)

// A named volume started on ublk SAYS SO, one sentence, in its
// ublk start line (and in its ublk status: the status server's test). An
// unnamed volume's start line is as it was. No rule, no refusal.
func TestANamedVolumeOnUblkSaysSoInItsStartLine(t *testing.T) {
	const sentence = "on ublk any exit of this process is an I/O error to the guest's file system and needs an operator step"
	named := flags{namedVolume: "n1", volumeID: "n1", ublkDevice: 3}
	if got := ublkNote(named); got != sentence {
		t.Fatalf("a named volume on ublk says %q; want %q", got, sentence)
	}
	line, err := json.Marshal(ublkReady(named, "/dev/ublkb3"))
	if err != nil {
		t.Fatal(err)
	}
	var back map[string]string
	if err := json.Unmarshal(line, &back); err != nil || back["note"] != sentence || back["phase"] != "ublk-ready" || back["device"] != "/dev/ublkb3" {
		t.Fatalf("the named volume's ublk start line %s; want the device, the phase and the sentence", line)
	}
	unnamed := flags{volumeID: "v1", ublkDevice: 3}
	if got := ublkNote(unnamed); got != "" {
		t.Fatalf("an unnamed volume on ublk says %q; want nothing", got)
	}
	line, err = json.Marshal(ublkReady(unnamed, "/dev/ublkb3"))
	if err != nil || strings.Contains(string(line), "note") || string(line) != `{"component":"blockvolume","phase":"ublk-ready","device":"/dev/ublkb3"}` {
		t.Fatalf("an unnamed volume's ublk start line %s (%v); want it as it was", line, err)
	}
}
