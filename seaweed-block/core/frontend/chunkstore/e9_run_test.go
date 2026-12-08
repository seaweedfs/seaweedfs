package chunkstore

import "testing"

// The E9 cell's run of refusals, fed the outcome sequences a weed 4.53
// filer produces after the rack stop. The filer's 30 s assign budget ends
// either in the master's refusal (ResourceExhausted) or, when the budget's
// context wins the race against its last backoff sleep, in a relayed
// DeadlineExceeded: R R D R D is a run of five 30 s probes in the cell's
// 150 s window. Only answered outcomes move the run: an answered refusal
// counts, a grant resets; a call with no answer (a deadline or any other)
// neither counts nor resets. Three answered refusals pass; a window that
// closes with fewer is UNKNOWN, or FAIL once a grant was answered; three
// calls in a row with no answer end the cell UNKNOWN. A filer or master that
// stopped answering never passes.
func TestE9RunOfRefusals(t *testing.T) {
	out := map[byte]e9Outcome{'R': e9Refused, 'D': e9Deadline, 'G': e9Granted, 'U': e9Unanswered}
	name := map[e9Verdict]string{e9Open: "open", e9Pass: "pass", e9Unknown: "unknown", e9Fail: "fail"}
	for seq, want := range map[string]e9Verdict{
		"RRR":    e9Pass,
		"RRDRD":  e9Pass,
		"DRDRDR": e9Pass,
		"RURR":   e9Pass,
		"GRRR":   e9Pass,
		"RRDDR":  e9Pass,
		"DDD":    e9Unknown,
		"DRDRD":  e9Unknown,
		"RDD":    e9Unknown,
		"UUU":    e9Unknown,
		"RRDDD":  e9Unknown,
		"DDRDDR": e9Unknown,
		"RGRR":   e9Fail,
		"G":      e9Fail,
	} {
		var r e9Run
		got := e9Open
		for i := 0; i < len(seq) && got == e9Open; i++ {
			got = r.step(out[seq[i]])
		}
		if got == e9Open {
			got = r.end()
		}
		if got != want {
			t.Errorf("%s: %s, want %s", seq, name[got], name[want])
		}
	}
}
