package vmpair

import (
	"errors"
	"strings"
	"testing"
)

// A show answer for a live record. BUILT BY HAND from the answer's own Go
// type (cmd/sw-block, namedRestoreShowAnswer): no run of the command stands
// behind it yet; the first process row that uses the reader does.
const showLive = `{"outcome":"SHOWN","name":"n1","id":"bb12812cf7de95383352f0a92ccbf349","state":"live","gen":6,"history":0,` +
	`"holder":"s1/r1","epoch":1,"copy_id":"3df8a5ef544dd2c951e4bf575ee53b4c","endpoint_data":"127.0.0.1:1","position":520,` +
	`"root":"3e9296fc50e818a32b0ce8991e3768df16dced328f423cecf57114015524c45e-g3","root_stamp":"x","snapshots":[]}`

func TestRecordFromShow(t *testing.T) {
	r, err := RecordFromShow([]byte(showLive))
	want := Record{ID: "bb12812cf7de95383352f0a92ccbf349", Gen: 6, History: 0, Holder: "s1/r1", Copy: "3df8a5ef544dd2c951e4bf575ee53b4c",
		Position: 520, Root: "3e9296fc50e818a32b0ce8991e3768df16dced328f423cecf57114015524c45e-g3"}
	if err != nil || r != want {
		t.Fatalf("a live record's answer: %+v, %v; want %+v", r, err, want)
	}
	// A history of 0 and a position of 0 are VALUES when they are present.
	if r, err := RecordFromShow([]byte(strings.Replace(showLive, `"position":520`, `"position":0`, 1))); err != nil || r.Position != 0 {
		t.Fatalf("a present position of 0 is a value: %+v, %v", r, err)
	}
	refused := map[string]string{
		"no generation":                strings.Replace(showLive, `"gen":6,`, ``, 1),
		"no history":                   strings.Replace(showLive, `"history":0,`, ``, 1),
		"no position":                  strings.Replace(showLive, `"position":520,`, ``, 1),
		"no id":                        strings.Replace(showLive, `"id":"bb12812cf7de95383352f0a92ccbf349",`, ``, 1),
		"an empty id":                  strings.Replace(showLive, `"id":"bb12812cf7de95383352f0a92ccbf349"`, `"id":""`, 1),
		"no holder":                    strings.Replace(showLive, `"holder":"s1/r1",`, ``, 1),
		"no copy id":                   strings.Replace(showLive, `"copy_id":"3df8a5ef544dd2c951e4bf575ee53b4c",`, ``, 1),
		"no root":                      strings.Replace(showLive, `"root":"3e9296fc50e818a32b0ce8991e3768df16dced328f423cecf57114015524c45e-g3",`, ``, 1),
		"a detached record":            strings.Replace(showLive, `"state":"live"`, `"state":"detached"`, 1),
		"another outcome":              strings.Replace(showLive, `"outcome":"SHOWN"`, `"outcome":"REFUSED"`, 1),
		"no outcome":                   strings.Replace(showLive, `"outcome":"SHOWN",`, ``, 1),
		"not an answer":                `the store cannot be reached`,
		"an empty answer":              ``,
		"a number where a string is":   strings.Replace(showLive, `"holder":"s1/r1"`, `"holder":7`, 1),
		"two answers":                  showLive + showLive,
		"the answer and one more byte": showLive + "]",
	}
	for name, answer := range refused {
		t.Run(name, func(t *testing.T) {
			if answer == showLive {
				t.Fatal("the case does not change the answer: its replacement matched nothing")
			}
			r, err := RecordFromShow([]byte(answer))
			if !errors.Is(err, ErrNotRead) || r != (Record{}) {
				t.Fatalf("want a refusal and no record; got %+v, %v", r, err)
			}
		})
	}
}

// A durable status answer for one volume, with only the fields the reader
// needs and two it does not. BUILT BY HAND from the documented schema of
// GET /status/durable (docs/status-schema.md): no run stands behind it yet.
const statusOne = `{"ProcessID":"p","VolumeID":"n1","VolumeCount":1,"Volumes":[{"VolumeID":"n1","FrontierKnown":true,"HeadLSN":520,` +
	`"Chunk":{"Attached":true,"Fenced":false,"RemoteLSN":520,"Stats":{"DirtyChunks":0}}}]}`

func TestStatusOf(t *testing.T) {
	s, err := StatusOf([]byte(statusOne), "n1")
	if want := (Status{Attached: true, Fenced: false, FrontierKnown: true, HeadPosition: 520, RemotePosition: 520}); err != nil || s != want {
		t.Fatalf("one volume's status: %+v, %v; want %+v", s, err, want)
	}
	// False flags and zero positions are VALUES when they are present.
	zero := strings.NewReplacer(`"FrontierKnown":true`, `"FrontierKnown":false`, `"HeadLSN":520`, `"HeadLSN":0`, `"Attached":true`, `"Attached":false`,
		`"Fenced":false`, `"Fenced":true`, `"RemoteLSN":520`, `"RemoteLSN":0`).Replace(statusOne)
	if s, err := StatusOf([]byte(zero), "n1"); err != nil || s != (Status{Fenced: true}) {
		t.Fatalf("present false flags and zero positions are values: %+v, %v", s, err)
	}
	refused := map[string]string{
		"no FrontierKnown":   strings.Replace(statusOne, `"FrontierKnown":true,`, ``, 1),
		"no HeadLSN":         strings.Replace(statusOne, `"HeadLSN":520,`, ``, 1),
		"no Chunk":           strings.Replace(statusOne, `,"Chunk":{"Attached":true,"Fenced":false,"RemoteLSN":520,"Stats":{"DirtyChunks":0}}`, ``, 1),
		"no Chunk.Attached":  strings.Replace(statusOne, `"Attached":true,`, ``, 1),
		"no Chunk.Fenced":    strings.Replace(statusOne, `"Fenced":false,`, ``, 1),
		"no Chunk.RemoteLSN": strings.Replace(statusOne, `"RemoteLSN":520,`, ``, 1),
		"no volume":          `{"VolumeCount":0,"Volumes":[]}`,
		"two volumes":        strings.Replace(statusOne, `"Volumes":[`, `"Volumes":[{"FrontierKnown":true,"HeadLSN":1,"Chunk":{"Attached":true,"Fenced":false,"RemoteLSN":1}},`, 1),
		"not an answer":      `404 page not found`,
		// THE STATUS MUST BE THE REQUESTED VOLUME's: a clean status of another volume says nothing about this one.
		"another volume's status (both names)": strings.ReplaceAll(statusOne, `"VolumeID":"n1"`, `"VolumeID":"n2"`),
		"the outer name is another volume's":   strings.Replace(statusOne, `"VolumeID":"n1","VolumeCount"`, `"VolumeID":"n2","VolumeCount"`, 1),
		"the inner name is another volume's":   strings.Replace(statusOne, `[{"VolumeID":"n1"`, `[{"VolumeID":"n2"`, 1),
		"no outer name":                        strings.Replace(statusOne, `"VolumeID":"n1","VolumeCount"`, `"VolumeCount"`, 1),
		"no inner name":                        strings.Replace(statusOne, `[{"VolumeID":"n1",`, `[{`, 1),
		"the count says two, one entry":        strings.Replace(statusOne, `"VolumeCount":1`, `"VolumeCount":2`, 1),
		"no count":                             strings.Replace(statusOne, `"VolumeCount":1,`, ``, 1),
		"the answer and one more byte":         statusOne + "]",
	}
	for name, answer := range refused {
		t.Run(name, func(t *testing.T) {
			if answer == statusOne {
				t.Fatal("the case does not change the answer: its replacement matched nothing")
			}
			s, err := StatusOf([]byte(answer), "n1")
			if !errors.Is(err, ErrNotRead) || s != (Status{}) {
				t.Fatalf("want a refusal and no status; got %+v, %v", s, err)
			}
		})
	}
}

// REAL LINES of a volume process's log, taken whole from the real-kill row's
// run of 2026-12-21 on Linux (its first unit: the create's probe, the first
// claim of the volume, a session's begin and its commit).
const realLog = `2026/12/21 20:00:35.049290 layout: HEAD write level=INFO volume=".startup-head-probe-fc3f70fe62f4ac88b638db41658e462e" volume_id=fc3f70fe62f4ac88b638db41658e462e gen=0->1 head_write=create session="" epoch=0 holder="" claim="" activity=idle state= current="" position=0 snapshots=0 dependents=0 took_ms=0.811
2026/12/21 20:00:35.271853 layout: HEAD write level=INFO volume="bb12812cf7de95383352f0a92ccbf349" volume_id=bb12812cf7de95383352f0a92ccbf349 gen=1->2 head_write=claim session="" epoch=1 holder="s1/r1" claim="3df8a5ef544dd2c951e4bf575ee53b4c" activity=idle state= current="242ae93626d7612ea031e384044b4c31a321e434f629fd2158290374444ed37d" position=0 snapshots=0 dependents=0 took_ms=0.377
2026/12/21 20:00:36.129539 layout: HEAD write level=INFO volume="bb12812cf7de95383352f0a92ccbf349" volume_id=bb12812cf7de95383352f0a92ccbf349 gen=2->3 head_write=session-begin session="s-3" epoch=1 holder="s1/r1" claim="3df8a5ef544dd2c951e4bf575ee53b4c" activity=snap state= current="242ae93626d7612ea031e384044b4c31a321e434f629fd2158290374444ed37d" position=0 snapshots=0 dependents=0 took_ms=0.470
2026/12/21 20:00:37.160843 layout: HEAD write level=INFO volume="bb12812cf7de95383352f0a92ccbf349" volume_id=bb12812cf7de95383352f0a92ccbf349 gen=3->4 head_write=commit session="s-3" epoch=1 holder="s1/r1" claim="3df8a5ef544dd2c951e4bf575ee53b4c" activity=idle state= current="3e9296fc50e818a32b0ce8991e3768df16dced328f423cecf57114015524c45e-g3" position=520 snapshots=0 dependents=0 took_ms=0.380
`

func TestClaimFromLog(t *testing.T) {
	const id, copyID = "bb12812cf7de95383352f0a92ccbf349", "3df8a5ef544dd2c951e4bf575ee53b4c"
	got, err := ClaimFromLog(realLog, id, 1, "s1/r1")
	if err != nil || got != copyID {
		t.Fatalf("the process's own acknowledged claim from generation 1: %q, %v; want %q", got, err, copyID)
	}
	claimLine := strings.Split(realLog, "\n")[1]
	unknown := strings.NewReplacer("level=INFO", "level=WARN outcome=unknown", "gen=1->2", "expected_gen=1").Replace(claimLine)
	refused := map[string]struct {
		log, id string
		gen     uint64
		holder  string
	}{
		"another volume's id":                                          {realLog, "fc3f70fe62f4ac88b638db41658e462e", 1, "s1/r1"},
		"another generation (no claim was made there)":                 {realLog, id, 2, "s1/r1"},
		"the generation of a session's begin: a write, not a claim":    {realLog, id, 2, "s1/r1"},
		"the claim was another holder's":                               {realLog, id, 1, "s2/r1"},
		"two acknowledged claims from that generation":                 {realLog + claimLine + "\n", id, 1, "s1/r1"},
		"the claim names no copy":                                      {strings.Replace(realLog, `claim="`+copyID+`" activity=idle state= current="242a`, `claim="" activity=idle state= current="242a`, 1), id, 1, "s1/r1"},
		"only an unknown outcome is logged: not an acknowledged write": {unknown, id, 1, "s1/r1"},
		"an empty log": {"", id, 1, "s1/r1"},
	}
	for name, c := range refused {
		t.Run(name, func(t *testing.T) {
			got, err := ClaimFromLog(c.log, c.id, c.gen, c.holder)
			if !errors.Is(err, ErrNotRead) || got != "" {
				t.Fatalf("want a refusal and no copy id; got %q, %v", got, err)
			}
		})
	}
}

// THE READERS FEED THE DECISION: a flag is set only when its reader returned a
// whole value. With a reader's refusal the terms of that source are refused,
// whatever the zero value it left behind happens to equal.
func TestReadersFeedTheDecision(t *testing.T) {
	rec, err := RecordFromShow([]byte(showLive))
	if err != nil {
		t.Fatal(err)
	}
	st, err := StatusOf([]byte(statusOne), "n1")
	if err != nil {
		t.Fatal(err)
	}
	label := Label{ImageSHA256: "img", ID: rec.ID, Gen: rec.Gen - 1, History: rec.History, Root: rec.Root, Holder: rec.Holder, Copy: rec.Copy, Position: rec.Position}
	observe := func(rec Record, recErr error, st Status, stErr error) Observed {
		return Observed{
			ImageRead: true, ImageSHA256: "img",
			RecordRead: recErr == nil, ID: rec.ID, Gen: rec.Gen, History: rec.History, Root: rec.Root, Holder: rec.Holder, Copy: rec.Copy,
			StatusRead: stErr == nil, Attached: st.Attached, Fenced: st.Fenced, FrontierKnown: st.FrontierKnown, HeadPosition: st.HeadPosition, RemotePosition: st.RemotePosition,
			HostRead: true, ConnectionNew: true,
		}
	}
	if d := Decide(&label, InPlace(label), observe(rec, nil, st, nil)); !d.Resume {
		t.Fatalf("both sources read, one generation on, nothing else changed:\n%s", d)
	}
	_, stErr := StatusOf([]byte(`not a status`), "n1")
	d := Decide(&label, InPlace(label), observe(rec, nil, Status{}, stErr))
	if d.Resume || len(d.False()) != 2 || d.False()[0] != TermAttached || d.False()[1] != TermPosition {
		t.Fatalf("the status was not read: want a refusal on the two status terms:\n%s", d)
	}
	// A label at position 0 and a status that was NOT read: the zero value left behind equals the label's
	// position, and the term must still be refused.
	label0 := label
	label0.Position = 0
	if d := Decide(&label0, InPlace(label0), observe(rec, nil, Status{}, stErr)); d.Resume {
		t.Fatalf("an unread status must not pair with a label at position 0:\n%s", d)
	}
}

// The status reader is asked for a NAME; with no name it reads nothing.
func TestStatusOfNeedsTheRequestedName(t *testing.T) {
	if s, err := StatusOf([]byte(statusOne), ""); !errors.Is(err, ErrNotRead) || s != (Status{}) {
		t.Fatalf("no requested name: want a refusal; got %+v, %v", s, err)
	}
	if _, err := StatusOf([]byte(statusOne), "n2"); !errors.Is(err, ErrNotRead) {
		t.Fatalf("the status of n1 asked as n2: want a refusal; got %v", err)
	}
}

// WAY C's LABEL is read from the SEALED record, a different read from the
// observation: the sealed reader takes a detached record and no other; the
// observation's reader takes a live record and no other.
func TestSealedRecordFromShow(t *testing.T) {
	sealed := strings.Replace(showLive, `"state":"live"`, `"state":"detached"`, 1)
	r, err := SealedRecordFromShow([]byte(sealed))
	if err != nil || r.ID != "bb12812cf7de95383352f0a92ccbf349" || r.Gen != 6 || r.Holder != "s1/r1" || r.Copy != "3df8a5ef544dd2c951e4bf575ee53b4c" || r.Position != 520 || r.Root == "" {
		t.Fatalf("a sealed record's answer: %+v, %v", r, err)
	}
	for name, answer := range map[string]string{
		"a live record":      showLive,
		"a published record": strings.Replace(showLive, `"state":"live"`, `"state":"published"`, 1),
		"no copy id":         strings.Replace(sealed, `"copy_id":"3df8a5ef544dd2c951e4bf575ee53b4c",`, ``, 1),
		"one more byte":      sealed + "]",
	} {
		t.Run(name, func(t *testing.T) {
			if r, err := SealedRecordFromShow([]byte(answer)); !errors.Is(err, ErrNotRead) || r != (Record{}) {
				t.Fatalf("want a refusal and no record; got %+v, %v", r, err)
			}
		})
	}
	if _, err := RecordFromShow([]byte(sealed)); !errors.Is(err, ErrNotRead) {
		t.Fatalf("the observation's reader took a sealed record: %v", err)
	}
}
