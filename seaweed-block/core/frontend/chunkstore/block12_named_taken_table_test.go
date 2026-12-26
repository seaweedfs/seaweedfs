package chunkstore

import (
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
)

// ONE DECISION POINT:
// THE ANSWER TO "THE NAME IS TAKEN" IS ONE
// CLASSIFICATION OF THE RECORD READ, the same at every door:
//
//	door 1  a start's read of its target name, before any send;
//	door 2  a start's readback after its exclusive create did not land
//	        (the record came between its read and its create);
//	door 3  a plain create whose name was taken BEFORE the call: its exclusive
//	        create is refused by the store and it reads the record back
//	        (a plain create has no read before its send);
//	door 4  a plain create whose name is taken between its draw and its send.
//
// EVERY RECORD STATE is driven through each door, with the birth the asker
// asks for and with another birth:
//
//	Deleting, Deleted           refused (the record is kept), whatever its birth
//	Published                   refused (an image is not a volume to attach),
//	                            whatever its birth
//	Detached or Live, equal     EXISTS (a Live record's EXISTS is not permission
//	                            to attach: the volume has its holder)
//	Detached or Live, other     CONFLICT
//	a record that cannot be read: the call stops with the read's error
//
// The one answer a door adds: after its own send, a record that carries the id
// this call drew is its own create: CREATED (doors 2 and 3 only).
// The record at the name is never changed by the loser.
func TestBlock12ATakenNameIsClassifiedAlikeAtEveryDoor(t *testing.T) {
	ctx := context.Background()
	lh, img := imageFixture(t)
	geo, _ := img.Birth()
	names := "/blocks/" + layout.NamedRecordDir
	draw := newNamedID
	t.Cleanup(func() { newNamedID = draw })

	// record builds a record of id in the given state, born of base (the
	// zero id: a plain birth).
	record := func(state string, base layout.VolumeID) layout.Head {
		id, err := draw()
		if err != nil {
			t.Fatal(err)
		}
		h, err := layout.NamedBirthFrom(id, geo, base)
		if err != nil {
			t.Fatal(err)
		}
		if state == layout.StateLive {
			h.State, h.Holder, h.ClaimID, h.Epoch = layout.StateLive, "a", "k-a", 1
		} else {
			h.State = state
		}
		return h
	}
	type want struct {
		outcome NamedCreateOutcome
		err     error
	}
	classify := func(state string, equal bool) want {
		switch {
		case state == layout.StateDeleting || state == layout.StateDeleted:
			return want{"", ErrNamedDeleted}
		case state == layout.StatePublished:
			return want{"", layout.ErrPublished}
		case equal:
			return want{NamedExists, nil}
		}
		return want{NamedConflict, ErrNamedConflict}
	}
	said := func(got NamedCreateResult, err error) string {
		switch {
		case errors.Is(err, ErrNamedDeleted):
			return "REFUSED (deleted)"
		case errors.Is(err, layout.ErrPublished):
			return "REFUSED (published)"
		case errors.Is(err, ErrNamedConflict):
			return "CONFLICT"
		case err != nil:
			return "error"
		}
		return string(got.Outcome)
	}
	t.Logf("TABLE  %-10s %-14s | %-19s | %-19s | %-19s | %-19s", "state", "birth", "start, before send", "start, readback", "plain, taken before", "plain, taken at send")
	check := func(t *testing.T, door string, got NamedCreateResult, err error, w want, planted layout.Head, name string) {
		t.Helper()
		if (errors.Is(err, ErrNamedDeleted) || errors.Is(err, layout.ErrPublished)) && !(strings.Contains(err.Error(), "id "+planted.VolumeID.String()) && strings.Contains(err.Error(), "generation 1") && strings.Contains(err.Error(), "state "+planted.State)) {
			t.Fatalf("%s: the refusal does not show the record's id, generation and state: %v", door, err)
		}
		if w.err == nil && err != nil || w.err != nil && !errors.Is(err, w.err) || got.Outcome != w.outcome && !(w.outcome == "" && got.Outcome != NamedCreated && got.Outcome != NamedExists) {
			t.Fatalf("%s: answered %q, %v; want %q, %v", door, got.Outcome, err, w.outcome, w.err)
		}
		_, there, rerr := lh.cat.OpenNamed(ctx, name)
		if rerr != nil || there.VolumeID != planted.VolumeID || there.State != planted.State {
			t.Fatalf("%s: the record at the name after the answer: id %s state %q (%v); want the planted record unchanged", door, there.VolumeID, there.State, rerr)
		}
	}
	n := 0
	for _, state := range []string{layout.StateDetached, "live", layout.StatePublished, layout.StateDeleting, layout.StateDeleted} {
		for _, equal := range []bool{true, false} {
			st, eq := state, equal
			label := st
			if eq {
				label += ", the asked birth"
			} else {
				label += ", another birth"
			}
			t.Run(label, func(t *testing.T) {
				n++
				tag := string(rune('a' + n))
				// THE START (asks for a birth with the image as its base).
				startBase := lh.v.ID
				other := layout.VolumeID{} // a plain birth is another birth for a start
				base := startBase
				if !eq {
					base = other
				}
				w := classify(takenState(st), eq)
				// door 1: the record is there before the start.
				h1 := record(takenState(st), base)
				plantRecordAt(t, lh.ff, names, "s1"+tag, h1, 1)
				newNamedID = draw
				got, err := lh.cat.StartNamedFrom(ctx, "s1"+tag, "v")
				check(t, "door 1 (the start's read before any send)", got, err, w, h1, "s1"+tag)
				row := []string{said(got, err)}
				// door 2: the record arrives between the start's read and its create.
				h2 := record(takenState(st), base)
				newNamedID = func() (layout.VolumeID, error) {
					newNamedID = draw
					plantRecordAt(t, lh.ff, names, "s2"+tag, h2, 1)
					return draw()
				}
				got, err = lh.cat.StartNamedFrom(ctx, "s2"+tag, "v")
				check(t, "door 2 (the start's readback after a lost create)", got, err, w, h2, "s2"+tag)
				row = append(row, said(got, err))
				// THE PLAIN CREATE (asks for a plain birth): door 3. For it the
				// asked birth is the plain one, so "equal" is a plain record.
				pbase := layout.VolumeID{}
				if !eq {
					pbase = startBase
				}
				h3 := record(takenState(st), pbase)
				plantRecordAt(t, lh.ff, names, "p3"+tag, h3, 1)
				newNamedID = draw
				got, err = lh.cat.CreateNamed(ctx, "p3"+tag, geo)
				check(t, "door 3 (the plain create, its name taken before the call)", got, err, w, h3, "p3"+tag)
				row = append(row, said(got, err))
				h4 := record(takenState(st), pbase)
				newNamedID = func() (layout.VolumeID, error) {
					newNamedID = draw
					plantRecordAt(t, lh.ff, names, "p4"+tag, h4, 1)
					return draw()
				}
				got, err = lh.cat.CreateNamed(ctx, "p4"+tag, geo)
				check(t, "door 4 (the plain create, its name taken between its draw and its send)", got, err, w, h4, "p4"+tag)
				row = append(row, said(got, err))
				birth := "another"
				if eq {
					birth = "the asked one"
				}
				t.Logf("TABLE  %-10s %-14s | %-19s | %-19s | %-19s | %-19s", st, birth, row[0], row[1], row[2], row[3])
				for _, r := range row[1:] {
					if r != row[0] {
						t.Fatalf("the doors do not agree on a %s record of %s birth: %v", st, birth, row)
					}
				}
			})
		}
	}
	newNamedID = draw
	t.Run("a record that cannot be read", func(t *testing.T) {
		// The same four doors: the call stops with the read's error.
		plantBytes(lh.ff, names+"/bad1", []byte("not a record"))
		if got, err := lh.cat.StartNamedFrom(ctx, "bad1", "v"); err == nil || got.Outcome != "" {
			t.Fatalf("door 1 (the start's read before any send) over an unreadable record: %q %v; want the read's error", got.Outcome, err)
		}
		newNamedID = func() (layout.VolumeID, error) {
			newNamedID = draw
			plantBytes(lh.ff, names+"/bad2", []byte("not a record"))
			return draw()
		}
		if got, err := lh.cat.StartNamedFrom(ctx, "bad2", "v"); err == nil || got.Outcome != "" {
			t.Fatalf("door 2 (the start's readback) over an unreadable record: %q %v; want the read's error", got.Outcome, err)
		}
		newNamedID = draw
		plantBytes(lh.ff, names+"/bad3", []byte("not a record"))
		if got, err := lh.cat.CreateNamed(ctx, "bad3", geo); err == nil || got.Outcome != "" {
			t.Fatalf("door 3 (the plain create, its name taken before the call) over an unreadable record: %q %v; want the read's error", got.Outcome, err)
		}
		newNamedID = func() (layout.VolumeID, error) {
			newNamedID = draw
			plantBytes(lh.ff, names+"/bad4", []byte("not a record"))
			return draw()
		}
		if got, err := lh.cat.CreateNamed(ctx, "bad4", geo); err == nil || got.Outcome != "" {
			t.Fatalf("door 4 (the plain create, its name taken at its send) over an unreadable record: %q %v; want the read's error", got.Outcome, err)
		}
		newNamedID = draw
	})
	t.Run("the own id, after the send only", func(t *testing.T) {
		// The readback after this call's own send: a record that carries the id
		// this call drew is its own create: CREATED. Shown here for the plain
		// create (door 3). For a start (door 2) the true lost reply (its create
		// landed, the answer did not come) is TestBlock12StartNamedFromInterrupted;
		// here the record with its id is there BEFORE its first write, and the
		// start's look at the id it drew refuses it.
		for _, plain := range []bool{false, true} {
			name := "own-start"
			base := lh.v.ID
			if plain {
				name, base = "own-plain", layout.VolumeID{}
			}
			var mine layout.Head
			newNamedID = func() (layout.VolumeID, error) {
				newNamedID = draw
				id, err := draw()
				if err != nil {
					return id, err
				}
				if mine, err = layout.NamedBirthFrom(id, geo, base); err != nil {
					return id, err
				}
				plantRecordAt(t, lh.ff, names, name, mine, 1)
				return id, nil
			}
			var got NamedCreateResult
			var err error
			if plain {
				got, err = lh.cat.CreateNamed(ctx, name, geo)
			} else {
				got, err = lh.cat.StartNamedFrom(ctx, name, "v")
			}
			if plain && (err != nil || got.Outcome != NamedCreated || got.Ref.ID != mine.VolumeID) {
				t.Fatalf("%s: a readback that finds the id this call drew: %q %v; want CREATED", name, got.Outcome, err)
			}
			// The start looks at the id it drew BEFORE its first write and
			// finds the record that carries it: refused there, nothing sent.
			if !plain && !errors.Is(err, ErrNamedIDInUse) {
				t.Fatalf("%s: a record carrying the id the start drew, there before its first write: %q %v; want refused: the id is in use", name, got.Outcome, err)
			}
		}
		// door 1 has no own id: nothing was sent, no id was drawn.
	})
}

// takenState maps the test's "live" to the record's state value.
func takenState(s string) string {
	if s == "live" {
		return layout.StateLive
	}
	return s
}
