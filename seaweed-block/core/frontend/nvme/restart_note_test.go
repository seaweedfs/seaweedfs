package nvme

import (
	"bytes"
	"strings"
	"testing"
)

type steadyGate struct{ faulted bool }

func (g *steadyGate) Serves() bool                    { return true }
func (g *steadyGate) Hold() (release func(), _ error) { return func() {}, nil }
func (g *steadyGate) Faulted() bool                   { return g.faulted }

func noteTarget(door string, needLogin bool) *Target {
	t := new(Target)
	t.rights = &hostRights{gate: &steadyGate{}, volume: "v", copyID: "c", number: 7, label: "vm", door: door, needLogin: needLogin}
	return t
}

// Only the right that the note was made of goes on, over the same last write.
func TestRestartNote_OnlyTheSameRightGoesOn(t *testing.T) {
	login := loginDigest("name", "id")
	for _, needLogin := range []bool{false, true} {
		for _, door := range []string{DoorOpen, DoorSaved, DoorClosed, DoorEnded, DoorUncertain} {
			old := noteTarget(door, needLogin)
			if door == DoorOpen {
				old.rights.login, old.rights.secret = login, [loginHash]byte{1, 2, 3}
			}
			note, err := old.RestartNote(42)
			if err != nil {
				t.Fatal(err)
			}
			if door != DoorOpen && door != DoorSaved {
				if note != nil {
					t.Errorf("door %s leaves the note %s", door, note)
				}
				continue
			}
			for name, c := range map[string]struct {
				change func(*hostRights)
				note   []byte
				next   uint64
				ok     bool
			}{
				"the same":           {next: 42, ok: true},
				"another copy":       {change: func(r *hostRights) { r.copyID = "d" }, next: 42},
				"another volume":     {change: func(r *hostRights) { r.volume = "w" }, next: 42},
				"another number":     {change: func(r *hostRights) { r.number++ }, next: 42},
				"an uncertain right": {change: func(r *hostRights) { r.door = DoorUncertain }, next: 42},
				"one write more":     {next: 43},
				"one write less":     {next: 41},
				"with a tail":        {note: append(bytes.Clone(note), '\n'), next: 42},
				"cut":                {note: note[:len(note)-1], next: 42},
				"another door":       {note: bytes.Replace(note, []byte(door), []byte("ended"), 1), next: 42},
				"nothing":            {note: []byte{}, next: 42},
			} {
				now, b := noteTarget(DoorEnded, needLogin), note
				if c.change != nil {
					c.change(now.rights)
				}
				if c.note != nil {
					b = c.note
				}
				before := *now.rights
				err := now.GoOn(b, c.next)
				if (err == nil) != c.ok {
					t.Errorf("%s, login %t, %s: %v", door, needLogin, name, err)
				}
				if want := old.rights; c.ok && (now.rights.door != door || now.rights.login != want.login || needLogin && now.rights.secret != want.secret) {
					t.Errorf("%s, login %t: goes on as %+v", door, needLogin, now.rights)
				} else if !c.ok && (now.rights.door != before.door || now.rights.login != "" || now.rights.secret != before.secret) {
					t.Errorf("%s, login %t, %s: refused, and changed to %+v", door, needLogin, name, now.rights)
				}
				if err != nil && strings.Contains(err.Error(), login) {
					t.Errorf("%s: the error has the login: %v", name, err)
				}
			}
			if door == DoorOpen {
				if err := noteTarget(DoorEnded, !needLogin).GoOn(note, 42); err == nil {
					t.Error("a process that asks for another login goes on")
				}
			}
			old.rights.gate = &steadyGate{faulted: true}
			if note, _ := old.RestartNote(42); note != nil {
				t.Error("a stopped store leaves a note")
			}
		}
	}
}
