package hold

import (
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
)

const volume = "0123456789abcdef0123456789abcdef"

func record(text string) Record {
	return Record{Format: 1, Volume: volume, Name: "n1", Disk: "d1", Wish: 3, Boot: "b1", Time: time.Unix(1, 0).UTC(), Operation: "sync", Error: text}
}

func TestAHoldIsReadAsItWasWritten(t *testing.T) {
	dir := t.TempDir()
	if r, err := Look(dir, volume); r != nil || err != nil {
		t.Fatalf("no hold: %+v, %v", r, err)
	}
	var mark string
	for _, text := range []string{"the first", "the second"} { // the second fault changes nothing
		if err := Write(dir, record(text)); err != nil {
			t.Fatal(err)
		}
		r, err := Look(dir, volume)
		if err != nil || r == nil || len(r.Mark) != 16 || mark != "" && r.Mark != mark {
			t.Fatalf("the hold after %s: %+v, %v; want the first, with its mark %q", text, r, err, mark)
		}
		mark, r.Mark = r.Mark, ""
		if *r != record("the first") {
			t.Fatalf("the hold after %s: %+v; want the first", text, r)
		}
	}
	if r, err := Look(dir, "f"+volume[1:]); r != nil || err != nil {
		t.Errorf("another volume: %+v, %v; want none", r, err)
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Errorf("%d files, %v; want the hold alone", len(files), err)
	}
}

// What cannot be read is not "no hold".
func TestAHoldThatIsNotKnown(t *testing.T) {
	away := filepath.Join(t.TempDir(), "away")
	if r, err := Look(away, volume); r != nil || err == nil {
		t.Errorf("the place is away: %+v, %v; want an error", r, err)
	}
	if Write(away, record("")) == nil {
		t.Error("a hold was written, and its place is away")
	}
	if _, err := os.Lstat(away); err == nil {
		t.Error("the place was made")
	}
	for name, text := range map[string]string{"empty": "", "cut short": `{"format":1,"vol`, "of another volume": `{"format":1,"volume":"f"}`, "of a later program": `{"format":2,"volume":"` + volume + `"}`} {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, volume+".json"), []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
		if r, err := Look(dir, volume); r != nil || err == nil {
			t.Errorf("a hold that is %s: %+v, %v; want an error", name, r, err)
		}
	}
}

// A hold goes only under the volume's lock, so never beside its process, and only
// the one that the call names, as it is there under the lock. The guard is
// there from before the hold is touched until all is safe.
func TestAHoldIsReleasedUnderTheLock(t *testing.T) {
	dir := t.TempDir()
	if err := Write(dir, record("EIO")); err != nil {
		t.Fatal(err)
	}
	mark := func() string {
		t.Helper()
		r, err := Look(dir, volume)
		if err != nil {
			t.Fatal(err)
		}
		if r == nil {
			return ""
		}
		return r.Mark
	}
	first := mark()
	there := func() string { return map[bool]string{true: "held", false: "none"}[mark() != ""] }
	var steps []string
	lock := func(name string) (func(), error) {
		steps = append(steps, "lock "+name, there())
		return func() { steps = append(steps, there(), "unlock") }, nil
	}
	guard := func() (func() error, error) {
		steps = append(steps, "guard", there())
		return func() error { steps = append(steps, there(), "guard away"); return nil }, nil
	}
	busy, noGuard := errors.New("its process has the lock"), errors.New("no guard can be made")
	if _, err := Release(dir, volume, first, func(string) (func(), error) { return nil, busy }, guard); !errors.Is(err, busy) || there() != "held" {
		t.Errorf("beside a process: %v, %s; want %v and held", err, there(), busy)
	}
	if _, err := Release(dir, "f"+volume[1:], first, lock, guard); !errors.Is(err, ErrNone) || there() != "held" {
		t.Errorf("another volume: %v, %s; want %v and held", err, there(), ErrNone)
	}
	if _, err := Release(dir, volume, first, lock, func() (func() error, error) { return nil, noGuard }); !errors.Is(err, noGuard) || there() != "held" {
		t.Errorf("without a guard: %v, %s; want %v and held", err, there(), noGuard)
	}
	for _, m := range []string{"", first[:15], "0123456789abcdef"} {
		if r, err := Release(dir, volume, m, lock, guard); !errors.Is(err, ErrAnother) || r.Mark != first || there() != "held" {
			t.Errorf("with the mark %q: %+v, %v, %s; want %v, the one that is there, and held", m, r, err, there(), ErrAnother)
		}
	}
	steps = nil
	if r, err := Release(dir, volume, first, lock, guard); err != nil || r.Mark != first || r.Error != "EIO" {
		t.Errorf("released: %+v, %v", r, err)
	}
	if want := []string{"lock n1", "held", "guard", "held", "none", "guard away", "none", "unlock"}; !slices.Equal(steps, want) {
		t.Errorf("the steps %q; want %q", steps, want)
	}
	if _, err := Release(dir, volume, first, lock, guard); !errors.Is(err, ErrNone) {
		t.Errorf("a second time: %v; want %v", err, ErrNone)
	}
	if _, err := Release(filepath.Join(dir, "away"), volume, first, lock, guard); err == nil || errors.Is(err, ErrNone) {
		t.Errorf("the place is away: %v; want an error, and not %v", err, ErrNone)
	}
}

// Fault A was looked at and released, and the same copy meets fault B. A late call
// for A finds B: also when B is written while the call waits for the lock.
func TestALateReleaseDoesNotTakeTheNextHold(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, volume+".json")
	write := func(text string) string {
		t.Helper()
		if err := os.Remove(path); err != nil && !errors.Is(err, os.ErrNotExist) {
			t.Fatal(err)
		}
		if err := Write(dir, record(text)); err != nil {
			t.Fatal(err)
		}
		r, err := Look(dir, volume)
		if err != nil || r == nil {
			t.Fatal(r, err)
		}
		return r.Mark
	}
	a, b := write("fault A"), ""
	lock := func(string) (func(), error) {
		if b == "" {
			b = write("fault B")
		}
		return func() {}, nil
	}
	guard := func() (func() error, error) {
		t.Error("a guard for a release that is refused")
		return func() error { return nil }, nil
	}
	for _, when := range []string{"before the lock was taken", "long ago"} {
		if r, err := Release(dir, volume, a, lock, guard); !errors.Is(err, ErrAnother) || r.Mark != b || b == a {
			t.Errorf("fault B was written %s: %+v, %v; want %v with the mark %q, which is not A's %q", when, r, err, ErrAnother, b, a)
		}
	}
	if r, err := Look(dir, volume); err != nil || r == nil || r.Error != "fault B" {
		t.Errorf("the hold: %+v, %v; want fault B", r, err)
	}
}

// The id comes from a call and becomes a path.
func TestAnIdThatIsNone(t *testing.T) {
	dir := t.TempDir()
	in := filepath.Join(dir, "in")
	if err := os.Mkdir(in, 0o700); err != nil {
		t.Fatal(err)
	}
	for _, id := range []string{"", "..", "../" + volume, "F" + volume[1:], volume + "0"} {
		r := record("EIO")
		r.Volume = id
		_, look := Look(in, id)
		_, release := Release(in, id, "", func(string) (func(), error) { return func() {}, nil }, func() (func() error, error) { return func() error { return nil }, nil })
		if Write(in, r) == nil || look == nil || release == nil || errors.Is(release, ErrNone) {
			t.Errorf("%q was taken for an id: look %v, release %v", id, look, release)
		}
	}
	if files, err := os.ReadDir(dir); err != nil || len(files) != 1 {
		t.Errorf("%d files beside the place, %v", len(files), err)
	}
}
