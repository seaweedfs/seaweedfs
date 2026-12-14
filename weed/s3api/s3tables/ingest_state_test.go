package s3tables

import (
	"errors"
	"testing"
)

func TestIngestStateRoundTrip(t *testing.T) {
	record := []byte(`{"name":"t","metadata":{"fullMetadata":{"format-version":2,"table-uuid":"9c12d441-03fe-4693-9a96-a0705ddf69c1"}}}`)
	state := newIngestState(map[string][]byte{ExtendedKeyMetadata: record})
	if state.TableUUID != "9c12d441-03fe-4693-9a96-a0705ddf69c1" || state.Incarnation == "" || state.Fence != (Fence{State: FenceOpen}) {
		t.Fatalf("new state %+v", state)
	}
	if other := newIngestState(map[string][]byte{ExtendedKeyMetadata: record}); other.Incarnation == state.Incarnation {
		t.Fatal("a table created again must get a new incarnation")
	}
	if bare := newIngestState(nil); bare.TableUUID == "" {
		t.Fatal("a table without Iceberg metadata needs a uuid too")
	}

	state.Fence = Fence{State: FenceClosing, Epoch: 3}
	state.Watermark = Watermark{Sequence: 7, Rows: 700, Bytes: 7000}
	data, err := state.Encode()
	if err != nil {
		t.Fatal(err)
	}
	decoded, err := DecodeIngestState(data)
	if err != nil || decoded != state {
		t.Fatalf("decoded %+v, %v; want %+v", decoded, err, state)
	}
	if decoded.LockName() != "s3tables.table.9c12d441-03fe-4693-9a96-a0705ddf69c1."+state.Incarnation {
		t.Fatalf("lock name %s", decoded.LockName())
	}

	for _, bad := range []string{
		`not json`,
		`{"tableUuid":"u","fence":{"state":"open"}}`,
		`{"tableUuid":"u","incarnation":"i","fence":{"state":"shut"}}`,
		`{"tableUuid":"u","incarnation":"i","fence":{"state":"closing","epoch":0}}`,
	} {
		if _, err := DecodeIngestState([]byte(bad)); !errors.Is(err, ErrInvalidIngestState) {
			t.Errorf("decode %s: %v", bad, err)
		}
	}
}

func TestIngestStateTransitions(t *testing.T) {
	base := IngestState{TableUUID: "u", Incarnation: "i", Fence: Fence{State: FenceOpen, Epoch: 2}, Watermark: Watermark{Sequence: 5, Rows: 50, Bytes: 500}}
	with := func(edit func(*IngestState)) IngestState {
		next := base
		edit(&next)
		return next
	}
	at := func(state FenceState, epoch uint64) IngestState {
		return with(func(s *IngestState) { s.Fence = Fence{State: state, Epoch: epoch} })
	}
	steps := []struct {
		name     string
		from, to IngestState
		ok       bool
	}{
		{"unchanged", base, base, true},
		{"commit advances the watermark", base, with(func(s *IngestState) { s.Watermark = Watermark{Sequence: 6, Rows: 60, Bytes: 600} }), true},
		{"watermark moves back", base, with(func(s *IngestState) { s.Watermark.Sequence = 4 }), false},
		{"rows move back", base, with(func(s *IngestState) { s.Watermark = Watermark{Sequence: 6, Rows: 40, Bytes: 600} }), false},
		{"rows grow without a sequence", base, with(func(s *IngestState) { s.Watermark.Rows = 51 }), false},
		{"open to closing at a newer epoch", base, at(FenceClosing, 3), true},
		{"open to closing at the same epoch", base, at(FenceClosing, 2), false},
		{"closing to releasing", at(FenceClosing, 3), at(FenceReleasing, 3), true},
		{"closing to releasing of another epoch", at(FenceClosing, 3), at(FenceReleasing, 4), false},
		{"closing straight to open", at(FenceClosing, 3), at(FenceOpen, 3), false},
		{"releasing to open", at(FenceReleasing, 3), at(FenceOpen, 3), true},
		{"releasing to open at another epoch", at(FenceReleasing, 3), at(FenceOpen, 4), false},
		{"open to releasing", base, at(FenceReleasing, 3), false},
		{"open to open at a newer epoch", base, at(FenceOpen, 3), false},
		{"another incarnation", base, with(func(s *IngestState) { s.Incarnation = "j" }), false},
		{"another table", base, with(func(s *IngestState) { s.TableUUID = "v" }), false},
		{"invalid next", base, with(func(s *IngestState) { s.Fence.State = "shut" }), false},
	}
	for _, step := range steps {
		err := step.from.ValidateTransition(step.to)
		if (err == nil) != step.ok {
			t.Errorf("%s: %v", step.name, err)
		}
		if err != nil && !errors.Is(err, ErrInvalidIngestState) {
			t.Errorf("%s: %v is not ErrInvalidIngestState", step.name, err)
		}
	}
}
