package layout

import (
	"context"
	"encoding/json"
	"os"
	"reflect"
	"testing"
)

type exportedHeadCensus struct {
	SchemaVersion int               `json:"schema_version"`
	FieldGroups   map[string]string `json:"field_groups"`
	Rows          []struct {
		Cause     HeadWriteCause `json:"cause"`
		Kind      string         `json:"kind"`
		MayChange []string       `json:"may_change"`
	} `json:"rows"`
}

func TestMachineReadableHeadCensusNamesExactlyTheTypedCauses(t *testing.T) {
	raw, err := os.ReadFile("head-write-census.json")
	if err != nil {
		t.Fatal(err)
	}
	var census exportedHeadCensus
	decoderErr := json.Unmarshal(raw, &census)
	if decoderErr != nil {
		t.Fatal(decoderErr)
	}
	if census.SchemaVersion != 1 {
		t.Fatalf("schema=%d", census.SchemaVersion)
	}
	observable := map[string]bool{"list": true, "lists": true, "volume_id": true, "epoch": true, "holder": true, "claim_id": true, "activity": true, "current": true, "position": true, "state": true, "snapshots": true, "snapshots[].Dependents": true, "version": true, "current_bytes": true, "ext": true, "endpoint": true, "history": true}
	for field := range census.FieldGroups {
		if !observable[field] {
			t.Fatalf("unobservable census field %s", field)
		}
	}
	headFields := map[string]bool{"List": true, "Lists": true, "Gen": true, "VolumeID": true, "Epoch": true, "Holder": true, "ClaimID": true, "Activity": true, "Current": true, "Position": true, "Snapshots": true, "State": true, "Version": true, "CurrentBytes": true, "Ext": true,
		// birth (a named record's geometry) is no census group: only the create
		// writes it and no update may change it (ErrBirthChanged in runTransition,
		// TestNamedBirthSurvivesTransitionsAndCannotChange); it is not in status.
		"birth": true,
		// endpoint and history: named-record fields read through Head.Endpoint
		// and Head.History, and in the record bytes; census groups of their own.
		"endpoint": true, "history": true}
	typ := reflect.TypeOf(Head{})
	for n := 0; n < typ.NumField(); n++ {
		if !headFields[typ.Field(n).Name] {
			t.Fatalf("HEAD field %s has no observable census category", typ.Field(n).Name)
		}
	}
	seen := map[HeadWriteCause]bool{}
	for _, row := range census.Rows {
		if !row.Cause.Known() || seen[row.Cause] {
			t.Fatalf("unknown/duplicate cause %q", row.Cause)
		}
		seen[row.Cause] = true
		expectedKind := "update"
		if row.Cause == CauseCreate || row.Cause == CauseTombstone {
			expectedKind = "create"
		}
		if row.Kind != expectedKind {
			t.Fatalf("cause %s kind=%s want=%s", row.Cause, row.Kind, expectedKind)
		}
		if len(row.MayChange) == 0 {
			t.Fatalf("cause %s has no field mask", row.Cause)
		}
		fields := map[string]bool{}
		for _, field := range row.MayChange {
			if census.FieldGroups[field] == "" || fields[field] {
				t.Fatalf("cause %s unknown/duplicate field %s", row.Cause, field)
			}
			fields[field] = true
		}
	}
	for _, cause := range HeadWriteCauses {
		if !seen[cause] {
			t.Fatalf("missing cause %s", cause)
		}
	}
	if len(seen) != len(HeadWriteCauses) {
		t.Fatal("extra row")
	}
}

// Compare decoded records, separating snapshot membership/content from the
// dependents of retained entries. Gen is the store's separate +1 condition.
func changedCensusGroups(before, after Head) []string {
	var out []string
	a, b := reflect.ValueOf(before), reflect.ValueOf(after)
	jsonKeys := map[string]string{"List": "list", "Lists": "lists", "VolumeID": "volume_id", "Epoch": "epoch", "Holder": "holder", "ClaimID": "claim_id", "Activity": "activity", "Current": "current", "Position": "position", "State": "state", "Version": "version", "CurrentBytes": "current_bytes", "Ext": "ext"}
	for _, name := range []string{"List", "Lists", "VolumeID", "Epoch", "Holder", "ClaimID", "Activity", "Current", "Position", "State", "Version", "CurrentBytes", "Ext"} {
		if !reflect.DeepEqual(a.FieldByName(name).Interface(), b.FieldByName(name).Interface()) {
			out = append(out, jsonKeys[name])
		}
	}
	entriesChanged := len(before.Snapshots) != len(after.Snapshots)
	depsChanged := false
	for name, old := range before.Snapshots {
		next, ok := after.Snapshots[name]
		if !ok {
			entriesChanged = true
			continue
		}
		if !reflect.DeepEqual(old.Dependents, next.Dependents) {
			depsChanged = true
		}
		old.Dependents = nil
		next.Dependents = nil
		if !reflect.DeepEqual(old, next) {
			entriesChanged = true
		}
	}
	if entriesChanged {
		out = append(out, "snapshots")
	}
	if depsChanged {
		out = append(out, "snapshots[].Dependents")
	}
	return out
}
func TestMachineReadableHeadCensusCoversRealTransitionFieldSets(t *testing.T) {
	t.Run("legacy", func(t *testing.T) { checkRealTransitionFieldSets(t, false) })
	t.Run("reserved", func(t *testing.T) { checkRealTransitionFieldSets(t, true) })
}

func checkRealTransitionFieldSets(t *testing.T, reserved bool) {
	raw, err := os.ReadFile("head-write-census.json")
	if err != nil {
		t.Fatal(err)
	}
	var census exportedHeadCensus
	if err = json.Unmarshal(raw, &census); err != nil {
		t.Fatal(err)
	}
	masks := map[HeadWriteCause]map[string]bool{}
	for _, row := range census.Rows {
		mask := map[string]bool{}
		for _, field := range row.MayChange {
			mask[field] = true
		}
		masks[row.Cause] = mask
	}
	root := RootName{Hash: Sum([]byte("image"))}
	newRoot := RootName{Hash: Sum([]byte("new-image"))}
	base := func() Head {
		h := idleHead()
		if reserved {
			h.Version = HeadVersion1
			h.Lists = reservedListsFixture(t)
		}
		h.State = StateLive
		h.Current = &root
		h.Position = 5
		h.Snapshots = map[string]Snapshot{"daily": {Root: root, Position: 5}}
		if reserved {
			sn := h.Snapshots["daily"]
			sn.Gen = h.Gen
			h.Snapshots["daily"] = sn
		}
		return h
	}
	snap := func() Head { h := base(); h.Activity = Activity{Kind: ActSnap, Session: "s"}; return h }
	clean := func() Head { h := base(); h.Activity = Activity{Kind: ActClean, Session: "s"}; return h }
	detached := func() Head { h := base(); h.State = StateDetached; return h } // a claim or a delete starts here
	rows := []struct {
		cause  HeadWriteCause
		before func() Head
		step   func(Head) (Head, bool, error)
	}{
		{CauseClaim, detached, func(h Head) (Head, bool, error) {
			return h.Claim(HolderID{Epoch: 4, Holder: "new", ClaimID: "new-claim"})
		}},
		{CauseStartRestart, snap, func(h Head) (Head, bool, error) { return h.Restart(me) }},
		{CauseRecover, func() Head { // a restore is of a named record
			h := snap()
			nb, err := NamedBirth(h.VolumeID, tableGeometry)
			if err != nil {
				t.Fatal(err)
			}
			h.birth, h.Version = nb.birth, HeadVersion1
			return h
		}, func(h Head) (Head, bool, error) {
			return h.Recover(HolderID{Epoch: h.Epoch + 1, Holder: "new", ClaimID: "new-claim", Endpoint: Endpoint{Data: "n:1", Control: "n:2"}})
		}},
		{CauseSessionBegin, base, func(h Head) (Head, bool, error) { return h.Begin(me, "s") }},
		{CauseSessionRollback, snap, func(h Head) (Head, bool, error) { return h.Abort(me, "s") }},
		{CauseCommit, snap, func(h Head) (Head, bool, error) {
			return h.Commit(me, "s", newRoot, 6, "new", SnapshotMeta{}, StateDetached)
		}},
		{CauseSnapshotUnchanged, func() Head { h := snap(); h.Current = nil; h.Snapshots = nil; h.Position = 0; return h }, func(h Head) (Head, bool, error) {
			return h.Commit(me, "s", newRoot, 0, "first", SnapshotMeta{}, StateLive)
		}},
		{CauseStopAbort, snap, func(h Head) (Head, bool, error) { return h.Abort(me, "s") }},
		{CauseCleanBegin, base, func(h Head) (Head, bool, error) { return h.BeginClean(me, "s") }},
		{CauseCleanEnd, clean, func(h Head) (Head, bool, error) { return h.EndClean(me, "s") }},
		{CauseSnapshotRetire, base, func(h Head) (Head, bool, error) { return h.RetireSnapshot("daily", 1) }},
		{CauseSnapshotDelete, base, func(h Head) (Head, bool, error) { return h.DeleteSnapshot("daily") }},
		{CauseDependentAdd, base, func(h Head) (Head, bool, error) {
			return h.AddDependent("daily", Dependent{Target: "target", TargetID: idFor("target"), Root: root}, root)
		}},
		{CauseDeleteMarking, detached, func(h Head) (Head, bool, error) { return h.MarkDeleting() }},
		{CauseDeleteDone, func() Head { h := base(); h.State = StateDeleting; return h }, func(h Head) (Head, bool, error) { return h.MarkDeleted() }},
		{CauseDependentRelease, func() Head {
			h := base()
			sn := h.Snapshots["daily"]
			sn.Dependents = deps(root, "target")
			h.Snapshots["daily"] = sn
			return h
		}, func(h Head) (Head, bool, error) { return h.ReleaseDependent(idFor("target")) }},
	}
	for _, row := range rows {
		t.Run(string(row.cause), func(t *testing.T) {
			before := row.before()
			stored := before.clone()
			store := &memHead{h: &stored}
			_, err := runTransition(context.Background(), store, row.cause, row.step)
			if err != nil || store.updates != 1 {
				t.Fatalf("transition did not write exactly once: writes=%d err=%v", store.updates, err)
			}
			after := *store.h
			assertReservedLists(t, before, after)
			if after.Gen != before.Gen+1 {
				t.Fatalf("generation did not advance: %d -> %d", before.Gen, after.Gen)
			}
			for _, field := range changedCensusGroups(before, after) {
				if !masks[row.cause][field] {
					t.Errorf("%s changes %s outside exported census", row.cause, field)
				}
			}
			// An identity rewrite is outside every update row, even a valid-looking one.
			after.VolumeID = idFor("foreign")
			foundForbidden := false
			for _, field := range changedCensusGroups(before, after) {
				if !masks[row.cause][field] {
					foundForbidden = true
				}
			}
			if !foundForbidden {
				t.Fatal("census permits rewriting an existing volume identity")
			}
		})
	}
}

func TestMachineReadableHeadCensusCoversExclusiveCreateWriters(t *testing.T) {
	raw, err := os.ReadFile("head-write-census.json")
	if err != nil {
		t.Fatal(err)
	}
	var census exportedHeadCensus
	if err = json.Unmarshal(raw, &census); err != nil {
		t.Fatal(err)
	}
	masks := map[HeadWriteCause]map[string]bool{}
	for _, row := range census.Rows {
		mask := map[string]bool{}
		for _, field := range row.MayChange {
			mask[field] = true
		}
		masks[row.Cause] = mask
	}
	check := func(cause HeadWriteCause, h Head) {
		t.Helper()
		if len(h.Lists) != 0 {
			t.Fatal("exclusive create populated reserved lists")
		}
		if h.Gen != 1 {
			t.Fatalf("create generation=%d", h.Gen)
		}
		for _, field := range changedCensusGroups(Head{}, h) {
			if !masks[cause][field] {
				t.Fatalf("create %s wrote %s outside census", cause, field)
			}
		}
	}
	ctx := context.Background()
	root := RootName{Hash: Sum([]byte("restored image"))}
	for _, current := range []*RootName{nil, &root} {
		st := newMemNewVolume()
		v := Volume{ID: idFor("created"), Name: "created", Geometry: Geometry{SizeBytes: 64 * 4096, BlockSize: 4096, ChunkBytes: 4 * 4096}, Format: VolumeFormat}
		if _, err := createVolume(ctx, st, v, current); err != nil {
			t.Fatal(err)
		}
		if st.h == nil {
			t.Fatal("create wrote no HEAD")
		}
		check(CauseCreate, *st.h)
	}
	source, target, reader := operatorCase(t, nil, nil, false)
	if _, err := OperatorReleaseDependent(ctx, source, target, reader, idFor("t")); err != nil {
		t.Fatal(err)
	}
	if target.h == nil || target.h.State != StateDeleted {
		t.Fatal("release wrote no tombstone")
	}
	check(CauseTombstone, *target.h)
}
