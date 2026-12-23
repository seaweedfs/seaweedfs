package layout

import (
	"context"
	"strings"
	"testing"
)

// The birth decides the path: a record with a birth (a named volume) opens
// only through StartAt. layout.Start refuses it at its read, before any
// write, naming StartAt; any state of the record.
func TestStartRefusesABornRecordAtItsRead(t *testing.T) {
	h := namedRecord(t, "guard")
	h.Gen = 1
	st := namedMemHead{&memHead{h: &h}}
	local := LocalRoot{Geometry: namedGeo, ClaimID: "k1", Fresh: true, CanStartFrom: anyStart}
	_, err := Start(context.Background(), st, &fakeLease{ended: true}, HolderID{Epoch: 1, Holder: "srv-a"}, local)
	if err == nil || !strings.Contains(err.Error(), "StartAt") || st.updates != 0 {
		t.Fatalf("Start on a born record: %v (%d writes); want a refusal naming StartAt, no write", err, st.updates)
	}
}
