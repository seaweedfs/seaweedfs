package layout

import (
	"bytes"
	"context"
	"errors"
	"testing"
)

// A never-cut named record still names the birth's empty image (no object):
// publishing it is refused, finally, with nothing sent and the record's
// bytes unchanged. A Published record always names a root that is an object.
func TestPublishRefusesANeverCutRecord(t *testing.T) {
	h := namedRecord(t, "v")
	h.Gen = 1 // as read back from the store after its create
	if h.Current == nil || *h.Current != EmptyRoot || h.State != StateDetached {
		t.Fatalf("fixture: current %v, state %s; want the birth's empty image, Detached", h.Current, h.State)
	}
	st := namedMemHead{&memHead{h: &h}}
	before := encoded(t, *st.h)
	if _, err := RunPublish(context.Background(), st, h.VolumeID, h.Gen); !errors.Is(err, ErrNothingToPublish) || st.updates != 0 {
		t.Fatalf("publish of a never-cut record: %v, %d sends; want ErrNothingToPublish, none", err, st.updates)
	}
	if !bytes.Equal(encoded(t, *st.h), before) {
		t.Fatal("refused publish changed the record's bytes")
	}
}

// Generation zero is never a session's: a named root write under it, whose
// empty root would carry the birth's empty image's name, is refused before
// any object is written.
func TestNoNamedWriteUnderGenerationZero(t *testing.T) {
	m := newMemObjects("/blocks/" + NamedObjectsDir)
	if rn, _, err := NameRootAt(Root{}, 0); err != nil || rn != EmptyRoot {
		t.Fatalf("premise: an empty root at generation zero is named %s (%v); want EmptyRoot", rn, err)
	}
	if _, err := PrepareRootDeltaOnce(context.Background(), m, Root{}, nil, "s-0", 0); err == nil || len(m.objs) != 0 || len(m.writes) != 0 {
		t.Fatalf("named write at generation zero: %v, %d objects; want refused, none", err, len(m.objs))
	}
	if _, err := PrepareRootDeltaOnce(context.Background(), m, Root{}, nil, "s-1", 1); err != nil || len(m.objs) != 1 {
		t.Fatalf("named write at generation 1: %v, %d objects; want one root", err, len(m.objs))
	}
}
