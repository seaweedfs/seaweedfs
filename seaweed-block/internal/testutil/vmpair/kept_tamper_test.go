package vmpair_test

// These controls are in the EXTERNAL test package on purpose: they can use
// only what a harness outside the package can use.

import (
	"reflect"
	"testing"

	"github.com/seaweedfs/seaweed-block/internal/testutil/vmpair"
)

func tamperServing() (vmpair.Serving, vmpair.LabelSample) {
	before := vmpair.Serving{ProcessID: "inc-a1", OSPID: 4242, StartTime: 987654, ID: "vol-1", Epoch: 3, Holder: "host-a", Copy: "copy-1"}
	at := vmpair.LabelSample{ImageRead: true, StatusRead: true, ProcessRead: true, RecordRead: true,
		ImageSHA256: "img-a", ProcessID: "inc-a1", HeadPosition: 4096, OSPID: 4242, StartTime: 987654,
		Live: true, ID: "vol-1", Epoch: 3, History: 2, Holder: "host-a", Copy: "copy-1"}
	return before, at
}

func tamperObserved() vmpair.KeptObserved {
	return vmpair.KeptObserved{
		ImageRead: true, StatusRead: true, ProcessRead: true, RecordRead: true, HostRead: true,
		ImageSHA256: "img-a",
		ProcessID:   "inc-a1", Attached: true, FrontierKnown: true, HeadPosition: 4096,
		OSPID: 4242, StartTime: 987654,
		Live: true, ID: "vol-1", Epoch: 3, History: 2, Holder: "host-a", Copy: "copy-1",
		ConnectionNew: true,
	}
}

// refresh writes into the label every value of vals that a caller OUTSIDE
// the package can write, and reports how many fields it could change. With
// the label's values private there is nothing to write.
func refresh(l *vmpair.KeptLabel, vals vmpair.KeptLabelValues) int {
	n := 0
	lv, vv := reflect.ValueOf(l).Elem(), reflect.ValueOf(vals)
	for i := 0; i < vv.NumField(); i++ {
		if f := lv.FieldByName(vv.Type().Field(i).Name); f.IsValid() && f.CanSet() {
			f.Set(vv.Field(i))
			n++
		}
	}
	return n
}

// AN ISSUED LABEL CANNOT BE REFRESHED. A harness that holds a rightly written
// label must not be able to bring it up to date with what it observes later:
// then every refusal would be one assignment away from a resume.
func TestAnIssuedLabelCannotBeRefreshed(t *testing.T) {
	// (1) After the label, a second connection writes one block and goes: the
	// head is ahead. The harness copies the later head into the label.
	t.Run("the head position, after a write", func(t *testing.T) {
		before, at := tamperServing()
		l := vmpair.MakeKeptLabel(before, at).Label
		if l == nil {
			t.Fatal("the label was refused")
		}
		o := tamperObserved()
		o.HeadPosition = 4097
		vals := l.Values()
		vals.HeadPosition = o.HeadPosition
		changed := refresh(l, vals)
		d := vmpair.DecideKept(l, o)
		if got := d.False(); d.Resume || !reflect.DeepEqual(got, []vmpair.Term{vmpair.TermHeadPosition}) {
			t.Fatalf("the label was refreshed (%d of its fields written from outside) and the decision is no longer the refusal on [head position]:\n%s", changed, d)
		}
		if l.Values().HeadPosition != 4096 {
			t.Fatalf("the label's head position is now %d; it was issued at 4096", l.Values().HeadPosition)
		}
	})
	// (2) After the label, a restore elsewhere: the store names another
	// holder. The harness rebuilds the mixed tuple inside the issued label.
	t.Run("the opening's tuple, after a restore elsewhere", func(t *testing.T) {
		before, at := tamperServing()
		l := vmpair.MakeKeptLabel(before, at).Label
		if l == nil {
			t.Fatal("the label was refused")
		}
		o := tamperObserved()
		o.History, o.Epoch, o.Holder, o.Copy = 3, 4, "host-b", "copy-9"
		vals := l.Values()
		vals.History, vals.Epoch, vals.Holder, vals.Copy = o.History, o.Epoch, o.Holder, o.Copy
		changed := refresh(l, vals)
		d := vmpair.DecideKept(l, o)
		if got := d.False(); d.Resume || !reflect.DeepEqual(got, []vmpair.Term{vmpair.TermHistory, vmpair.TermEpochHolderCopy}) {
			t.Fatalf("the label was refreshed (%d of its fields written from outside) and the decision is no longer the refusal on [history, epoch-holder-copy]:\n%s", changed, d)
		}
	})
	// (3) A label that was not issued is no label, whatever it is filled with.
	t.Run("a label made outside the package", func(t *testing.T) {
		var l vmpair.KeptLabel
		before, at := tamperServing()
		refresh(&l, vmpair.MakeKeptLabel(before, at).Label.Values())
		if d := vmpair.DecideKept(&l, tamperObserved()); d.Resume || !d.NoLabel {
			t.Fatalf("a label that MakeKeptLabel did not make was decided on:\n%s", d)
		}
	})
	// The copy for printing is whole.
	before, at := tamperServing()
	want := vmpair.KeptLabelValues{ImageSHA256: "img-a", ProcessID: "inc-a1", OSPID: 4242, StartTime: 987654,
		ID: "vol-1", Epoch: 3, Holder: "host-a", Copy: "copy-1", History: 2, HeadPosition: 4096}
	if got := vmpair.MakeKeptLabel(before, at).Label.Values(); got != want {
		t.Fatalf("the label's values for printing:\n got %+v\nwant %+v", got, want)
	}
}
