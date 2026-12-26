package vmpair

import (
	"errors"
	"reflect"
	"strings"
	"testing"
)

// The fixtures below are BUILT BY HAND from the answers' own Go types
// (cmd/sw-block: namedVolumeAnswer for the start-from, namedRestoreShowAnswer
// for the show) and from the documented status schema. No run of a command
// stands behind them yet; the first process row that uses a reader does.
const (
	idImage = "bb12812cf7de95383352f0a92ccbf349"
	idClone = "0c5a7e1d9f3b4a6e8d2c1b0a9f8e7d6c"
	rootR   = "3e9296fc50e818a32b0ce8991e3768df16dced328f423cecf57114015524c45e-g3"
	// The clone's OWN root: a start-from writes the new volume a root of its
	// own, of its first session, so its name is not the image's.
	rootClone = "a41c6e0b7d2f4983b5e1c0d9f8a7b6c5d4e3f2a1b0c9d8e7f6a5b4c3d2e1f0a9-g1"

	startFromCreated = `{"outcome":"CREATED","name":"c1","id":"` + idClone + `","state":"detached","gen":1,` +
		`"size_bytes":1073741824,"block_size":4096,"chunk_bytes":4194304,"image_id":"` + idImage + `"}`

	showPublished = `{"outcome":"SHOWN","name":"img","id":"` + idImage + `","state":"published","gen":8,"history":0,` +
		`"position":520,"root":"` + rootR + `","root_stamp":"x","snapshots":[],` +
		`"instead":"a published image is not restored: start a new volume from it (named-start-from)"}`

	showCloneLive = `{"outcome":"SHOWN","name":"c1","id":"` + idClone + `","state":"live","gen":2,"history":0,` +
		`"holder":"s1/r1","epoch":1,"copy_id":"3df8a5ef544dd2c951e4bf575ee53b4c","endpoint_data":"127.0.0.1:1","position":520,` +
		`"root":"` + rootClone + `","root_stamp":"x","snapshots":[]}`

	statusClone = `{"ProcessID":"p","VolumeID":"c1","ReplicaID":"r1","VolumeCount":1,"Volumes":[{"VolumeID":"c1","FrontierKnown":true,` +
		`"HeadLSN":520,"Chunk":{"Attached":true,"Fenced":false,"RemoteLSN":520,"Stats":{}}}]}`
)

// refusals runs read over every changed answer: each must be refused with
// ErrNotRead and return no value. A case whose replacement matched nothing
// is a broken case, not a pass.
func refusals[T comparable](t *testing.T, whole string, cases map[string]string, read func(answer []byte) (T, error)) {
	t.Helper()
	var zero T
	for name, answer := range cases {
		t.Run(name, func(t *testing.T) {
			if answer == whole {
				t.Fatal("the case does not change the answer: its replacement matched nothing")
			}
			v, err := read([]byte(answer))
			if !errors.Is(err, ErrNotRead) || v != zero {
				t.Fatalf("want a refusal and no value; got %+v, %v", v, err)
			}
		})
	}
}

func TestBirthFromStartFrom(t *testing.T) {
	b, err := BirthFromStartFrom([]byte(startFromCreated), "c1")
	want := Birth{Created: true, Detached: true, ID: idClone, Gen: 1, ImageID: idImage, SizeBytes: 1 << 30, BlockSize: 4096}
	if err != nil || b != want {
		t.Fatalf("a start-from's CREATED answer: %+v, %v; want %+v", b, err, want)
	}
	// EXISTS is a whole answer too: read, and NOT created by this call.
	exists := strings.Replace(startFromCreated, `"outcome":"CREATED"`, `"outcome":"EXISTS"`, 1)
	if b, err := BirthFromStartFrom([]byte(exists), "c1"); err != nil || b.Created || b.ID != idClone {
		t.Fatalf("an EXISTS answer is read as not created: %+v, %v", b, err)
	}
	// The state the command read back is a value: a record already claimed is
	// read as it is, CREATED and not detached, at the generation it had then.
	claimed := strings.Replace(strings.Replace(startFromCreated, `"state":"detached"`, `"state":"live"`, 1), `"gen":1,`, `"gen":2,`, 1)
	if b, err := BirthFromStartFrom([]byte(claimed), "c1"); err != nil || !b.Created || b.Detached || b.Gen != 2 {
		t.Fatalf("a CREATED answer read back after a claim: %+v, %v; want created, not detached, generation 2", b, err)
	}
	refusals(t, startFromCreated, map[string]string{
		"no outcome":                   strings.Replace(startFromCreated, `"outcome":"CREATED",`, ``, 1),
		"another outcome":              strings.Replace(startFromCreated, `"outcome":"CREATED"`, `"outcome":"CONFLICT"`, 1),
		"another name":                 strings.Replace(startFromCreated, `"name":"c1"`, `"name":"c2"`, 1),
		"no name":                      strings.Replace(startFromCreated, `"name":"c1",`, ``, 1),
		"no id":                        strings.Replace(startFromCreated, `"id":"`+idClone+`",`, ``, 1),
		"an empty id":                  strings.Replace(startFromCreated, `"id":"`+idClone+`"`, `"id":""`, 1),
		"no state":                     strings.Replace(startFromCreated, `"state":"detached",`, ``, 1),
		"an empty state":               strings.Replace(startFromCreated, `"state":"detached"`, `"state":""`, 1),
		"no generation":                strings.Replace(startFromCreated, `"gen":1,`, ``, 1),
		"no size":                      strings.Replace(startFromCreated, `"size_bytes":1073741824,`, ``, 1),
		"no block size":                strings.Replace(startFromCreated, `"block_size":4096,`, ``, 1),
		"no image id (a plain create)": strings.Replace(startFromCreated, `,"image_id":"`+idImage+`"`, ``, 1),
		"an empty image id":            strings.Replace(startFromCreated, `"image_id":"`+idImage+`"`, `"image_id":""`, 1),
		"a string where a number is":   strings.Replace(startFromCreated, `"gen":1`, `"gen":"1"`, 1),
		"not an answer":                `CONFLICT: named volume "c1" exists with another birth`,
		"an empty answer":              ``,
		"two answers":                  startFromCreated + startFromCreated,
		"the answer and one more byte": startFromCreated + "]",
	}, func(a []byte) (Birth, error) { return BirthFromStartFrom(a, "c1") })
	if b, err := BirthFromStartFrom([]byte(startFromCreated), ""); !errors.Is(err, ErrNotRead) || b != (Birth{}) {
		t.Fatalf("no name asked for: want a refusal; got %+v, %v", b, err)
	}
}

func TestPublishedFromShow(t *testing.T) {
	img, err := PublishedFromShow([]byte(showPublished), "img")
	if want := (Image{ID: idImage, Root: rootR}); err != nil || img != want {
		t.Fatalf("a published record's answer: %+v, %v; want %+v", img, err, want)
	}
	refusals(t, showPublished, map[string]string{
		"a detached record (not published yet)": strings.Replace(showPublished, `"state":"published"`, `"state":"detached"`, 1),
		"a live record":                         strings.Replace(showPublished, `"state":"published"`, `"state":"live"`, 1),
		"no state":                              strings.Replace(showPublished, `"state":"published",`, ``, 1),
		"another name":                          strings.Replace(showPublished, `"name":"img"`, `"name":"img2"`, 1),
		"no name":                               strings.Replace(showPublished, `"name":"img",`, ``, 1),
		"no id":                                 strings.Replace(showPublished, `"id":"`+idImage+`",`, ``, 1),
		"an empty id":                           strings.Replace(showPublished, `"id":"`+idImage+`"`, `"id":""`, 1),
		"no root":                               strings.Replace(showPublished, `"root":"`+rootR+`",`, ``, 1),
		"an empty root":                         strings.Replace(showPublished, `"root":"`+rootR+`"`, `"root":""`, 1),
		"another outcome":                       strings.Replace(showPublished, `"outcome":"SHOWN"`, `"outcome":"REFUSED"`, 1),
		"no outcome":                            strings.Replace(showPublished, `"outcome":"SHOWN",`, ``, 1),
		"not an answer":                         `the store cannot be reached`,
		"an empty answer":                       ``,
		"two answers":                           showPublished + showPublished,
		"the answer and one more byte":          showPublished + "]",
	}, func(a []byte) (Image, error) { return PublishedFromShow(a, "img") })
	if img, err := PublishedFromShow([]byte(showPublished), ""); !errors.Is(err, ErrNotRead) || img != (Image{}) {
		t.Fatalf("no name asked for: want a refusal; got %+v, %v", img, err)
	}
}

func TestLiveRecordOf(t *testing.T) {
	r, err := LiveRecordOf([]byte(showCloneLive), "c1")
	want := Record{ID: idClone, Gen: 2, History: 0, Holder: "s1/r1", Copy: "3df8a5ef544dd2c951e4bf575ee53b4c", Position: 520, Root: rootClone}
	if err != nil || r != want {
		t.Fatalf("the clone's live record: %+v, %v; want %+v", r, err, want)
	}
	refusals(t, showCloneLive, map[string]string{
		"another name":                 strings.Replace(showCloneLive, `"name":"c1"`, `"name":"n1"`, 1),
		"no name":                      strings.Replace(showCloneLive, `"name":"c1",`, ``, 1),
		"a detached record":            strings.Replace(showCloneLive, `"state":"live"`, `"state":"detached"`, 1),
		"no generation":                strings.Replace(showCloneLive, `"gen":2,`, ``, 1),
		"an empty id":                  strings.Replace(showCloneLive, `"id":"`+idClone+`"`, `"id":""`, 1),
		"not an answer":                `the store cannot be reached`,
		"the answer and one more byte": showCloneLive + "]",
	}, func(a []byte) (Record, error) { return LiveRecordOf(a, "c1") })
	if r, err := LiveRecordOf([]byte(showCloneLive), ""); !errors.Is(err, ErrNotRead) || r != (Record{}) {
		t.Fatalf("no name asked for: want a refusal; got %+v, %v", r, err)
	}
}

// The sources of a clone whose every term holds, and the label they fit.
func cloneSources() (Label, CloneSources) {
	l := Label{ImageSHA256: "img-a", ID: idImage, Gen: 7, History: 0, Root: rootR, Holder: "s1/r1", Copy: "copy-1", Position: 520,
		SizeBytes: 1 << 30, BlockSize: 4096}
	s := CloneSources{CloneName: "c1", ImageName: "img",
		StartFromAnswer: []byte(startFromCreated), ImageShow: []byte(showPublished), CloneShow: []byte(showCloneLive), CloneStatus: []byte(statusClone),
		ImageHashed: true, ImageSHA256: "img-a", HostListed: true, ConnectionNew: true, OldConnectionAlive: false}
	return l, s
}

// THE READERS FEED THE CLONE's DECISION: from raw answers alone, every term
// holds; and a source that cannot be read makes false exactly the terms that
// read it, with one refusal named for it and no field of it filled.
func TestTheReadersFeedTheCloneDecision(t *testing.T) {
	l, s := cloneSources()
	o, errs := ObserveClone(s)
	if len(errs) != 0 {
		t.Fatalf("every source is whole; refusals: %v", errs)
	}
	want := CloneObserved{
		ImageRead: true, BirthRead: true, SourceRead: true, RecordRead: true, StatusRead: true, HostRead: true,
		ImageSHA256: "img-a",
		Created:     true, BirthDetached: true, BirthID: idClone, BirthGen: 1, BirthImageID: idImage, SizeBytes: 1 << 30, BlockSize: 4096,
		SourceID: idImage, SourcePublished: true, SourceRoot: rootR,
		ID: idClone, Gen: 2, Live: true,
		Attached: true, Fenced: false, FrontierKnown: true, HeadPosition: 520, RemotePosition: 520,
		ConnectionNew: true, OldConnectionAlive: false,
	}
	if o != want {
		t.Fatalf("the observation read from the sources:\n got %+v\nwant %+v", o, want)
	}
	if d := DecideClone(&l, o); !d.Resume {
		t.Fatalf("every source whole and fitting the label: want RESUME; got:\n%s", d)
	}

	cases := []struct {
		name  string
		edit  func(s *CloneSources)
		false []Term
	}{
		{"the start-from's answer is cut short", func(s *CloneSources) { s.StartFromAnswer = s.StartFromAnswer[:40] }, []Term{TermNewID, TermBirth, TermGeometry, TermFirstOpening}},
		{"every answer is of another name than the one asked", func(s *CloneSources) { s.CloneName = "c2" }, []Term{TermNewID, TermBirth, TermGeometry, TermFirstOpening, TermAttached, TermPosition}},
		{"the image's show is missing", func(s *CloneSources) { s.ImageShow = nil }, []Term{TermBirth}},
		{"the image's show is of a record not published", func(s *CloneSources) {
			s.ImageShow = []byte(strings.Replace(showPublished, `"state":"published"`, `"state":"detached"`, 1))
		}, []Term{TermBirth}},
		{"the clone's show is missing", func(s *CloneSources) { s.CloneShow = nil }, []Term{TermNewID, TermFirstOpening}},
		{"the clone's status is of another volume", func(s *CloneSources) {
			s.CloneStatus = []byte(strings.ReplaceAll(statusClone, `"VolumeID":"c1"`, `"VolumeID":"n1"`))
		}, []Term{TermAttached, TermPosition}},
		{"the image files were not hashed", func(s *CloneSources) { s.ImageHashed = false }, []Term{TermImage}},
		{"the host's devices were not listed", func(s *CloneSources) { s.HostListed = false }, []Term{TermConnection}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			l, s := cloneSources()
			c.edit(&s)
			o, errs := ObserveClone(s)
			d := DecideClone(&l, o)
			if got := d.False(); !reflect.DeepEqual(got, c.false) {
				t.Fatalf("false terms %v; want exactly %v (refusals: %v):\n%s", got, c.false, errs, d)
			}
			if len(errs) == 0 {
				t.Fatalf("a source was not read and no refusal names it:\n%s", d)
			}
			for _, err := range errs {
				if !errors.Is(err, ErrNotRead) {
					t.Fatalf("a refusal of another class: %v", err)
				}
			}
		})
	}

	// A source that was not read fills NO field: its values stay zero, whatever
	// the raw bytes held, so that nothing can be compared with a half-read value.
	_, s = cloneSources()
	s.StartFromAnswer = []byte(strings.Replace(startFromCreated, `"gen":1,`, ``, 1)) // whole but for its generation
	o, _ = ObserveClone(s)
	if o.BirthRead || o.Created || o.BirthDetached || o.BirthID != "" || o.BirthImageID != "" || o.SizeBytes != 0 || o.BlockSize != 0 {
		t.Fatalf("the start-from's answer has no generation and is not read; its other fields were filled: %+v", o)
	}
	// The harness's own observations are passed on only with their flag.
	_, s = cloneSources()
	s.ImageHashed, s.HostListed = false, false
	o, _ = ObserveClone(s)
	if o.ImageSHA256 != "" || o.ConnectionNew || o.OldConnectionAlive {
		t.Fatalf("observations that were not made were passed on: %+v", o)
	}
}
