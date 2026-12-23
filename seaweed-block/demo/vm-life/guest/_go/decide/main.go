// decide (repeat): reads one JSON request on stdin and answers with JSON on stdout. Every input that comes from the
// product is passed RAW (the show answer line, the status body, the start-from answer line, the claiming process's
// log) and is decoded HERE by the package's own readers (vmpair's readers.go) or, for the two answers the
// package has no reader for (a published record's show, the start-from's answer), by strict decoders below that
// refuse a missing field. A Read flag is set only when its reader returned no error.
//
//	op "label": {show, sealed, image_read, image_sha, size_bytes, block_size} -> {label} or {error}
//	op "pair":  {label, way B|C, claim_log, sealed_gen, holder, image_read, image_sha, show, status, name,
//	             host_read, conn_new, old_alive} -> the decision of vmpair.Decide, with every reader's error
//	op "clone": {label, birth, source_show, image_read, image_sha, show, status, name, host_read, conn_new,
//	             old_alive} -> the decision of vmpair.DecideClone, with every reader's error
package main

import (
	"encoding/json"
	"fmt"
	"os"

	"lab.local/decide/vmpair"
)

type req struct {
	Op         string        `json:"op"`
	Label      *vmpair.Label `json:"label"`
	Way        string        `json:"way"`
	ClaimLog   string        `json:"claim_log"`
	SealedGen  uint64        `json:"sealed_gen"`
	Holder     string        `json:"holder"`
	Sealed     bool          `json:"sealed"`
	ImageRead  bool          `json:"image_read"`
	ImageSHA   string        `json:"image_sha"`
	SizeBytes  uint64        `json:"size_bytes"`
	BlockSize  uint32        `json:"block_size"`
	Show       string        `json:"show"`
	Status     string        `json:"status"`
	Name       string        `json:"name"`
	Birth      string        `json:"birth"`
	SourceShow string        `json:"source_show"`
	HostRead   bool          `json:"host_read"`
	ConnNew    bool          `json:"conn_new"`
	OldAlive   bool          `json:"old_alive"`
}

func out(v map[string]any) {
	b, _ := json.Marshal(v)
	fmt.Println(string(b))
}

func errs(m map[string]error) map[string]string {
	r := map[string]string{}
	for k, e := range m {
		if e != nil {
			r[k] = e.Error()
		}
	}
	return r
}

// published decodes a published record's show answer: outcome SHOWN, state published, id and root present.
func published(answer string) (id, root string, pub bool, err error) {
	var a struct {
		Outcome, ID, State, Root *string
	}
	if e := json.Unmarshal([]byte(answer), &a); e != nil {
		return "", "", false, fmt.Errorf("published show does not decode: %v", e)
	}
	if a.Outcome == nil || *a.Outcome != "SHOWN" || a.ID == nil || *a.ID == "" || a.Root == nil || *a.Root == "" || a.State == nil {
		return "", "", false, fmt.Errorf("published show lacks outcome SHOWN, id, root or state")
	}
	return *a.ID, *a.Root, *a.State == "published", nil
}

type birth struct {
	Outcome   *string `json:"outcome"`
	ID        *string `json:"id"`
	State     *string `json:"state"`
	Gen       *uint64 `json:"gen"`
	ImageID   *string `json:"image_id"`
	SizeBytes *uint64 `json:"size_bytes"`
	BlockSize *uint32 `json:"block_size"`
}

func main() {
	var r req
	if err := json.NewDecoder(os.Stdin).Decode(&r); err != nil {
		out(map[string]any{"resume": false, "error": "unreadable request: " + err.Error()})
		os.Exit(2)
	}
	switch r.Op {
	case "label":
		var rec vmpair.Record
		var err error
		if r.Sealed {
			rec, err = vmpair.SealedRecordFromShow([]byte(r.Show))
		} else {
			rec, err = vmpair.RecordFromShow([]byte(r.Show))
		}
		if err == nil && (!r.ImageRead || r.ImageSHA == "") {
			err = fmt.Errorf("the image was not hashed")
		}
		if err != nil {
			out(map[string]any{"label": nil, "error": err.Error()})
			return
		}
		l := vmpair.Label{ImageSHA256: r.ImageSHA, ID: rec.ID, Gen: rec.Gen, History: rec.History, Root: rec.Root, Holder: rec.Holder,
			Copy: rec.Copy, Position: rec.Position, SizeBytes: r.SizeBytes, BlockSize: r.BlockSize}
		out(map[string]any{"label": l})
	case "pair":
		e := map[string]error{}
		o := vmpair.Observed{ImageRead: r.ImageRead && r.ImageSHA != "", ImageSHA256: r.ImageSHA, HostRead: r.HostRead,
			ConnectionNew: r.ConnNew, OldConnectionAlive: r.OldAlive}
		rec, err := vmpair.RecordFromShow([]byte(r.Show))
		e["record"] = err
		if err == nil {
			o.RecordRead = true
			o.ID, o.Gen, o.History, o.Root, o.Holder, o.Copy = rec.ID, rec.Gen, rec.History, rec.Root, rec.Holder, rec.Copy
		}
		st, err := vmpair.StatusOf([]byte(r.Status), r.Name)
		e["status"] = err
		if err == nil {
			o.StatusRead = true
			o.Attached, o.Fenced, o.FrontierKnown, o.HeadPosition, o.RemotePosition = st.Attached, st.Fenced, st.FrontierKnown, st.HeadPosition, st.RemotePosition
		}
		var want vmpair.Expected
		if r.Label != nil {
			if r.Way == "C" {
				cp, err := vmpair.ClaimFromLog(r.ClaimLog, r.Label.ID, r.SealedGen, r.Holder)
				e["claim"] = err
				want = vmpair.Claimed(r.Holder, cp) // an unread claim leaves the copy empty: the term refuses
			} else {
				want = vmpair.InPlace(*r.Label)
			}
		}
		d := vmpair.Decide(r.Label, want, o)
		out(map[string]any{"resume": d.Resume, "no_label": d.NoLabel, "false": d.False(), "lines": d.Lines, "reader_errors": errs(e),
			"want": map[string]string{"holder": want.Holder, "copy": want.Copy}})
	case "clone":
		e := map[string]error{}
		o := vmpair.CloneObserved{ImageRead: r.ImageRead && r.ImageSHA != "", ImageSHA256: r.ImageSHA, HostRead: r.HostRead,
			ConnectionNew: r.ConnNew, OldConnectionAlive: r.OldAlive}
		var b birth
		err := json.Unmarshal([]byte(r.Birth), &b)
		if err == nil && (b.Outcome == nil || b.ID == nil || *b.ID == "" || b.State == nil || b.Gen == nil || b.ImageID == nil || b.SizeBytes == nil || b.BlockSize == nil) {
			err = fmt.Errorf("the start-from answer lacks a field")
		}
		e["birth"] = err
		if err == nil {
			o.BirthRead = true
			o.Created, o.BirthDetached, o.BirthID, o.BirthGen, o.BirthImageID = *b.Outcome == "CREATED", *b.State == "detached", *b.ID, *b.Gen, *b.ImageID
			o.SizeBytes, o.BlockSize = *b.SizeBytes, *b.BlockSize
		}
		sid, sroot, pub, err := published(r.SourceShow)
		e["source"] = err
		if err == nil {
			o.SourceRead, o.SourceID, o.SourceRoot, o.SourcePublished = true, sid, sroot, pub
		}
		rec, err := vmpair.RecordFromShow([]byte(r.Show)) // a live record only: Live is the reader's success
		e["record"] = err
		if err == nil {
			o.RecordRead, o.ID, o.Gen, o.Live = true, rec.ID, rec.Gen, true
		}
		st, err := vmpair.StatusOf([]byte(r.Status), r.Name)
		e["status"] = err
		if err == nil {
			o.StatusRead = true
			o.Attached, o.Fenced, o.FrontierKnown, o.HeadPosition, o.RemotePosition = st.Attached, st.Fenced, st.FrontierKnown, st.HeadPosition, st.RemotePosition
		}
		d := vmpair.DecideClone(r.Label, o)
		out(map[string]any{"resume": d.Resume, "no_label": d.NoLabel, "false": d.False(), "lines": d.Lines, "reader_errors": errs(e)})
	default:
		out(map[string]any{"resume": false, "error": "unknown op " + r.Op})
		os.Exit(2)
	}
}
