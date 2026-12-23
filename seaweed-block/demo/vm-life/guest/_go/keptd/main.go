// keptd: ONE long-lived process per attempt that holds the issued label IN MEMORY, so both decisions use
// THE SAME ISSUED LABEL (the first rule of the kept decision): it is never printed back in, never rebuilt. One JSON request per line on stdin,
// one JSON answer per line on stdout. Every product output is passed RAW and decoded here; a field that is missing
// is not a zero (the Read flags are set only when a decode succeeded).
//
//	op "serving": {status, log, name, pid, start}  BEFORE THE FREEZE: the serving process. ProcessID from the
//	              status; the opening from the process's OWN log: exactly one acknowledged record write with
//	              head_write in claim|start-restart|restore for a non-probe volume. Kept in memory.
//	op "label":   {show, status, name, image_read, image_sha, proc_read, pid, start}  MakeKeptLabel(serving, at);
//	              an issued label is kept in memory. The answer prints the issuance and a COPY of the values.
//	op "decide":  {show, status, name, image_read, image_sha, proc_read, pid, start, host_read, conn_new, old_alive}
//	              DecideKept(the kept label, observed).
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"os"
	"regexp"

	"lab.local/decide/vmpair"
)

type req struct {
	Op        string `json:"op"`
	Status    string `json:"status"`
	Log       string `json:"log"`
	Show      string `json:"show"`
	Name      string `json:"name"`
	PID       int    `json:"pid"`
	Start     uint64 `json:"start"`
	ProcRead  bool   `json:"proc_read"`
	ImageRead bool   `json:"image_read"`
	ImageSHA  string `json:"image_sha"`
	HostRead  bool   `json:"host_read"`
	ConnNew   bool   `json:"conn_new"`
	OldAlive  bool   `json:"old_alive"`
}

// processID: the durable status's top-level ProcessID of the requested volume, present and not empty.
func processID(status, name string) (string, error) {
	var a struct {
		ProcessID *string `json:"ProcessID"`
		VolumeID  *string `json:"VolumeID"`
	}
	if err := json.Unmarshal([]byte(status), &a); err != nil {
		return "", fmt.Errorf("status does not decode: %v", err)
	}
	if a.VolumeID == nil || *a.VolumeID != name {
		return "", fmt.Errorf("status is not of %q", name)
	}
	if a.ProcessID == nil || *a.ProcessID == "" {
		return "", fmt.Errorf("status has no ProcessID")
	}
	return *a.ProcessID, nil
}

// record: the show answer, live or detached (Live is the state read), plus the epoch the package's Record lacks.
type rec struct {
	vmpair.Record
	Live  bool
	Epoch uint64
}

func record(show string) (rec, error) {
	var e struct {
		Epoch *uint64 `json:"epoch"`
	}
	if err := json.Unmarshal([]byte(show), &e); err != nil || e.Epoch == nil {
		return rec{}, fmt.Errorf("the show's answer has no epoch or does not decode")
	}
	r, err := vmpair.RecordFromShow([]byte(show))
	if err == nil {
		return rec{r, true, *e.Epoch}, nil
	}
	r, err2 := vmpair.SealedRecordFromShow([]byte(show))
	if err2 == nil {
		return rec{r, false, *e.Epoch}, nil
	}
	return rec{}, fmt.Errorf("%v; %v", err, err2)
}

var opening = regexp.MustCompile(`layout: HEAD write level=INFO volume="([^"]*)" volume_id=(\S+) gen=\d+->\d+ head_write=(claim|start-restart|restore) session="[^"]*" epoch=(\d+) holder="([^"]*)" claim="([^"]*)" `)

func out(v any) { b, _ := json.Marshal(v); fmt.Println(string(b)) }

func main() {
	var serving *vmpair.Serving
	var label *vmpair.KeptLabel
	sc := bufio.NewScanner(os.Stdin)
	sc.Buffer(make([]byte, 64<<20), 64<<20)
	for sc.Scan() {
		var r req
		if err := json.Unmarshal(sc.Bytes(), &r); err != nil {
			out(map[string]any{"error": "unreadable request: " + err.Error()})
			continue
		}
		switch r.Op {
		case "serving":
			if serving != nil {
				out(map[string]any{"error": "serving already recorded: never twice"})
				continue
			}
			pid, err := processID(r.Status, r.Name)
			if err != nil {
				out(map[string]any{"error": err.Error()})
				continue
			}
			var lines []string
			var s vmpair.Serving
			for _, m := range opening.FindAllStringSubmatch(r.Log, -1) {
				if m[1] != m[2] { // the startup probe writes under another name
					continue
				}
				var ep uint64
				fmt.Sscan(m[4], &ep)
				s = vmpair.Serving{ID: m[2], Epoch: ep, Holder: m[5], Copy: m[6]}
				lines = append(lines, m[0])
			}
			if len(lines) != 1 || r.PID <= 0 || r.Start == 0 {
				out(map[string]any{"error": fmt.Sprintf("want exactly one opening line and a pid and start time; lines %d pid %d start %d", len(lines), r.PID, r.Start), "lines": lines})
				continue
			}
			s.ProcessID, s.OSPID, s.StartTime = pid, r.PID, r.Start
			serving = &s
			out(map[string]any{"serving": s, "opening_line": lines[0]})
		case "label":
			if serving == nil || label != nil {
				out(map[string]any{"error": "no serving process recorded, or a label was already issued: never a second label"})
				continue
			}
			at := vmpair.LabelSample{ImageRead: r.ImageRead && r.ImageSHA != "", ImageSHA256: r.ImageSHA, ProcessRead: r.ProcRead, OSPID: r.PID, StartTime: r.Start}
			e := map[string]string{}
			if pid, err := processID(r.Status, r.Name); err != nil {
				e["process_id"] = err.Error()
			} else if st, err := vmpair.StatusOf([]byte(r.Status), r.Name); err != nil {
				e["status"] = err.Error()
			} else {
				at.StatusRead, at.ProcessID, at.HeadPosition = true, pid, st.HeadPosition
			}
			if rc, err := record(r.Show); err != nil {
				e["record"] = err.Error()
			} else {
				at.RecordRead, at.Live, at.ID, at.Epoch, at.History, at.Holder, at.Copy = true, rc.Live, rc.ID, rc.Epoch, rc.History, rc.Holder, rc.Copy
			}
			iss := vmpair.MakeKeptLabel(*serving, at)
			label = iss.Label
			out(map[string]any{"label_written": iss.Label != nil, "false": iss.False(), "printed": iss.String(), "values": iss.Label.Values(), "reader_errors": e})
		case "decide":
			o := vmpair.KeptObserved{ImageRead: r.ImageRead && r.ImageSHA != "", ImageSHA256: r.ImageSHA, ProcessRead: r.ProcRead, OSPID: r.PID, StartTime: r.Start,
				HostRead: r.HostRead, ConnectionNew: r.ConnNew, OldConnectionAlive: r.OldAlive}
			e := map[string]string{}
			if pid, err := processID(r.Status, r.Name); err != nil {
				e["process_id"] = err.Error()
			} else if st, err := vmpair.StatusOf([]byte(r.Status), r.Name); err != nil {
				e["status"] = err.Error()
			} else {
				o.StatusRead, o.ProcessID = true, pid
				o.Attached, o.Fenced, o.FrontierKnown, o.HeadPosition = st.Attached, st.Fenced, st.FrontierKnown, st.HeadPosition
			}
			if rc, err := record(r.Show); err != nil {
				e["record"] = err.Error()
			} else {
				o.RecordRead, o.Live, o.ID, o.Epoch, o.History, o.Holder, o.Copy = true, rc.Live, rc.ID, rc.Epoch, rc.History, rc.Holder, rc.Copy
			}
			d := vmpair.DecideKept(label, o)
			out(map[string]any{"resume": d.Resume, "no_label": d.NoLabel, "false": d.False(), "printed": d.String(), "reader_errors": e})
		default:
			out(map[string]any{"error": "unknown op " + r.Op})
		}
	}
}
