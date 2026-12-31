package node

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io/fs"
	"net/http"
	"net/url"
	"os/exec"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/chunkstore/layout"
	rpcanswer "github.com/seaweedfs/seaweed-block/core/rpc/answer"
)

// A run of a volume is a unit of systemd that is no file and has the wish's number
// in its name. systemd never starts it again: this program is the only starter.

const (
	unitPrefix = "sw-block-vol-"

	toolLimit  = time.Minute     // of one call of a tool of systemd
	probeLimit = 2 * time.Second // of a question to a volume's process on this host
)

// The boot alone makes these: the guards of the volumes, which their processes
// write, and the notes of this program.
var guardPlace = "/run/sw-block/guard"

// lockPlace has a lock for each volume, by its name (core/frontend/durable).
var lockPlace = "/run/sw-block/locks"

var notePlace = runDir + "/host"

func unitName(id string, n uint64) string {
	return fmt.Sprintf("%s%s-%d.service", unitPrefix, id, n)
}

// tool runs one of systemd's programs, found by the PATH.
func tool(ctx context.Context, name string, args ...string) (string, error) {
	c := exec.CommandContext(ctx, name, args...)
	var out, errOut bytes.Buffer
	c.Stdout, c.Stderr = &out, &errOut
	c.WaitDelay = time.Second
	if err := c.Run(); err != nil {
		return "", fmt.Errorf("%s: %w: %s", name, err, strings.TrimSpace(errOut.String()))
	}
	return out.String(), nil
}

// aUnit is a unit that is there: its process runs, comes or goes.
type aUnit struct {
	name, invocation string
	began            time.Duration // when its start began, as uptime tells it
}

// unitsOf lists the units of a volume, "": of all.
func unitsOf(ctx context.Context, id string) ([]aUnit, error) {
	ctx, cancel := context.WithTimeout(ctx, toolLimit)
	defer cancel()
	pattern := unitPrefix + "*"
	if id != "" {
		pattern = unitPrefix + id + "-*"
	}
	out, err := tool(ctx, "systemctl", "show", "-p", "Id,ActiveState,MainPID,InvocationID,InactiveExitTimestampMonotonic", pattern)
	if err != nil {
		return nil, err
	}
	return parseUnits(out), nil
}

func parseUnits(out string) (units []aUnit) {
	for _, block := range strings.Split(out, "\n\n") {
		facts := map[string]string{}
		for line := range strings.Lines(block) {
			k, v, _ := strings.Cut(strings.TrimSpace(line), "=")
			facts[k] = v
		}
		ended := facts["ActiveState"] == "inactive" || facts["ActiveState"] == "failed"
		if strings.HasPrefix(facts["Id"], unitPrefix) && (!ended || facts["MainPID"] != "0") {
			began, _ := strconv.ParseInt(facts["InactiveExitTimestampMonotonic"], 10, 64)
			units = append(units, aUnit{facts["Id"], facts["InvocationID"], time.Duration(began) * time.Microsecond})
		}
	}
	return units
}

// find is the unit with this name, if it is there.
func find(units []aUnit, name string) (aUnit, bool) {
	i := slices.IndexFunc(units, func(u aUnit) bool { return u.name == name })
	if i < 0 {
		return aUnit{}, false
	}
	return units[i], true
}

// stopAllBut stops every unit of the volume but keep, and returns those that it
// stopped. true: none is left, so their processes have ended.
func stopAllBut(ctx context.Context, id, keep string) (stopped []aUnit, gone bool, err error) {
	units, err := unitsOf(ctx, id)
	if err != nil {
		return nil, false, err
	}
	for _, u := range units {
		if u.name == keep {
			continue
		}
		stopped = append(stopped, u)
		if _, err := tool(ctx, "systemctl", "stop", u.name); err != nil {
			return stopped, false, err
		}
	}
	if len(stopped) > 0 {
		if units, err = unitsOf(ctx, id); err != nil {
			return stopped, false, err
		}
	}
	return stopped, !slices.ContainsFunc(units, func(u aUnit) bool { return u.name != keep }), nil
}

// startUnit starts the volume's process for one number. at are the arguments
// with its place in the record, only for the work of a call; without them the
// process only restarts.
func (n *Node) startUnit(ctx context.Context, id string, number uint64, disk diskFile, at []string) error {
	ctx, cancel := context.WithTimeout(ctx, toolLimit)
	defer cancel()
	args := []string{"--unit=" + unitName(id, number), "--quiet", "--collect"}
	for _, p := range []string{"Description=Seaweed Block volume " + id, "Type=exec", "User=" + n.setup.User,
		"RequiresMountsFor=" + disk.Path, "After=network-online.target",
		"MemoryMax=2G", "OOMScoreAdjust=-900", "KillSignal=SIGTERM", "TimeoutStopSec=30s",
		"NoNewPrivileges=true", "ProtectSystem=strict", "ProtectHome=true", "PrivateTmp=true", "PrivateDevices=true",
		"ProtectKernelTunables=true", "ProtectKernelModules=true", "ProtectControlGroups=true", "RestrictSUIDSGID=true",
		"ReadWritePaths=" + strings.Join([]string{lockPlace, guardPlace, holdPlace, disk.Path}, " ")} {
		args = append(args, "-p", p)
	}
	args = append(args, n.setup.Blockvolume, "--wish", disk.Path+"/"+wishDir+"/"+id+".json", "--wish-number", fmt.Sprint(number),
		"--disk-root", disk.Path, "--disk-permit", permitDir+"/"+disk.ID+","+disk.Number)
	_, err := tool(ctx, "systemd-run", append(args, at...)...)
	return err
}

// serves asks the volume's own process whether it serves. The NVMe port alone
// would not do: another program may have it.
func serves(ctx context.Context, w wish) bool {
	s, err := askStatus(ctx, w)
	return err == nil && s.FrontendPrimaryReady
}

// procStatus is what this program reads of a volume's /status.
type procStatus struct {
	FrontendPrimaryReady bool
	Unsaved              *unsavedSample `json:"unsaved"`
}

func askStatus(ctx context.Context, w wish) (s procStatus, err error) {
	ctx, cancel := context.WithTimeout(ctx, probeLimit)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+w.arg("--status-addr")+"/status?volume="+url.QueryEscape(w.arg("--named-volume")), nil)
	if err != nil {
		return s, err
	}
	resp, err := rpcanswer.DoHTTP(&http.Client{Transport: &http.Transport{DisableKeepAlives: true}}, req, rpcanswer.Unsent)
	if err != nil {
		return s, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return s, fmt.Errorf("the volume's process answers %s", resp.Status)
	}
	return s, json.NewDecoder(resp.Body).Decode(&s)
}

// exitRecord is what the volume's last process wrote at its end.
type exitRecord struct {
	Code      int
	Reason    string
	Detail    string
	DecidedAt time.Time `json:"decided_at"`
	Facts     struct {
		Cause  string `json:"cause"`
		Number uint64 `json:"wish_number"`
		Boot   string `json:"boot_id"`

		Invocation string `json:"invocation_id"`
	}
}

// readExit is the bytes of the record too: they tell a new one from the last.
func (d *openDisk) readExit(volume string) (*exitRecord, []byte) {
	name := volumeDir + "/" + exitFile(volume)
	if st, err := d.root.Lstat(name); err != nil || !st.Mode().IsRegular() || st.Size() > maxFile {
		return nil, nil // the volumes' user may write here: no pipe is opened
	}
	b, err := fs.ReadFile(d.root.FS(), name)
	r := new(exitRecord)
	if err != nil || json.Unmarshal(b, r) != nil {
		return nil, nil
	}
	return r, b
}

// What a stop says of the store. There is no "no": a last save that failed does not
// prove that anything is missing, an earlier one can have had it all.
const (
	saidYes      = "yes"
	saidNotKnown = "not known"
)

// savedBy is what a stop can say of the store after it ended these runs of the
// volume, and why. A record counts only if it is the one of the run that was ended:
// a process that is killed writes none, and the one before it is still there.
func savedBy(ended []aUnit, id, boot string, guard bool, read func() *exitRecord) (covered, why string) {
	notKnown := "Whether the store has all of its writes is not known"
	switch {
	case len(ended) == 0:
		return saidNotKnown, notKnown + ": no process was there to be ended"
	case len(ended) > 1 || ended[0].invocation == "":
		return saidNotKnown, notKnown + ": it is not certain which process wrote last"
	case guard:
		return saidNotKnown, notKnown + ": its process did not close its local store"
	}
	r, u := read(), ended[0]
	if r == nil || r.Facts.Invocation != u.invocation || r.Facts.Boot != boot || unitName(id, r.Facts.Number) != u.name {
		return saidNotKnown, notKnown + ": there is no record of the end of its process, or the disk does not give it"
	}
	if r.Reason == "stop_covered" || r.Reason == "named_detached" {
		return saidYes, "Its process saved everything in the store before it ended"
	}
	return saidNotKnown, notKnown + ": its process ended with " + r.Reason
}

// lastExit reads the record of the volume's last exit for a stop, and gives up
// after recordLimit: the disk may answer nothing any more. One read at a time
// hangs there; while it does, there is no record at once.
func (v *volume) lastExit(ctx context.Context, read func() *exitRecord) *exitRecord {
	if !v.reading.CompareAndSwap(false, true) {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, recordLimit)
	defer cancel()
	c := make(chan *exitRecord, 1)
	go func() {
		r := read()
		v.reading.Store(false)
		c <- r
	}()
	select {
	case r := <-c:
		return r
	case <-ctx.Done():
		return nil
	}
}

// verdict is what the end of a run means for this boot.
type verdict struct {
	retry  bool // the loop starts it again
	never  bool // no run of this number has ended in this boot
	reason string
	detail string
}

// judge is the table of the exits. guard: a process of this volume did not close
// its store since the boot.
func judge(r *exitRecord, number uint64, boot string, guard bool) verdict {
	if guard {
		return verdict{reason: "unclean_end", detail: "since the server was booted a process of this volume did not close its local store, or a release-hold did not come to its end; it stays closed here until the server is rebooted"}
	}
	if r == nil || r.Facts.Number != number || r.Facts.Boot != boot {
		return verdict{retry: true, never: true}
	}
	v := verdict{reason: r.Reason, detail: r.Detail}
	text := r.Detail + " " + r.Facts.Cause
	listen := strings.HasSuffix(r.Reason, "_start_failed") // the text of others can hold the volume's name
	switch {
	case r.Code == 75, listen && strings.Contains(text, "cannot assign requested address"): // a network may come up after the volumes
		v.retry = true
	case r.Code == 0:
		v.reason, v.detail = "ended_unasked", "its process was told to end, and not by this program; a new start call starts it"
	case r.Reason == "named_open_refused" && strings.Contains(text, layout.NeedsStartCall):
		v.reason = "needs_new_start_call"
	case r.Reason == "named_open_refused" && strings.Contains(text, layout.NoLocalCopy):
		v.reason = "no_copy_here"
	case r.Code == 78 && strings.Contains(text, layout.NotAtRestore):
		v.reason = "not_at_restore"
		v.detail += ". The record did not match this call, and this call is not tried again; an earlier restore can still land. The wish here still says run, and another server may hold the volume: send stop here, or read the record and that the old server is off again and make a new plan"
	case r.Reason == "opening_refused" && strings.Contains(text, layout.NoMoreClaims):
		v.reason = "old_copy_here"
		v.detail += ". Another server, or another disk without a copy, can take the volume; this version cannot take the old copy away"
	case listen && strings.Contains(text, "address already in use"):
		v.reason = "port_taken"
	}
	return v
}
