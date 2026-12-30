// Package node is `sw-block host`: one program per server that starts and stops
// the server's named volumes. What is wanted of a volume is its wish, a file with
// a number on the volume's disk. A call names the number that its sender has seen
// and makes the next one; the volume's process is started for that number and
// reads the wish itself. By itself the program only restarts what is wanted: it
// never claims, restores or makes a copy.
//
// No lock is held over the server while a disk or systemd is asked. A volume has
// its turn, a disk has a goroutine of its own, and Node.mu is for memory: a disk
// that hangs holds up its own volumes, and new volumes, which need all ports.
package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"log"
	"net"
	"net/http"
	"os"
	"os/user"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	SetupFile = "/etc/sw-block/host.json"
	runDir    = "/run/sw-block"
	door      = runDir + "/host.sock"

	// doorWaits: the door opens when the first look at everything is over and what
	// it found to do is done, but a disk or a store that hangs keeps nobody out.
	doorWaits = 10 * time.Second
	// firstWaits: before the first start every disk is read, for a volume may have
	// a wish on two of them; one that hangs does not keep the others down.
	firstWaits = 5 * time.Second
)

// Setup is /etc/sw-block/host.json.
type Setup struct {
	Format      int    `json:"format"`
	Server      string `json:"server"`      // this server's name; only shown
	User        string `json:"user"`        // of the volumes' processes
	Blockvolume string `json:"blockvolume"` // the program of a volume
	Filer       string `json:"chunk_filer"`
	ChunkPath   string `json:"chunk_path"`
	Listen      string `json:"listen"` // the IP address at which hosts find the volumes
	Ports       [2]int `json:"ports"`  // first and last

	// Reserve is the room of a data disk that no new volume may take; without it
	// 5 GiB and 3 percent of the disk.
	Reserve *uint64 `json:"reserve_bytes,omitempty"`
}

type Node struct {
	setup    Setup
	boot     string
	uid, gid int
	work     atomic.Int64 // pieces of the loop's work under way

	places   sync.Mutex      // starting, and the decision that one of startsMax places is free
	starting map[string]bool // the volumes that the loop starts now, for startLimit at most

	taking sync.Mutex // held by the one call that takes a disk

	mu      sync.Mutex // the maps and what is shown; never held over a disk, systemd or a volume
	disks   map[string]*disk
	all     chan struct{} // closed when every disk was read once, or firstWaits is over
	volumes map[string]*volume
	news    chan struct{}      // closed when a reading of any disk ends, and made anew
	given   map[int]string     // ports given by this program: the volume
	booked  map[string]booking // the room of new volumes whose wish is not written yet

	recordOf RecordOf
	asking   chan struct{} // a place for each volume whose record the loop asks for
}

// disk is what this program knows of one: what its goroutine, the only one that
// reads it for others, has seen last. All of it with Node.mu.
type disk struct {
	view  diskView
	wake  chan struct{}
	seen  chan struct{} // closed after the first look
	since time.Time     // what the goroutine asks the disk now was asked then

	begun, ended uint64            // readings
	bad          *no               // the last reading: why it tells nothing
	unread       *no               // a wish on it that cannot be read
	ports        map[string][]int  // of every volume that has a wish on it
	written      map[string]uint64 // a call wrote the first wish while this reading ran, or after it
	sizes        map[string]uint64 // of every volume that had a wish on it, 0: it has none. Only release takes one out
	released     uint64            // the reading that ran when it did, or the last one before
	gone         map[string]bool   // wishes that say gone, once seen: only this program writes them, so they are not read again

	// Removed copies (drop.go). settled follows removed only after a good sync.
	changing         int    // copies that are just getting the name of a removal
	removed, settled uint64 // different: something of a removed copy may be there, or come back with a power cut
	sweeps           bool   // its worker looks for removed copies, syncs and deletes
	sweep            pause  // between tries
}

type diskView struct {
	ID     string `json:"id"`
	Path   string `json:"path"`
	Holder string `json:"holder,omitempty"` // of new volumes on it; as the permit says
	State  string `json:"state"`
	Detail string `json:"detail,omitempty"`
}

func readSetup(file string) (s Setup, err error) {
	dir, err := os.OpenRoot(filepath.Dir(file))
	if err != nil {
		return s, err
	}
	defer dir.Close()
	b, _, err := readPrivate(dir, filepath.Base(file))
	if err == nil {
		err = decode(strings.NewReader(string(b)), &s)
	}
	if err != nil {
		return s, fmt.Errorf("%s: %w", file, err)
	}
	return s, s.check()
}

func (s Setup) check() error {
	switch {
	case s.Format != 1:
		return fmt.Errorf("%s: format %d; this program knows 1", SetupFile, s.Format)
	case s.Server == "" || s.User == "" || s.User == "root" || s.Filer == "" || !strings.HasPrefix(s.ChunkPath, "/"):
		return fmt.Errorf("%s: server, user (not root), chunk_filer and chunk_path are needed", SetupFile)
	case !filepath.IsAbs(s.Blockvolume):
		return fmt.Errorf("%s: blockvolume is the full path of the volumes' program", SetupFile)
	case net.ParseIP(s.Listen) == nil || net.ParseIP(s.Listen).IsUnspecified():
		return fmt.Errorf("%s: listen is one IP address of this server", SetupFile)
	case s.Ports[0] < 1024 || s.Ports[1] > 65535 || s.Ports[1]-s.Ports[0]+1 < len(portArgs):
		return fmt.Errorf("%s: ports are the first and the last of a range from 1024 to 65535; a volume needs %d", SetupFile, len(portArgs))
	}
	return nil
}

// Run is the program. The volumes go on when it ends.
func Run(recordOf RecordOf) error {
	if runtime.GOOS != "linux" || os.Geteuid() != 0 {
		return errors.New("sw-block host runs on Linux with systemd, as root")
	}
	umask(0o022) // the volumes' user goes through the directories made here
	if err := os.MkdirAll(runDir, 0o755); err != nil {
		return err
	}
	if err := lockFile(runDir + "/host.lock"); lockedByAnother(err) {
		return errors.New("another `sw-block host` runs on this server")
	} else if err != nil {
		return err
	}
	n := &Node{starting: map[string]bool{}, asking: make(chan struct{}, asksMax), all: make(chan struct{}), news: make(chan struct{}), disks: map[string]*disk{}, volumes: map[string]*volume{}, given: map[int]string{}, booked: map[string]booking{}, recordOf: recordOf}
	var err error
	if n.setup, err = readSetup(SetupFile); err != nil {
		return err
	}
	u, err := user.Lookup(n.setup.User)
	if err == nil {
		n.uid, err = strconv.Atoi(u.Uid)
	}
	if err == nil {
		n.gid, err = strconv.Atoi(u.Gid)
	}
	if err != nil {
		return fmt.Errorf("the volumes' user %q: %w", n.setup.User, err)
	}
	b, err := os.ReadFile("/proc/sys/kernel/random/boot_id")
	if n.boot = strings.TrimSpace(string(b)); err != nil || !bootIDForm.MatchString(n.boot) {
		return fmt.Errorf("the id of this boot cannot be read (%q, %v): no wish could be told from one of another boot", n.boot, err)
	}
	if err := makePermitDir(n.gid); err != nil {
		return err
	}

	if err := makeHoldPlace(n.gid); err != nil {
		return err
	}

	n.firstLook()
	if err := os.Remove(door); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return err
	}
	umask(0o077) // the door is not wider before its mode is set; every other file gets its mode by name
	ln, err := net.Listen("unix", door)
	if err == nil {
		err = os.Chmod(door, 0o600)
	}
	if err != nil {
		return err
	}
	log.Printf("host: server %s: %s is open", n.setup.Server, door)
	return (&http.Server{Handler: n.handler(), ReadHeaderTimeout: 10 * time.Second}).Serve(ln)
}

// firstLook begins the loops and waits for their first round.
func (n *Node) firstLook() {
	limit := time.NewTimer(doorWaits)
	defer limit.Stop()
	all := n.lookAtAll()
	go n.readOnce(all)
	go func() {
		for range time.Tick(lookEvery) {
			n.lookAtAll()
		}
	}()
	for _, d := range all {
		select {
		case <-d.seen:
		case <-limit.C:
			return
		}
	}
	check := time.NewTicker(50 * time.Millisecond)
	defer check.Stop()
	for n.work.Load() > 0 {
		select {
		case <-check.C:
		case <-limit.C:
			return
		}
	}
}

func (n *Node) readOnce(all []*disk) {
	defer close(n.all)
	limit := time.NewTimer(firstWaits)
	defer limit.Stop()
	for {
		n.mu.Lock()
		waits, news := slices.ContainsFunc(all, func(d *disk) bool { return d.ended == 0 }), n.news
		n.mu.Unlock()
		if !waits {
			return
		}
		select {
		case <-news:
		case <-limit.C:
			return
		}
	}
}

// lookAtAll gives every disk with a permit its goroutine.
func (n *Node) lookAtAll() (all []*disk) {
	ids, bad := permits()
	if bad != nil {
		log.Printf("host: %s", bad.detail)
	}
	for _, id := range ids {
		all = append(all, n.lookAt(id))
	}
	return all
}

func (n *Node) lookAt(id string) *disk {
	n.mu.Lock()
	defer n.mu.Unlock()
	d := n.disks[id]
	if d == nil {
		d = &disk{view: diskView{ID: id, State: diskStates["disk_not_known"], Detail: "not looked at yet"}, bad: nof("disk_not_known", "disk %s was not looked at yet", id),
			wake: make(chan struct{}, 1), seen: make(chan struct{}), ports: map[string][]int{}, written: map[string]uint64{}, sizes: map[string]uint64{}, removed: 1}
		n.disks[id] = d
		go n.loop(id, d)
	}
	return d
}

func (n *Node) wake(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d := n.disks[id]; d != nil {
		select {
		case d.wake <- struct{}{}:
		default:
		}
	}
}

func (n *Node) wakeAll() {
	n.mu.Lock()
	ids := make([]string, 0, len(n.disks))
	for id := range n.disks {
		ids = append(ids, id)
	}
	n.mu.Unlock()
	for _, id := range ids {
		n.wake(id)
	}
}

func (n *Node) loop(id string, d *disk) {
	tick := time.NewTicker(lookEvery)
	defer tick.Stop()
	for first := true; ; first = false {
		n.look(id, d)
		if first {
			close(d.seen)
		}
		select {
		case <-tick.C:
		case <-d.wake:
		}
	}
}

// asks marks what the goroutine asks the disk from now on; false: nothing.
func (n *Node) asks(d *disk, asks bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d.since = (time.Time{}); asks {
		d.since = time.Now()
	}
}

// reading is what one look at a disk has found.
type reading struct {
	held           *openDisk // nil with bad
	wishes, copies []string
	view           diskView
	ports          map[string][]int
	sizes          map[string]uint64
	unread, bad    *no
}

// read reads a disk with scan and enters in one step what is on it, before anything
// is done for a volume. Only the disk's goroutine is here. A reading during which a
// volume was taken out may have seen it: it is done again, and nobody sees its end.
func (n *Node) read(d *disk, scan func() reading) reading {
	for {
		n.mu.Lock()
		d.begun++
		d.since = time.Now()
		n.mu.Unlock()
		r := scan()
		if n.enter(d, r) {
			return r
		}
		r.held.close()
	}
}

func (n *Node) scan(id string, d *disk) reading {
	var held *openDisk
	var wishes, copies []string
	view := diskView{ID: id}
	p, bad := readPermit(id)
	view.Path = p.Path
	if bad == nil {
		view.Holder = p.holder()
		held, bad = open(id)
	}
	ports, sizes := map[string][]int{}, map[string]uint64{}
	var unread *no
	if bad == nil {
		var err error
		if wishes, copies, err = volumesOn(held.root); err != nil {
			bad = nof("disk_not_known", "disk %s: %v", id, err)
		} else if why, unknown := noteUnknown(); unknown && len(wishes) == 0 {
			bad = &no{why.reason, why.detail} // a note may be lost; a disk with a wish had its proof
		}
		if bad != nil {
			held.close()
		}
	}
	if bad == nil {
		view.State = diskStates[""]
		for _, name := range wishes {
			if n.isGone(d, name) {
				ports[name] = nil
				continue
			}
			w, list, why := held.portsOf(name)
			if ports[name] = list; why != nil {
				unread = why
			} else if w.Want != wantGone {
				sizes[name] = w.size()
			}
		}
	} else {
		view.State, view.Detail = diskStates[bad.reason], bad.detail
	}

	return reading{held: held, wishes: wishes, copies: copies, view: view, ports: ports, sizes: sizes, unread: unread, bad: bad}
}

// enter ends a reading: what it found is known from now on. false: it is out of date.
func (n *Node) enter(d *disk, r reading) bool {
	view, ports, bad := r.view, r.ports, r.bad
	n.mu.Lock()
	defer n.mu.Unlock()
	if bad == nil && d.released == d.begun {
		return false
	}
	if d.view.State != view.State {
		log.Printf("host: disk %s: %s %s", view.ID, view.State, view.Detail)
	}
	d.view, d.bad, d.since = view, bad, time.Time{}
	if bad == nil { // else what was seen last still says where a volume lies
		for name, reading := range d.written {
			if reading < d.begun {
				delete(d.written, name)
			} else if _, there := ports[name]; !there {
				ports[name] = d.ports[name]
			}
		}
		d.ports, d.unread = ports, r.unread
		for name, size := range r.sizes {
			d.charge(name, size)
		}
	} else {
		d.gone = nil
		d.removed++ // what comes back may have been elsewhere, or have lost its power
	}
	d.ended = d.begun
	close(n.news)
	n.news = make(chan struct{})
	return true
}

// wrote enters the volume of a call that wrote its wish. A reading that began
// before does not take it out again.
func (n *Node) wrote(disk string, w wish, id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d := n.disks[disk]; d != nil {
		d.ports[id], _ = w.ports()
		d.written[id] = d.begun
		delete(d.gone, id)
		if w.Want != wantGone { // a removal is over later: showGone
			d.charge(id, w.size())
		}
	}
	delete(n.booked, id)
}

// charge puts a volume into the disk's sum, once: its size never changes, and that
// a wish is not seen any more gives nothing back.
func (d *disk) charge(id string, size uint64) {
	if d.sizes[id] == 0 {
		d.sizes[id] = size
	}
}

// release gives back the room of a volume that has nothing on the disk any more. With
// Node.mu.
func (d *disk) release(id string) {
	delete(d.sizes, id)
	d.released = d.begun
}

// unwrote takes a volume out whose wish was deleted.
func (n *Node) unwrote(disk, id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if d := n.disks[disk]; d != nil {
		delete(d.ports, id)
		delete(d.written, id)
		delete(d.gone, id)
		d.release(id)
	}
}

func (n *Node) isGone(d *disk, id string) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return d.gone[id]
}

// disksOf are the disks where a wish of the volume was seen.
func (n *Node) disksOf(id string) (list []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for name, d := range n.disks {
		if _, there := d.ports[id]; there {
			list = append(list, name)
		}
	}
	slices.Sort(list)
	return list
}

// answerWaits: how long a call waits for the disks of other volumes, and how long
// a disk may be asked something until list says that it is not known.
const answerWaits = 10 * time.Second

// askAll wants a new reading of every one of these disks, begun after this call,
// and waits until one shows a wish of the volume or all have ended. The disks are
// not opened here: one that hangs holds its own goroutine and no other.
func (n *Node) askAll(id string, disks []string) *no {
	want := map[string]uint64{}
	for _, name := range disks {
		d := n.lookAt(name)
		n.mu.Lock()
		want[name] = d.begun + 1
		n.mu.Unlock()
		n.wake(name)
	}
	limit := time.NewTimer(answerWaits)
	defer limit.Stop()
	for late := false; ; {
		found, bad, silent, news := n.answered(id, want)
		if found || silent == "" {
			return bad
		}
		if late {
			return nof("disk_not_known", "disk %s has not answered for %s, so it is not known what is on it; nothing was changed", silent, answerWaits)
		}
		select {
		case <-news:
		case <-limit.C:
			late = true
		}
	}
}

// answered: a wanted reading has shown the volume; or why one tells nothing; and a
// disk whose reading has not ended, with the channel that tells the next end.
func (n *Node) answered(id string, want map[string]uint64) (found bool, bad *no, silent string, news chan struct{}) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for name, reading := range want {
		d := n.disks[name]
		if d.ended < reading {
			silent = name
			continue
		}
		if _, there := d.ports[id]; there && d.bad == nil {
			return true, nil, "", nil
		}
		if d.bad != nil {
			bad = d.bad
		}
	}
	return false, bad, silent, n.news
}

// look goes once over a disk and its volumes, the oldest wish first.
func (n *Node) look(id string, d *disk) {
	since := time.Now()
	r := n.read(d, func() reading { return n.scan(id, d) })
	held, wishes, copies, bad := r.held, r.wishes, r.copies, r.bad
	if bad != nil {
		for _, v := range n.volumesOf(id) {
			n.show(v, View{ID: v.id, Disk: id, State: stateNotKnown, Reason: bad.reason, Detail: bad.detail, Guard: guarded(v.id)})
		}
		return
	}
	defer held.close()
	n.sweep(id, d)
	<-n.all
	units, err := unitsOf(context.Background(), "")
	if err != nil {
		log.Printf("host: %v", err)
		return // nothing is decided without them
	}
	n.asks(d, true)
	defer n.asks(d, false)
	wished := wishes
	wishes = slices.DeleteFunc(slices.Clone(wishes), func(name string) bool { return n.isGone(d, name) })
	age := map[string]time.Time{}
	for _, name := range wishes {
		if st, err := held.root.Stat(wishDir + "/" + name + ".json"); err == nil {
			age[name] = st.ModTime()
		}
	}
	slices.SortStableFunc(wishes, func(a, b string) int { return age[a].Compare(age[b]) })
	for _, name := range wishes {
		n.asks(d, true)
		n.visit(n.volume(name), held, units, since)
	}
	for _, name := range copies {
		if !slices.Contains(wished, name) {
			n.showWithout(n.volume(name), id, since, View{ID: name, Disk: id, State: stateDown, Reason: "no_wish",
				Detail: "the disk has a copy of the volume and no wish for it; it is left alone", Guard: guarded(name)})
		}
	}
	for _, v := range n.volumesOf(id) {
		if !slices.Contains(wished, v.id) && !slices.Contains(copies, v.id) {
			n.showWithout(v, id, since, View{})
		}
	}
}

// showWithout is for a volume that had no wish on the disk at since. A call may
// have written one meanwhile.
func (n *Node) showWithout(v *volume, disk string, since time.Time, view View) {
	select {
	case v.turn <- struct{}{}:
		defer func() { <-v.turn }()
	default:
		return
	}
	n.mu.Lock()
	elsewhere := v.view.Disk != "" && v.view.Disk != disk
	n.mu.Unlock()
	if !v.touched.After(since) && !elsewhere {
		n.show(v, view)
	}
}

func (n *Node) volume(id string) *volume {
	n.mu.Lock()
	defer n.mu.Unlock()
	v := n.volumes[id]
	if v == nil {
		v = &volume{id: id, turn: make(chan struct{}, 1)}
		n.volumes[id] = v
	}
	return v
}

func (n *Node) volumesOf(disk string) (list []*volume) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, v := range n.volumes {
		if v.view.Disk == disk {
			list = append(list, v)
		}
	}
	return list
}

// List is what is there, as last seen: it waits for no disk and no call. Every
// wish that a disk had when it was read is in it, also one that was not looked at.
type List struct {
	Server  string     `json:"server"`
	Boot    string     `json:"boot"`
	Disks   []diskView `json:"disks"`
	Volumes []View     `json:"volumes"`
}

func (n *Node) list() List {
	n.mu.Lock()
	defer n.mu.Unlock()
	l := List{Server: n.setup.Server, Boot: n.boot, Disks: []diskView{}, Volumes: []View{}}
	for _, d := range n.disks {
		view := d.view
		if !d.since.IsZero() && time.Since(d.since) > answerWaits {
			view.State = diskStates["disk_not_known"]
			view.Detail = "the disk was asked at " + d.since.UTC().Format(time.RFC3339) + " and has not answered"
		}
		l.Disks = append(l.Disks, view)
		for id := range d.ports {
			if v := n.volumes[id]; v == nil || v.view.ID == "" {
				l.Volumes = append(l.Volumes, View{ID: id, Disk: view.ID, State: stateNotKnown, Reason: "not_looked_at", Detail: "the disk has a wish of the volume, which was not looked at yet"})
			}
		}
	}
	for _, v := range n.volumes {
		if v.view.ID != "" {
			view := v.view
			if v.exposed != (exposure{}) {
				u := v.exposed.view(time.Now(), v.limit)
				view.Unsaved = &u
			}
			l.Volumes = append(l.Volumes, view)
		}
	}
	slices.SortFunc(l.Disks, func(a, b diskView) int { return strings.Compare(a.ID, b.ID) })
	slices.SortFunc(l.Volumes, func(a, b View) int { return strings.Compare(a.ID, b.ID) })
	return l
}

func decode(r io.Reader, to any) error {
	d := json.NewDecoder(r)
	d.DisallowUnknownFields()
	if err := d.Decode(to); err != nil {
		return err
	}
	if _, err := d.Token(); !errors.Is(err, io.EOF) {
		return errors.New("there is more after it")
	}
	return nil
}

var statusOf = map[string]int{outServing: 200, outStopped: 200, outTaken: 200, outReleased: 200, outDropped: 200, outRemoved: 200, outAtWork: 202, outRefused: 409, outDown: 409, outNotKnown: 503,
	outAttached: 200, outSaved: 200, outWoken: 200, outInStore: 200, outNotDone: 409}

func answer(w http.ResponseWriter, status int, v any) {
	b, err := json.Marshal(v)
	if err != nil {
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_, _ = w.Write(append(b, '\n'))
}

// handler is the door: root's socket is its only check in this version.
func (n *Node) handler() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /list", func(w http.ResponseWriter, _ *http.Request) { answer(w, http.StatusOK, n.list()) })
	mux.HandleFunc("GET /metrics", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "text/plain; version=0.0.4")
		n.list().metrics(w)
	})
	mux.HandleFunc("POST /take-disk", func(w http.ResponseWriter, r *http.Request) {
		handle(w, r, takeCall.bad, func(_ context.Context, c takeCall) Answer { return n.takeDisk(c) })
	})
	mux.HandleFunc("POST /start", func(w http.ResponseWriter, r *http.Request) { handle(w, r, startCall.bad, n.start) })
	mux.HandleFunc("POST /stop", func(w http.ResponseWriter, r *http.Request) { handle(w, r, stopCall.bad, n.stop) })
	mux.HandleFunc("POST /release-hold", func(w http.ResponseWriter, r *http.Request) { handle(w, r, releaseCall.bad, n.releaseHold) })
	mux.HandleFunc("POST /drop-copy", func(w http.ResponseWriter, r *http.Request) { handle(w, r, dropCall.bad, n.dropCopy) })
	for call := range outOf {
		mux.HandleFunc("POST /"+call, func(w http.ResponseWriter, r *http.Request) {
			handle(w, r, func(c rightCall) error { return c.badFor(call) }, func(ctx context.Context, c rightCall) Answer { return n.passRight(ctx, call, c) })
		})
	}
	return mux
}

func (c stopCall) bad() error { return badCall(c.Volume, c.Seen) }

func (c takeCall) bad() error {
	if c.Path == "" || c.ID == "" {
		return errors.New("path and id are needed")
	}
	return nil
}

func handle[C any](w http.ResponseWriter, r *http.Request, bad func(C) error, do func(context.Context, C) Answer) {
	var c C
	err := decode(http.MaxBytesReader(w, r.Body, maxFile), &c)
	if err == nil {
		err = bad(c)
	}
	if err != nil {
		answer(w, http.StatusBadRequest, Answer{Outcome: outRefused, Reason: "not_understood", Detail: err.Error()})
		return
	}
	a := do(r.Context(), c)
	log.Printf("host: %s: %s %s", r.URL.Path, a.Outcome, a.Reason)
	answer(w, statusOf[a.Outcome], a)
}
