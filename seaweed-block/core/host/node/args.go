package node

import (
	"cmp"
	"fmt"
	"net"
	"strconv"
	"strings"
	"time"
)

// callArgs are the only arguments of a volume's process that a call may give,
// with a check of the value. Every other one is refused by its name, also one
// that nobody knows: a list of the forbidden ones would let each new flag in.
// docs/operations-manual.md has the same list.
var callArgs = map[string]func(string) bool{
	"nvme-subsysnqn":              isWord,
	"nvme-ns":                     isCount,
	"nvme-max-h2c-data-length":    isCount,
	"attach-rights":               nil, // nil: no value
	"nvme-login":                  nil,
	"space-back":                  nil,
	"host-io-timeout":             isDuration,
	"wal-hold-timeout":            isDuration,
	"chunk-control-endpoint":      nil,
	"chunk-snapshot-schedule":     isWord,
	"chunk-capture-interval":      isDuration,
	"unsaved-limit":               isDuration,
	"chunk-cut-distance-bytes":    isCount,
	"chunk-maintenance-interval":  isDuration,
	"chunk-maintenance-gc":        nil,
	"chunk-upload-concurrency":    isCount,
	"chunk-hydration-workers":     isCount,
	"chunk-hydration-queue-depth": isCount,
	"log-level":                   isWord,
}

func isWord(s string) bool     { return s != "" && !strings.HasPrefix(s, "-") }
func isCount(s string) bool    { _, err := strconv.ParseUint(s, 10, 63); return err == nil }
func isDuration(s string) bool { d, err := time.ParseDuration(s); return err == nil && d >= 0 }

// checkArgs refuses what is not on the list. It returns the arguments in one
// form: --name, or --name value.
func checkArgs(given []string) ([]string, *no) {
	args, named := []string{}, false
	for i := 0; i < len(given); i++ {
		word, value, joined := strings.Cut(given[i], "=")
		name := strings.TrimPrefix(strings.TrimPrefix(word, "-"), "-")
		check, known := callArgs[name]
		if !known || name == word {
			return nil, nof("not_for_a_call", "%q is not an argument that a call may give", word)
		}
		if check == nil { // a switch
			if joined && value != "true" && value != "false" {
				return nil, nof("not_for_a_call", "--%s is a switch; %q is no value for it", name, value)
			}
			if joined {
				name += "=" + value
			}
			args = append(args, "--"+name)
			continue
		}
		if !joined && i+1 < len(given) {
			i++
			value = given[i]
		}
		if !check(value) {
			return nil, nof("not_for_a_call", "--%s: %q is no value for it", name, value)
		}
		named = named || name == "nvme-subsysnqn"
		args = append(args, "--"+name, value)
	}
	if !named {
		return nil, nof("argument_missing", "--nvme-subsysnqn is needed: the name under which a host finds the volume")
	}
	return args, nil
}

// portArgs are the listeners of one volume's process. Each has a port of its own.
var portArgs = []string{"--nvme-listen", "--status-addr", "--data-addr", "--ctrl-addr"}

// allArgs are the arguments as the wish holds them: what this program sets, and
// then what the call gave. The holder's name is the disk's, so that the disk
// can go to another server; a volume keeps the one of its first wish.
func (n *Node) allArgs(disk diskFile, holder, name string, size uint64, addresses, theirs []string) []string {
	args := []string{"--named-volume", name, "--server-id", holder, "--replica-id", "r1",
		"--durable-root", disk.Path + "/" + volumeDir, "--durable-impl", "walstore-chunk",
		"--chunk-filer", n.setup.Filer, "--chunk-path", n.setup.ChunkPath}
	if size != 0 { // a wish from before that rule gets none
		args = append(args, sizeArg, strconv.FormatUint(size, 10))
	}
	for i, a := range addresses {
		args = append(args, portArgs[i], a)
	}
	listen := n.setup.Listen
	if len(addresses) > 0 { // a volume keeps its own when the set-up changes
		listen, _, _ = net.SplitHostPort(addresses[0])
	}
	// With a login the process takes a network address, and refuses this beside it.
	if !net.ParseIP(listen).IsLoopback() && !(wish{Args: theirs}).on("--nvme-login") {
		args = append(args, "--allow-external-nvme-bind")
	}
	if (wish{Args: theirs}).hasRights() {
		args = append(args, "--restart-note")
	}
	return append(args, theirs...)
}

// addresses are those of a wish that this program wrote.
func (w wish) addresses() (list []string) {
	for _, name := range portArgs {
		list = append(list, w.arg(name))
	}
	return list
}

func (w wish) address() string { return w.arg(portArgs[0]) }

func portFree(address string) error {
	ln, err := net.Listen("tcp", address)
	if err != nil {
		return err
	}
	return ln.Close()
}

// admit gives a new volume its room on one disk and the lowest free ports. Both are
// told from the wishes of ALL volumes, also the stopped ones, as the goroutines of
// the disks have read them: the room from those on its disk, the ports from all. If
// one cannot be read, nothing is given. takeBack takes back what got no wish. gone:
// the volume was here before, and its wish on that disk says so.
func (n *Node) admit(id, disk string, gone bool, size, usable uint64, disks []string) ([]string, *no) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for name, d := range n.disks {
		if _, there := d.ports[id]; there && !(gone && name == disk) {
			return nil, nof("another_number", "a wish of the volume has come to light on disk %s; look at list again", name)
		}
	}
	if bad := n.room(id, disk, size, usable); bad != nil {
		return nil, bad
	}
	list, bad := n.newAddresses(id, disks)
	if bad == nil {
		n.booked[id] = booking{disk, size}
	}
	return list, bad
}

// newAddresses: with Node.mu.
func (n *Node) newAddresses(id string, disks []string) ([]string, *no) {
	used := map[int]bool{}
	for _, name := range disks {
		d := n.disks[name]
		if bad := cmp.Or(d.bad, d.unread); bad != nil {
			return nil, nof(bad.reason, "%s; the ports that are in use are not all known, so a new volume gets none", bad.detail)
		}
		for _, ports := range d.ports {
			for _, p := range ports {
				used[p] = true
			}
		}
	}
	var list []string
	var ports []int
	for port := n.setup.Ports[0]; port <= n.setup.Ports[1] && len(list) < len(portArgs); port++ {
		host := n.setup.Listen
		if len(list) > 0 && !net.ParseIP(host).IsLoopback() {
			host = "127.0.0.1" // only the volume itself is for other machines
		}
		if a := net.JoinHostPort(host, strconv.Itoa(port)); !used[port] && n.given[port] == "" && portFree(a) == nil {
			list, ports = append(list, a), append(ports, port)
		}
	}
	if len(list) < len(portArgs) {
		return nil, nof("no_free_port", "a volume needs %d ports and %v has not so many free ones", len(portArgs), n.setup.Ports)
	}
	for _, p := range ports {
		n.given[p] = id
	}
	return list, nil
}

func (w wish) ports() (list []int, err error) {
	if w.Want == wantGone {
		return nil, nil
	}
	for _, a := range w.addresses() {
		_, port, _ := net.SplitHostPort(a)
		p, err := strconv.Atoi(port)
		if err != nil {
			return nil, fmt.Errorf("it has no address where one belongs: %q", a)
		}
		list = append(list, p)
	}
	return list, nil
}

// portsOf reads the volume's wish, with the ports that it names.
func (d *openDisk) portsOf(id string) (w wish, ports []int, bad *no) {
	a, err := d.readWish(id)
	if err == nil {
		ports, err = a.ports()
	}
	if err != nil {
		return wish{}, nil, nof("wish_unknown", "the wish of volume %s on disk %s cannot be read: %v", id, d.permit.ID, err)
	}
	return a.wish, ports, nil
}

// keep gives a volume the ports that its wish has, for the time after that wish.
func (n *Node) keep(id string, w wish) {
	ports, _ := w.ports() // of a wish that is not understood nothing is known, and then no new volume gets any
	n.mu.Lock()
	defer n.mu.Unlock()
	for _, p := range ports {
		n.given[p] = id
	}
}

// takeBack lets the room and the ports go that a volume was given and never got a
// wish with.
func (n *Node) takeBack(id string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.booked, id)
	for p, of := range n.given {
		if of == id {
			delete(n.given, p)
		}
	}
}
