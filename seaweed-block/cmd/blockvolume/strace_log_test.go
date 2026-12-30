package main_test

import (
	"fmt"
	"path"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// straceCall is one call in the log of `strace -f`, with the result of this very
// call: "" while it has none. The end of a call is on a line of its own if another
// thread came between.
type straceCall struct {
	thread, name, args, result string
	line, end                  int // where it began, 0: before this part of the log; and where it ended, 0: nowhere
}

var (
	straceBegin  = regexp.MustCompile(`^(?:\[pid +(\d+)\] )?(\w+)\((.*)$`)
	straceEnd    = regexp.MustCompile(`^(?:\[pid +(\d+)\] )?<\.\.\. (\w+) resumed>(.*)$`)
	straceResult = regexp.MustCompile(`^(.*)\) += (.*)$`)
)

// straceCalls are the calls in the order of their ends, and then those without one.
func straceCalls(log string) (calls []straceCall) {
	open := map[string]straceCall{}
	var begun []string // the threads in open, in order
	forget := func(thread string) {
		delete(open, thread)
		for i, of := range begun {
			if of == thread {
				begun = append(begun[:i:i], begun[i+1:]...)
				return
			}
		}
	}
	for i, line := range strings.Split(log, "\n") {
		if m := straceBegin.FindStringSubmatch(line); m != nil {
			c := straceCall{thread: m[1], name: m[2], args: m[3], line: i + 1}
			if r := straceResult.FindStringSubmatch(m[3]); r != nil {
				c.args, c.result, c.end = r[1], r[2], i+1
				calls = append(calls, c)
				continue
			}
			forget(c.thread)
			open[c.thread], begun = c, append(begun, c.thread)
		} else if m := straceEnd.FindStringSubmatch(line); m != nil {
			c := open[m[1]] // none if it began before this part of the log
			forget(m[1])
			if r := straceResult.FindStringSubmatch(m[3]); r != nil {
				c.thread, c.name, c.result, c.end = m[1], m[2], r[2], i+1
				calls = append(calls, c)
			}
		}
	}
	for _, thread := range begun {
		calls = append(calls, open[thread])
	}
	return calls
}

func (c straceCall) failed() bool   { return strings.HasPrefix(c.result, "-1 EIO ") }
func (c straceCall) injected() bool { return c.failed() && strings.Contains(c.result, "(INJECTED)") }

// writeOf is the first write of this data.
func writeOf(log, data string) (c straceCall, there bool) {
	for _, call := range straceCalls(log) {
		if call.name == "pwrite64" && strings.Contains(call.args, data) && (!there || call.line < c.line) {
			c, there = call, true
		}
	}
	return c, there
}

// copyCalls are the calls that change or sync a file or a directory.
const copyCalls = "write,pwrite64,pwritev,pwritev2,fallocate,ftruncate,rename,renameat,renameat2,link,linkat,unlink,unlinkat,fsync,fdatasync,sync_file_range"

var (
	straceFile = regexp.MustCompile(`^\d+<(/[^>]*)>`)
	straceName = regexp.MustCompile(`(?:(?:\d+|AT_FDCWD)<(/[^>]*)>, )?"([^"]*)"`)
	namedFault = regexp.MustCompile(`(\w+) (/\S+): ([^:]+)$`)
)

// theCopy is where a volume's copy is, and the process's own name of that place: it
// has the directory open.
type theCopy struct{ dir, alias string }

func (o theCopy) real(name string) string {
	if rest, ok := strings.CutPrefix(name, o.alias); ok && (rest == "" || rest[0] == '/') {
		return o.dir + rest
	}
	return name
}

// of says what the call changes or syncs in the copy: a file, or for a call by name
// the directory of that name.
func (o theCopy) of(c straceCall) (list []string) {
	add := func(name string) {
		if name = o.real(name); name == o.dir || strings.HasPrefix(name, o.dir+"/") {
			list = append(list, name)
		}
	}
	if !strings.Contains(c.name, "link") && !strings.HasPrefix(c.name, "rename") {
		if m := straceFile.FindStringSubmatch(c.args); m != nil {
			add(m[1])
		}
		return list
	}
	for _, m := range straceName.FindAllStringSubmatch(c.args, -1) {
		if m[2] != "" && !path.IsAbs(m[2]) {
			m[2] = path.Join(m[1], m[2])
		}
		add(path.Dir(o.real(m[2])))
	}
	return list
}

// calls are those of the log that touch the copy.
func (o theCopy) calls(log string) (list []straceCall) {
	for _, c := range straceCalls(log) {
		if len(o.of(c)) > 0 {
			list = append(list, c)
		}
	}
	return list
}

func (c straceCall) syncs() bool { return c.name == "fsync" || c.name == "fdatasync" }

// diskErrors are what a disk or a file system that fails answers. ENOENT and EEXIST are
// about a name; anything else is for a person to look at (others).
var diskErrors = []string{"EIO", "ENOSPC", "EDQUOT", "EROFS", "ENODEV", "ENXIO", "EUCLEAN"}

func (c straceCall) errno() string {
	if e, ok := strings.CutPrefix(c.result, "-1 "); ok {
		e, _, _ = strings.Cut(e, " ")
		return e
	}
	return ""
}

// refused: the disk has failed the call.
func (c straceCall) refused() bool { return slices.Contains(diskErrors, c.errno()) }

// good: the call is known to have done its work.
func (c straceCall) good() bool {
	return c.end != 0 && c.errno() == "" && !strings.HasPrefix(c.result, "?")
}

// others are the calls on the copy that failed with an error of neither kind.
func (o theCopy) others(log string) (list []straceCall) {
	for _, c := range o.calls(log) {
		if e := c.errno(); e != "" && e != "ENOENT" && e != "EEXIST" && !c.refused() {
			list = append(list, c)
		}
	}
	return list
}

// faultAfter says why a log does not show a disk fault of the copy that came after its
// line opened, where the opening was at the store; "": it does. told is the error that
// the process has written down.
func (o theCopy) faultAfter(log string, opened int, told string) string {
	calls := straceCalls(log)
	named := namedFault.FindStringSubmatch(told)
	if named == nil {
		return "the process names no file: " + told
	}
	shown := false
	for _, c := range calls {
		files := o.of(c)
		if len(files) == 0 || c.end == 0 {
			continue
		}
		if c.refused() {
			if c.end <= opened {
				return fmt.Sprintf("a call failed before the opening: %+v", c)
			}
			kind := c.syncs() == (named[1] == "sync")
			shown = shown || kind && files[0] == o.real(named[2]) && strings.Contains(strings.ToLower(c.result), "("+named[3]+")")
			continue
		}
		if !c.syncs() || !c.good() || c.end <= opened {
			continue
		}
		// A sync that was good after the opening: is there anything that it should have written?
		since := 0 // the begin of the last good sync before it
		for _, b := range calls {
			if b.syncs() && b.good() && b.end < c.line && slices.Contains(o.of(b), files[0]) {
				since = max(since, b.line)
			}
		}
		for _, w := range calls {
			if !w.syncs() && w.errno() == "" && (w.end == 0 || w.end > since) && w.line < c.end && slices.Contains(o.of(w), files[0]) {
				return fmt.Sprintf("a sync was good after the opening, and there was something to write: %+v, and then %+v", w, c)
			}
		}
	}
	if !shown {
		return "the call that the process names is not among those that failed after the opening: " + told
	}
	return ""
}

// A call is judged by its own result, not by what its thread or another one did
// later.
func TestStraceCallsHaveTheirOwnResults(t *testing.T) {
	const eio = ") = -1 EIO (Input/output error)"
	const injected = eio + " (INJECTED)\n"
	guest := func(thread, end string) string {
		return "[pid " + thread + `] pwrite64(5</d/v.bin>, "head"after-the-error!"..., 4136, 8192` + end
	}
	metadata := func(thread, end string) string {
		return "[pid " + thread + `] pwrite64(5</d/v.bin>, "\1\2"..., 4096, 0` + end
	}
	for _, c := range []struct {
		name, log string
		want      bool
	}{
		{"on one line", guest(" 7", injected), true},
		{"without a thread", strings.TrimPrefix(guest("7", injected), "[pid 7] "), true},
		{"with another thread between", guest("7", " <unfinished ...>\n") + metadata("8", ") = 4096\n") + "[pid 7] <... pwrite64 resumed>" + injected, true},
		{"it was good and the next call of the thread failed", guest("7", ") = 4136\n") + metadata("7", injected), false},
		{"it was good at a later line and the next call of the thread failed", guest("7", " <unfinished ...>\n") + metadata("8", injected) + "[pid 7] <... pwrite64 resumed>) = 4136\n" + metadata("7", injected), false},
		{"it has no end and another thread's call failed", guest("7", " <unfinished ...>\n") + metadata("8", injected), false},
		{"its first write was good and its second failed", guest("7", ") = 4136\n") + guest("7", injected), false},
		{"its first write ended last, and was good", guest("7", " <unfinished ...>\n") + guest("8", injected) + "[pid 7] <... pwrite64 resumed>) = 4136\n", false},
		{"the disk failed and not strace", guest("7", eio+"\n"), false},
		{"it is not there", metadata("7", injected), false},
	} {
		if w, there := writeOf(c.log, "after-the-error!"); (there && w.injected()) != c.want {
			t.Errorf("%s: %+v, there: %t; want injected: %t", c.name, w, there, c.want)
		}
	}
}

func TestTheFaultAfterTheOpening(t *testing.T) {
	o := theCopy{dir: "/d/id", alias: "/proc/self/fd/10"}
	const (
		bin, rec, told = "5</d/id/v.bin>", "7</d/id/rec/n.tmp>", "storage: chunk record: sync failed: sync /proc/self/fd/10/rec/n.tmp: input/output error"
		eio            = "-1 EIO (Input/output error)"
		opened         = "write(9<socket:[1]>, \"x\", 1) = 1\n"
	)
	call := func(name, file, result string) string { return "[pid 7] " + name + "(" + file + ") = " + result + "\n" }
	fault := call("write", rec+`, "x", 1`, "1") + call("fsync", rec, eio)
	for _, c := range []struct {
		name, before, after, told string
		want                      string // the begin of the answer
	}{
		{"the named sync fails", "", fault, told, ""},
		{"a good sync of a file without a change", call("pwrite64", bin, "8") + call("fsync", bin, "0"), call("fsync", bin, "0 (DELAYED)") + fault, told, ""},
		{"a good sync of a file that never changed", "", call("fsync", bin, "0") + fault, told, ""},
		{"a write from before, and a good sync after", call("fsync", bin, "0") + call("pwrite64", bin, "8"), call("fsync", bin, "0") + fault, told, "a sync was good after"},
		{"a write that began before the last good sync and ended after its begin", "[pid 7] pwrite64(" + bin + " <unfinished ...>\n[pid 8] fsync(" + bin + " <unfinished ...>\n[pid 7] <... pwrite64 resumed>) = 8\n[pid 8] <... fsync resumed>) = 0\n",
			call("fsync", bin, "0") + fault, told, "a sync was good after"},
		{"a write after the opening, and a good sync", "", call("pwrite64", bin, "8") + call("fdatasync", bin, "0") + fault, told, "a sync was good after"},
		{"a new name, and a good sync of its directory", "", `[pid 7] renameat(AT_FDCWD</>, "/proc/self/fd/10/rec/n.tmp", AT_FDCWD</>, "/proc/self/fd/10/rec/n") = 0` + "\n" + call("fsync", "8</d/id/rec>", "0") + fault, told, "a sync was good after"},
		{"a name taken away, and a good sync of its directory", "", `[pid 7] unlinkat(8</d/id/rec>, "n", 0) = 0` + "\n" + call("fsync", "8</d/id/rec>", "0") + fault, told, "a sync was good after"},
		{"a name that was not there is no failure", `[pid 7] unlinkat(AT_FDCWD</>, "/proc/self/fd/10/rec/n", 0) = -1 ENOENT (No such file or directory)` + "\n", fault, told, ""},
		{"a failure before the opening", call("fsync", bin, eio), fault, told, "a call failed before"},
		{"a failure of another file only", "", call("fsync", bin, eio), told, "the call that the process names"},
		{"another error of that file", "", call("fsync", rec, "-1 EROFS (Read-only file system)"), told, "the call that the process names"},
		{"an error that is not a disk's is no failure of it", "", call("fsync", rec, "-1 EINVAL (Invalid argument)"), "sync /proc/self/fd/10/rec/n.tmp: invalid argument", "the call that the process names"},
		{"a sync that failed with such an error is not a good one", "", call("pwrite64", bin, "8") + call("fsync", bin, "-1 EINTR (Interrupted system call)") + fault, told, ""},
		{"a sync that was cut off is not a good one", "", call("pwrite64", bin, "8") + call("fsync", bin, "?") + fault, told, ""},
		{"a write of that file failed, and no sync", "", call("write", rec+`, "x", 1`, eio), told, "the call that the process names"},
		{"the sync has no end", "", "[pid 7] fsync(" + rec + " <unfinished ...>\n", told, "the call that the process names"},
		{"a file of another place", "", call("fsync", "7</e/id/rec/n.tmp>", eio), told, "the call that the process names"},
		{"nothing failed", "", call("fsync", bin, "0"), told, "the call that the process names"},
		{"no file is named", "", fault, "input/output error", "the process names no file"},
		{"the directory itself", "", call("fsync", "8</d/id>", eio), "sync /proc/self/fd/10: input/output error", ""},
		{"another descriptor with the same first digits", "", call("fsync", "8</d/id>", eio), "sync /proc/self/fd/101: input/output error", "the call that the process names"},
	} {
		before := c.before + opened
		if got := o.faultAfter(before+c.after, strings.Count(before, "\n"), c.told); got == "" != (c.want == "") || !strings.HasPrefix(got, c.want) {
			t.Errorf("%s: %q; want %q", c.name, got, c.want)
		}
	}
}
