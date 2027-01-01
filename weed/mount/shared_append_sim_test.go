package mount

import (
	"fmt"
	"math/rand"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/seaweedfs/go-fuse/v2/fuse"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/seaweedfs/seaweedfs/weed/pb/filer_pb"
)

// appendSim has programs on several mounts append to one file, in steps that its seed gives.
// Meanwhile the filer fails calls, or stores them and loses the answer, or gets them after
// their sender has given up on them, and folds the chunks into manifests; programs are ended
// and begin again; and mounts hear of each other late.
//
// APPEND_SIM_SEEDS, APPEND_SIM_FIRST and APPEND_SIM_STEPS run more of them, or others.
type appendSim struct {
	*testing.T
	*sharedFile
	rng      *rand.Rand
	programs []*simProgram

	calls  sync.Mutex
	luck   *rand.Rand // of the calls
	faults float64    // how many of them fail
	down   bool       // all do
	late   []func()   // those that nobody waits for any more
	done   []string   // what has been done, for a failure to tell
}

type simProgram struct {
	*sharingMount
	sim *appendSim
	id  int
	run *appender // nil while it does not run
	// at is where one that fetches the file is in it
	at int
	// one that logs has written next lines since its start-th start, and the last of them
	// are not flushed yet. givenUp is that of its handle when it was looked at last, and
	// untold is set once lines are given up that no fsync has failed for
	start, next, unflushed int
	givenUp                uint64
	untold                 bool
}

func simSetting(name string, value int) int {
	if v, err := strconv.Atoi(os.Getenv("APPEND_SIM_" + name)); err == nil {
		return v
	}
	return value
}

func eachSim(t *testing.T, seeds int, run func(s *appendSim, seed int)) {
	quickFlushRetries(t)
	first := simSetting("FIRST", 1)
	for seed := first; seed < first+simSetting("SEEDS", seeds); seed++ {
		t.Run(fmt.Sprintf("seed%d", seed), func(t *testing.T) {
			t.Parallel() // they mostly wait for a filer that does not answer
			s := &appendSim{T: t, sharedFile: newSharedFile(t), rng: rand.New(rand.NewSource(int64(seed))), luck: rand.New(rand.NewSource(int64(seed)))}
			s.faults = []float64{0, 0.1, 0.3}[seed%3]
			s.foldAt = []int{12, 0, 3, 30}[seed/3%4]
			for i := range 2 + seed%2 {
				m := s.mount(t)
				m.option.ChunkSizeLimit = []int64{1024, 2048, 1000}[i]
				if seed/2%2 == 0 { // it has listed the directory, and looks nothing up
					m.inodeToPath.MarkChildrenCached("/dir")
				}
				s.programs = append(s.programs, &simProgram{sharingMount: m, sim: s, id: i})
			}
			s.hook = s.call
			run(s, seed)
			s.Logf("calls %v", s.sharedFile.calls)
		})
	}
}

// does notes what is done next. The calls that come of it follow.
func (s *appendSim) does(format string, args ...any) {
	s.calls.Lock()
	defer s.calls.Unlock()
	s.done = append(s.done, fmt.Sprintf("\n%d. ", len(s.done)+1)+fmt.Sprintf(format, args...))
}

func (p *simProgram) does(format string, args ...any) {
	p.sim.does("program %d %s", p.id, fmt.Sprintf(format, args...))
}

func (s *appendSim) fails(format string, args ...any) {
	s.Helper()
	s.calls.Lock()
	defer s.calls.Unlock()
	s.Fatalf("%s\nafter%s", fmt.Sprintf(format, args...), strings.Join(s.done[max(0, int64(len(s.done))-100):], ""))
}

func (s *appendSim) call(call string, through bool) (err error) {
	s.calls.Lock()
	defer s.calls.Unlock()
	defer func() {
		if through || err != nil {
			s.done = append(s.done, fmt.Sprintf(" [%s: %v]", call, err))
		}
	}()
	if s.down {
		return status.Error(codes.DataLoss, "the filer is down")
	}
	if s.luck.Float64() >= s.faults {
		return nil
	}
	if through {
		return status.Error(codes.DataLoss, "the answer is lost")
	}
	if s.luck.Intn(3) == 0 {
		s.mu.Lock()
		create, add := proto.Clone(s.lastCreate).(*filer_pb.CreateEntryRequest), proto.Clone(s.lastAppend).(*filer_pb.AppendToEntryRequest)
		s.mu.Unlock()
		switch call {
		case "create":
			s.late = append(s.late, func() { _, _ = s.create(create) })
		case "append":
			s.late = append(s.late, func() { _, _ = s.append(add) })
		}
	}
	if call == "append" && s.luck.Intn(2) == 0 {
		return status.Error(codes.Unavailable, "connection reset by peer") // sent again at once
	}
	return status.Error(codes.DataLoss, "the call is lost")
}

// arrives has a call get to the filer whose sender has given up on it.
func (s *appendSim) arrives() {
	s.calls.Lock()
	if len(s.late) == 0 {
		s.calls.Unlock()
		return
	}
	n := s.luck.Intn(len(s.late))
	store := s.late[n]
	s.late = slices.Delete(s.late, n, n+1)
	s.calls.Unlock()
	s.does("a late call arrives")
	store()
}

func (s *appendSim) setDown(down bool) {
	s.calls.Lock()
	defer s.calls.Unlock()
	s.down = down
}

// calms ends the faults: all calls that are under way arrive.
func (s *appendSim) calms() {
	s.does("no more faults")
	s.calls.Lock()
	s.faults, s.down = 0, false
	left := len(s.late)
	s.calls.Unlock()
	for range left {
		s.arrives()
	}
}

// around does with the running program p what has nothing to do with what it writes. It
// returns false if n, one of 100, is for something else.
func (s *appendSim) around(p *simProgram, n int) bool {
	switch {
	case n < 15:
		p.does("is flushed periodically")
		if err := p.run.handle().dirtyPages.FlushData(); err != nil {
			s.Fatal(err)
		}
		_ = p.flushFileMetadata(p.run.handle())
	case n < 30:
		p.does("hears of others")
		p.hears(1 + s.rng.Intn(4))
	case n < 36: // before the first append, the kernel's size is where the program is
		if p.run.stream().to > 0 && !p.run.handle().openedToAppend.Load() {
			p.does("asks for the size")
			p.run.stat()
		}
	case n < 42:
		s.arrives()
	case n < 44 && s.faults > 0:
		s.does("the filer is down")
		s.setDown(true)
	default:
		return false
	}
	return true
}

func (p *simProgram) starts() bool {
	p.does("starts")
	run, code := p.open()
	if code == fuse.OK {
		p.run = run
	}
	return code == fuse.OK
}

func (p *simProgram) writes(data string) {
	p.does("writes %d bytes, the kernel at %d", len(data), p.size)
	p.run.writes(data)
}

func (p *simProgram) fsyncs() fuse.Status {
	p.does("calls fsync")
	return p.run.fsync()
}

func (p *simProgram) ends() fuse.Status {
	p.does("ends")
	defer func() { p.run = nil }()
	return p.run.close()
}

// next picks a program for a step, and one of 100 for what it does.
func (s *appendSim) next() (p *simProgram, n int) {
	if s.down && s.rng.Intn(4) == 0 {
		s.does("the filer is there again")
		s.setDown(false)
	}
	return s.programs[s.rng.Intn(len(s.programs))], s.rng.Intn(100)
}

// Programs on several mounts fetch one file into a directory that they share. Each opens the
// partial file to append, and appends what comes after the end that it finds. Another client
// does the same, but stores its bytes where it takes the file to end. Whatever happens, what
// is stored is how the file begins, and in the end it is the file.
func TestFetchSim(t *testing.T) {
	eachSim(t, 12, func(s *appendSim, seed int) {
		rng := s.rng
		// Less than minSamePart in the middle of a file can be a line. A small file is
		// written at once.
		piece := minSamePart * (1 + rng.Intn(3))
		file := fetched(piece * (2 + rng.Intn(10)))
		if seed%4 == 0 {
			piece = minSameFile + rng.Intn(3000)
			file = file[:piece]
		}
		stored := func() string {
			if !s.exists() {
				return ""
			}
			stored, err := s.content()
			if err != nil {
				s.fails("%v", err)
			}
			if !strings.HasPrefix(file, stored) {
				s.fails("the %d bytes stored are not how the file of %d begins: %s", len(stored), len(file), firstDifference(stored, file))
			}
			return stored
		}
		starts := func(p *simProgram) {
			if p.starts() {
				p.at = int(p.size)
			}
		}
		fetches := func(p *simProgram) {
			p.writes(file[p.at : p.at+piece])
			p.at += piece
		}
		other := -1 // where the other client is
		for range simSetting("STEPS", 100) {
			switch p, n := s.next(); {
			case n >= 90:
				if other < 0 {
					other = len(stored())
				}
				if other < len(file) {
					s.does("the other client stores %d bytes at %d", piece, other)
					s.put(s.T, other, file[other:other+piece], []int{0, 1024, 1000}[rng.Intn(3)], rng.Intn(2) == 0)
					other += piece
				}
			case p.run == nil:
				if p.at < len(file) { // else it is through
					starts(p)
				}
			case s.around(p, n):
			case p.at < len(file) && n < 80:
				fetches(p)
			case n < 84:
				if p.fsyncs() != fuse.OK {
					p.ends()
					p.at = 0 // it is told, and begins again with what is there
				}
			case p.at < len(file):
				p.ends()
				p.at = 0
			case p.ends() != fuse.OK:
				p.at = 0
			case len(stored()) != len(file):
				s.fails("%d bytes are stored once a program is through with %d", len(stored()), len(file))
			}
			stored()
		}

		s.calms()
		for _, p := range s.programs {
			if p.run != nil && p.fsyncs() != fuse.OK { // which can still tell of a fault
				p.ends()
			}
			if p.run == nil {
				starts(p)
			}
			for p.at < len(file) {
				fetches(p)
			}
			if code := p.fsyncs(); code != fuse.OK || stored() != file {
				s.fails("fsync of program %d after the last fault = %v, and %d bytes are stored of %d", p.id, code, len(stored()), len(file))
			}
		}
		for _, p := range s.programs {
			p.hears(0)
			p.run.wants(file)
			if code := p.ends(); code != fuse.OK {
				s.fails("close = %v", code)
			}
		}
		// The filer does not look into manifests for what hides a chunk, and what a failed
		// flush leaves is not deleted.
		if left := s.orphans(); s.faults == 0 && seed%3 == 0 && s.foldAt == 0 && len(left) > 0 {
			s.fails("the chunks %v are left", left)
		}
	})
}

// logged is a line of a log: the n-th that a program wrote since a start of it.
type logged struct{ program, start, n int }

// Programs on several mounts log to one file. Whatever happens, each line is there once, if at
// all, and it is there if a flush after it was a success. Those that a program writes from one
// start of it on are in their order, but for those that it was told are given up: their
// append can still be on its way, and comes after the next ones.
func TestLogSim(t *testing.T) {
	eachSim(t, 12, func(s *appendSim, seed int) {
		flushed, lost := map[logged]bool{}, map[logged]bool{}
		stored := func() string {
			if !s.exists() {
				return ""
			}
			stored, err := s.content()
			if err != nil {
				s.fails("%v", err)
			}
			last, found := map[logged]int{}, map[logged]bool{}
			for text := range strings.Lines(stored) {
				var line logged
				var size int
				if _, err := fmt.Sscanf(text, "%d.%d.%d.%d:", &line.program, &line.start, &line.n, &size); err != nil || !strings.HasSuffix(text, ":"+strings.Repeat("x", size)+"\n") {
					s.fails("nobody has written the line of %d bytes %.40q", len(text), text)
				}
				from := logged{program: line.program, start: line.start}
				if found[line] {
					s.fails("the line %+v is there twice", line)
				}
				found[line] = true
				if lost[line] {
					continue
				}
				if line.n < last[from] {
					s.fails("the line %+v comes after the line %d", line, last[from])
				}
				last[from] = line.n
			}
			for line := range flushed {
				if !found[line] {
					s.fails("the line %+v is flushed, and not there", line)
				}
			}
			return stored
		}
		starts := func(p *simProgram) {
			if p.starts() {
				p.start, p.next, p.givenUp, p.untold = p.start+1, 0, p.run.handle().givenUp.Load(), false
			}
		}
		logs := func(p *simProgram, size int) {
			p.next++
			p.unflushed++
			p.writes(fmt.Sprintf("%d.%d.%d.%d:%s\n", p.id, p.start, p.next, size, strings.Repeat("x", size)))
		}
		settles := func(p *simProgram, code fuse.Status) {
			for ; p.unflushed > 0; p.unflushed-- {
				line := logged{p.id, p.start, p.next - p.unflushed + 1}
				if code == fuse.OK {
					flushed[line] = true
				} else { // it may be there
					lost[line] = true
				}
			}
		}
		// givesUp reports whether the mount has given up lines since the last look at p: those
		// that are written later are not among them.
		givesUp := func(p *simProgram) bool {
			givenUp := p.run.handle().givenUp.Load()
			if givenUp == p.givenUp {
				return false
			}
			p.givenUp = givenUp
			settles(p, fuse.EIO)
			return true
		}
		// A failed fsync keeps the lines for the next one, unless it gives them up.
		flushes := func(p *simProgram) fuse.Status {
			code := p.fsyncs()
			if code == fuse.OK {
				if p.untold {
					s.fails("program %d is not told that lines are given up", p.id)
				}
				settles(p, code)
			}
			givesUp(p)
			p.untold = false
			return code
		}
		ends := func(p *simProgram) {
			code := p.ends()
			if code == fuse.OK && p.untold {
				s.fails("program %d is not told by its close that lines are given up", p.id)
			}
			settles(p, code)
		}
		for range simSetting("STEPS", 100) {
			switch p, n := s.next(); {
			case p.run == nil:
				starts(p)
			case s.around(p, n):
			case n < 75:
				logs(p, []int{10, 100, 1000, minSamePart}[s.rng.Intn(4)]+s.rng.Intn(100))
			case n < 95:
				flushes(p)
			default:
				ends(p)
			}
			for _, p := range s.programs { // a periodic flush gives up lines as well
				if p.run != nil && givesUp(p) {
					p.untold = true
				}
			}
			stored()
		}
		s.calms()
		for _, p := range s.programs {
			if p.run != nil {
				if flushes(p) != fuse.OK { // it can still tell of a fault
					ends(p)
				}
			}
			if p.run == nil {
				starts(p)
			}
			logs(p, 0)
			if code := flushes(p); code != fuse.OK {
				s.fails("fsync of program %d after the last fault = %v", p.id, code)
			}
		}
		want := stored()
		for _, p := range s.programs {
			p.hears(0)
			p.run.wants(want)
			p.ends()
		}
	})
}
