//go:build linux

package main

// A WAL fault whose marker cannot be made durable ends the process with no
// reply to the guest (the hung-marker exit and no-reply property, end to
// end). The test re-executes its own binary as a child that runs the real
// supervisor, a real loopback iSCSI frontend and the real hard exit, with
// test-only fault injection (internal/faultseam): a WAL fsync failure once
// the parent arms it, and a fault marker write that never completes. The
// parent completes a WRITE, arms the fault, sends a SYNCHRONIZE CACHE that
// hits it, and sends a second WRITE on an independent session. Neither
// command may receive any protocol completion, error status included; the
// parent then sees each connection close and reaps the child at the hard
// exit's status within the fatal deadline. The child's stderr is a pipe the
// parent stops draining before the fault, so a diagnostic write there
// blocks (the hard exit must not depend on it).
//
// Evidence scope: the hung-marker exit/disconnect bound and the no-reply
// property in this harness only. The real fault-to-marker path is not
// covered here.

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/iscsi"
	"github.com/seaweedfs/seaweed-block/internal/faultseam"
	"github.com/seaweedfs/seaweed-block/internal/testutil/waits"
	"github.com/seaweedfs/seaweed-block/internal/weedtest"
)

const (
	fatalChildEnv  = "SW_BLOCK_FATAL_CHILD_ARGS" // blockvolume arguments, separated by \x1f
	fatalArmEnv    = "SW_BLOCK_FATAL_CHILD_ARM"  // the file whose existence arms the WAL fsync fault
	fatalTargetIQN = "iqn.2026-12.test.sw:fatal-v1"
	fatalExitCode  = 70                      // the storage hard exit's status
	fatalDeadline  = 4 * time.Second         // from the first latch (production value)
	fatalAllowance = 2500 * time.Millisecond // observation and scheduling margin, reported separately
)

// runFatalChild is the re-executed child: the real supervisor and frontend,
// with the two fault hooks set here only (never in the parent).
func runFatalChild(t *testing.T) {
	args := strings.Split(os.Getenv(fatalChildEnv), "\x1f")
	arm := os.Getenv(fatalArmEnv)
	sig := os.NewFile(3, "signal")
	var sigMu sync.Mutex
	send := func(s string) {
		sigMu.Lock()
		fmt.Fprintln(sig, s)
		sigMu.Unlock()
	}
	var latched sync.Once
	faultseam.WALFsync = func(string) error {
		if _, err := os.Stat(arm); err != nil {
			return nil
		}
		latched.Do(func() {
			send("latch")
			go watchFollower(send)
		})
		return syscall.EIO
	}
	faultseam.MarkerWrite = func(string) {
		send("marker-held")
		select {} // the marker never becomes durable
	}
	f, err := parseFlags(args)
	if err != nil {
		send("child-error " + err.Error())
		os.Exit(2)
	}
	code := run(f)
	send(fmt.Sprintf("returned %d", code))
	os.Exit(code)
}

// watchFollower reports when a frontend goroutine waits for the latched
// fault's record (the follower reached the latched-fault path).
func watchFollower(send func(string)) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	_ = waits.Poll(ctx, "a frontend goroutine waits for the fault's record", 5*time.Millisecond, func(context.Context) (bool, error) {
		buf := make([]byte, 4<<20)
		n := runtime.Stack(buf, true)
		for _, g := range strings.Split(string(buf[:n]), "\n\n") {
			// Before the marker deadline the faulting command's own goroutine
			// is in recordFault, not waitFaultRecorded: a frontend goroutine
			// waiting here is the follower.
			if strings.Contains(g, "waitFaultRecorded") && strings.Contains(g, "seaweed-block/core/frontend/") {
				send("follower-waiting")
				// Now fill the stderr pipe the parent no longer drains, so
				// every later diagnostic write blocks (FailStop's included),
				// well before the fatal deadline. Filled earlier, it would
				// block the follower's own session setup logging.
				go func() { _, _ = os.Stderr.Write(make([]byte, 1<<20)) }()
				send("stderr-filling")
				return true, nil
			}
		}
		return false, nil
	})
}

type fatalSignal struct {
	line string
	at   time.Time
}

func TestWALFaultFatalDeadlineClosesTransportWithoutReply(t *testing.T) {
	if os.Getenv(fatalChildEnv) != "" {
		runFatalChild(t)
		return
	}
	if testing.Short() {
		t.Skip("re-executes the test binary as a blockvolume child")
	}
	ctx, cancel := waits.Deadline(t, context.Background(), 90*time.Second)
	defer cancel()

	// The real blockmaster with a one-replica volume (the frontend serves
	// only with an assignment).
	masterAddr := startFatalMaster(t)

	iscsiAddr := claimFatalPort(t)

	root, locks, markers := t.TempDir(), t.TempDir(), t.TempDir()
	arm := filepath.Join(t.TempDir(), "arm")
	args := []string{"--master", masterAddr, "--heartbeat-interval", "200ms", "--server-id", "s1", "--volume-id", "v1", "--replica-id", "r1",
		"--data-addr", claimFatalPort(t), "--ctrl-addr", claimFatalPort(t), "--durable-root", root, "--durable-impl", "walstore",
		"--durable-blocks", "64", "--" + volumeLockDirTestOnlyFlag, locks, "--fault-marker-dir", markers,
		"--iscsi-listen", iscsiAddr, "--iscsi-iqn", fatalTargetIQN, "--t1-readiness", "--status-addr", claimFatalPort(t)}

	sigR, sigW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	errR, errW, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(os.Args[0], "-test.run=^TestWALFaultFatalDeadlineClosesTransportWithoutReply$", "-test.timeout=120s")
	cmd.Env = append(os.Environ(), fatalChildEnv+"="+strings.Join(args, "\x1f"), fatalArmEnv+"="+arm)
	cmd.ExtraFiles = []*os.File{sigW}
	cmd.Stderr = errW
	var stdout strings.Builder
	cmd.Stdout = &stdout
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	_ = sigW.Close()
	_ = errW.Close()
	// The exit is stamped with time.Now() as is (a monotonic reading), and
	// travels with the result: every elapsed time below is monotonic.
	type childExit struct {
		err error
		at  time.Time
	}
	exited := make(chan childExit, 1)
	go func() {
		err := cmd.Wait()
		exited <- childExit{err: err, at: time.Now()}
	}()
	defer func() {
		if cmd.ProcessState == nil {
			_ = cmd.Process.Kill()
			<-exited
		}
		_ = errR.Close()
		_ = sigR.Close()
	}()

	// The child's signals, stamped on arrival.
	signals := make(chan fatalSignal, 16)
	go func() {
		sc := bufio.NewScanner(sigR)
		for sc.Scan() {
			signals <- fatalSignal{line: sc.Text(), at: time.Now()}
		}
		close(signals)
	}()
	// Drain stderr until the fault is armed, then stop (the pipe fills).
	var stopDrain atomic.Bool
	var stderrBuf strings.Builder
	var stderrMu sync.Mutex
	go func() {
		b := make([]byte, 4096)
		for !stopDrain.Load() {
			n, err := errR.Read(b)
			stderrMu.Lock()
			stderrBuf.Write(b[:n])
			stderrMu.Unlock()
			if err != nil {
				return
			}
		}
	}()
	childLog := func() string {
		stderrMu.Lock()
		defer stderrMu.Unlock()
		return stderrBuf.String()
	}
	awaitSignal := func(want string) fatalSignal {
		t.Helper()
		for {
			s, err := waits.Recv(ctx, "child signal "+want, signals)
			if err != nil {
				t.Fatalf("%v (stderr so far:\n%s)", err, childLog())
			}
			if strings.HasPrefix(s.line, "returned ") || strings.HasPrefix(s.line, "child-error") {
				t.Fatalf("the child ended early (%s) while waiting for %q:\n%s", s.line, want, childLog())
			}
			if s.line == want {
				return s
			}
		}
	}

	// The frontend is up: a normal WRITE completes GOOD.
	if err := waits.Poll(ctx, "the child's iSCSI target accepts connections", 20*time.Millisecond, func(context.Context) (bool, error) {
		c, err := net.DialTimeout("tcp", iscsiAddr, time.Second)
		if err != nil {
			return false, nil
		}
		// A dial to a port nobody listens on can self-connect (source port ==
		// destination port): that is not the child's target.
		self := c.LocalAddr().String() == c.RemoteAddr().String()
		_ = c.Close()
		return !self, nil
	}); err != nil {
		t.Fatalf("%v\n%s", err, childLog())
	}
	t.Cleanup(func() {
		if t.Failed() {
			t.Logf("child stderr:\n%s", childLog())
		}
	})
	s1 := fatalLogin(t, iscsiAddr, 1)
	// The volume serves once its assignment arrives: retry the first WRITE
	// (CHECK CONDITION until then) until it completes GOOD.
	var lastStatus uint8
	if err := waits.Poll(ctx, "the normal WRITE before the fault completes GOOD", 100*time.Millisecond, func(context.Context) (bool, error) {
		lastStatus = s1.cmdWait(t, fatalWriteCDB(1), make([]byte, 4096))
		return lastStatus == 0, nil
	}); err != nil {
		t.Fatalf("%v: last SCSI status 0x%02x", err, lastStatus)
	}

	// Arm the WAL fsync fault, stop draining stderr, and send the FLUSH.
	stopDrain.Store(true)
	if err := os.WriteFile(arm, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	// New data for the FLUSH to make durable (its fsync then hits the fault).
	// The append itself does not fsync, so this WRITE completes GOOD.
	if st := s1.cmdWait(t, fatalWriteCDB(3), make([]byte, 4096)); st != 0 {
		t.Fatalf("the WRITE before the FLUSH returned SCSI status 0x%02x, want GOOD", st)
	}
	s1.send(t, fatalSyncCacheCDB(), nil)
	latch := awaitSignal("latch")
	awaitSignal("marker-held")

	// A second command on an independent session reaches the latched-fault
	// path (observed in the child) before the deadline.
	s2 := fatalLogin(t, iscsiAddr, 2)
	s2.send(t, fatalWriteCDB(2), make([]byte, 4096))
	follower := awaitSignal("follower-waiting")
	awaitSignal("stderr-filling")
	if follower.at.Sub(latch.at) >= fatalDeadline {
		t.Fatalf("the follower reached the latched-fault path %v after the latch, not before the %v deadline", follower.at.Sub(latch.at), fatalDeadline)
	}

	// Neither session may see any PDU (no completion, no error status) before
	// its connection closes; each read must end in EOF or a reset.
	closedAt := make([]time.Time, 2)
	var wg sync.WaitGroup
	for i, s := range []*fatalSession{s1, s2} {
		wg.Add(1)
		go func(i int, s *fatalSession) {
			defer wg.Done()
			_ = s.conn.SetReadDeadline(time.Now().Add(fatalDeadline + fatalAllowance + 5*time.Second))
			pdu, err := iscsi.ReadPDU(s.conn)
			closedAt[i] = time.Now()
			switch {
			case err == nil:
				t.Errorf("session %d received %s (status 0x%02x) before the process exit: a completion with no durable marker", i+1, iscsi.OpcodeName(pdu.Opcode()), pdu.SCSIStatusByte())
			case errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF), errors.Is(err, syscall.ECONNRESET):
				// the transport closed with no PDU: the expected end
			default:
				// Only EOF or a reset is the transport loss; a timeout or any
				// other read error is not.
				t.Errorf("session %d: the read ended with %v, not EOF or a reset", i+1, err)
			}
		}(i, s)
	}
	ce, err := waits.Recv(ctx, "the child exits", exited)
	if err != nil {
		t.Fatal(err)
	}
	werr := ce.err
	wg.Wait()
	var ee *exec.ExitError
	if !errors.As(werr, &ee) || ee.ExitCode() != fatalExitCode {
		t.Fatalf("child exit: %v; want status %d (the hard exit)\nstdout:\n%s", werr, fatalExitCode, stdout.String())
	}
	sinceLatch := ce.at.Sub(latch.at)
	t.Logf("timings from the latch signal: follower waiting +%v, child exit +%v, session closes +%v/+%v (deadline %v, allowance %v)",
		follower.at.Sub(latch.at), sinceLatch, closedAt[0].Sub(latch.at), closedAt[1].Sub(latch.at), fatalDeadline, fatalAllowance)
	if sinceLatch > fatalDeadline+fatalAllowance {
		t.Fatalf("the child exited %v after the latch; want within %v + %v", sinceLatch, fatalDeadline, fatalAllowance)
	}
	if sinceLatch < fatalDeadline-500*time.Millisecond {
		t.Fatalf("the child exited %v after the latch, before the %v deadline (an early exit is not the hard exit)", sinceLatch, fatalDeadline)
	}
	// Each socket's close is bounded by the same fatal budget (monotonic).
	for i, at := range closedAt {
		if at.IsZero() {
			t.Fatalf("session %d: no close was observed", i+1)
		}
		if d := at.Sub(latch.at); d > fatalDeadline+fatalAllowance {
			t.Fatalf("session %d closed %v after the latch; want within %v + %v", i+1, d, fatalDeadline, fatalAllowance)
		}
	}
}

// startFatalMaster runs blockmaster (prebuilt via SW_BLOCK_FATAL_MASTER_BIN,
// else built here) with a one-replica topology and returns its address.
func startFatalMaster(t *testing.T) string {
	t.Helper()
	art := t.TempDir()
	bin := os.Getenv("SW_BLOCK_FATAL_MASTER_BIN")
	if bin == "" {
		bin = filepath.Join(art, "blockmaster")
		build := exec.Command("go", "build", "-o", bin, "github.com/seaweedfs/seaweed-block/cmd/blockmaster")
		if out, err := build.CombinedOutput(); err != nil {
			t.Fatalf("build blockmaster: %v\n%s", err, out)
		}
	}
	topo := filepath.Join(art, "topology.yaml")
	if err := os.WriteFile(topo, []byte("volumes:\n  - volume_id: v1\n    slots:\n      - replica_id: r1\n        server_id: s1\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	cmd := exec.Command(bin, "--authority-store", filepath.Join(art, "store"), "--listen", claimFatalPort(t), "--topology", topo, "--expected-slots-per-volume", "1", "--t0-print-ready")
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stderr = io.Discard
	if err := cmd.Start(); err != nil {
		t.Fatalf("start blockmaster: %v", err)
	}
	t.Cleanup(func() { _ = cmd.Process.Kill(); _ = cmd.Wait() })
	br := bufio.NewReader(stdout)
	line, err := br.ReadBytes('\n')
	if err != nil {
		t.Fatalf("blockmaster ready line: %v", err)
	}
	var ready struct {
		Addr string `json:"addr"`
	}
	if err := json.Unmarshal(line, &ready); err != nil {
		t.Fatalf("parse blockmaster ready line %q: %v", line, err)
	}
	go func() { _, _ = io.Copy(io.Discard, br) }()
	return ready.Addr
}

// claimFatalPort claims a loopback port host-wide (internal/weedtest),
// outside the ephemeral range and within this shard's slice, that binds
// now, and releases the claim when the test ends.
func claimFatalPort(t *testing.T) string {
	t.Helper()
	eph, _ := weedtest.EphemeralRange()
	lo, hi := weedtest.Span(12000, min(eph, 20000))
	for p := lo; p < hi; p++ {
		if !weedtest.Claim(p) {
			continue
		}
		l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
		if err != nil {
			weedtest.Release(p)
			continue
		}
		_ = l.Close()
		t.Cleanup(func() { weedtest.Release(p) })
		return fmt.Sprintf("127.0.0.1:%d", p)
	}
	t.Fatalf("no claimable loopback port in [%d, %d)", lo, hi)
	return ""
}

// fatalSession is a minimal iSCSI initiator connection (login, SCSI command).
type fatalSession struct {
	conn   net.Conn
	cmdSN  uint32
	itt    uint32
	statSN uint32
}

func fatalLogin(t *testing.T, addr string, isid byte) *fatalSession {
	t.Helper()
	conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
	if err != nil {
		t.Fatalf("dial %s: %v", addr, err)
	}
	_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
	s := &fatalSession{conn: conn, itt: 1}
	req := &iscsi.PDU{}
	req.SetOpcode(iscsi.OpLoginReq)
	req.SetImmediate(true)
	req.SetLoginStages(iscsi.StageLoginOp, iscsi.StageFullFeature)
	req.SetLoginTransit(true)
	req.SetISID([6]byte{0x02, 0x3d, 0x00, 0x00, 0x00, isid})
	req.SetInitiatorTaskTag(s.itt)
	s.itt++
	req.SetCmdSN(s.cmdSN)
	params := iscsi.NewParams()
	params.Set("InitiatorName", fmt.Sprintf("iqn.2026-12.test.sw:host%d", isid))
	params.Set("SessionType", iscsi.SessionTypeNormal)
	params.Set("TargetName", fatalTargetIQN)
	params.Set("HeaderDigest", "None")
	params.Set("DataDigest", "None")
	params.Set("MaxRecvDataSegmentLength", "262144")
	params.Set("InitialR2T", "Yes")
	params.Set("ImmediateData", "Yes")
	req.DataSegment = params.Encode()
	if err := iscsi.WritePDU(conn, req); err != nil {
		t.Fatalf("write login: %v", err)
	}
	resp, err := iscsi.ReadPDU(conn)
	if err != nil {
		t.Fatalf("read login resp: %v", err)
	}
	if resp.Opcode() != iscsi.OpLoginResp || resp.LoginStatusClass() != iscsi.LoginStatusSuccess || !resp.LoginTransit() {
		t.Fatalf("login refused: opcode %s class 0x%02x", iscsi.OpcodeName(resp.Opcode()), resp.LoginStatusClass())
	}
	s.cmdSN++
	s.statSN = resp.StatSN()
	_ = conn.SetDeadline(time.Time{})
	return s
}

// send writes one SCSI command PDU (data as immediate data) without waiting.
func (s *fatalSession) send(t *testing.T, cdb [16]byte, data []byte) {
	t.Helper()
	req := &iscsi.PDU{}
	req.SetOpcode(iscsi.OpSCSICmd)
	req.SetOpSpecific1(iscsi.FlagF)
	if len(data) > 0 {
		req.BHS[1] |= iscsi.FlagW
	}
	req.SetLUN(0)
	req.SetInitiatorTaskTag(s.itt)
	s.itt++
	req.SetExpectedDataTransferLength(uint32(len(data)))
	req.SetCmdSN(s.cmdSN)
	s.cmdSN++
	req.SetExpStatSN(s.statSN + 1)
	req.SetCDB(cdb)
	if len(data) > 0 {
		req.DataSegment = data
	}
	if err := iscsi.WritePDU(s.conn, req); err != nil {
		t.Fatalf("write SCSI command: %v", err)
	}
}

// cmdWait sends a command and returns its SCSI status.
func (s *fatalSession) cmdWait(t *testing.T, cdb [16]byte, data []byte) uint8 {
	t.Helper()
	s.send(t, cdb, data)
	_ = s.conn.SetReadDeadline(time.Now().Add(10 * time.Second))
	defer s.conn.SetReadDeadline(time.Time{})
	for {
		resp, err := iscsi.ReadPDU(s.conn)
		if err != nil {
			t.Fatalf("read SCSI response: %v", err)
		}
		if resp.Opcode() == iscsi.OpSCSIResp {
			s.statSN = resp.StatSN()
			return resp.SCSIStatusByte()
		}
	}
}

func fatalWriteCDB(lba uint32) [16]byte {
	var cdb [16]byte
	cdb[0] = iscsi.ScsiWrite10
	cdb[2], cdb[3], cdb[4], cdb[5] = byte(lba>>24), byte(lba>>16), byte(lba>>8), byte(lba)
	cdb[8] = 1 // one block
	return cdb
}

func fatalSyncCacheCDB() [16]byte {
	var cdb [16]byte
	cdb[0] = iscsi.ScsiSyncCache10
	return cdb
}
