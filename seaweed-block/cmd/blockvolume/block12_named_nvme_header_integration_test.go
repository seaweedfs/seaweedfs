//go:build linux && subprocess && chunkstore_integration

package main_test

import (
	"bytes"
	"encoding/binary"
	"errors"
	"net"
	"testing"
	"time"
)

// THE NVMe/TCP HEADER, as a process: a named volume's process serves a guest
// through NVMe/TCP. A raw peer connects to the same listener and sends an
// ICReq whose header length is 9 (the type defines 128). The target closes
// that connection; the process stays up, the guest's session keeps its I/O,
// and a NEW session is admitted and does I/O.
func TestBlock12Named_NVMeMalformedHeaderEndsOnlyItsConnection(t *testing.T) {
	p := newNamedProc(t)
	a := p.own()
	vol := p.h.start(t, "nvme-header", p.h.volume, p.args("s1", p.base, a)...)
	c := p.serve(t, vol, a.nvme)
	defer c.close()
	block := func(s string) []byte { return bytes.Repeat([]byte(s), 4096/len(s)) }
	c.write(t, 1, block("before-the-bad!!"))
	c.flush(t)

	raw, err := net.DialTimeout("tcp", a.nvme, 5*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer raw.Close()
	bad := []byte{0x0, 0, 9, 0, 0, 0, 0, 0, 0xA5}
	binary.LittleEndian.PutUint32(bad[4:], 9)
	if _, err := raw.Write(bad); err != nil {
		t.Fatal(err)
	}
	_ = raw.SetReadDeadline(time.Now().Add(10 * time.Second))
	var buf [256]byte
	n, err := raw.Read(buf[:])
	var ne net.Error
	if n > 0 || (errors.As(err, &ne) && ne.Timeout()) {
		t.Fatalf("an ICReq with HeaderLength 9: the target answered %d bytes (%v); want the connection closed", n, err)
	}
	if err := vol.wait(2 * time.Second); err == nil || !bytes.Contains([]byte(err.Error()), []byte("still running")) {
		t.Fatalf("after a malformed header the volume's process exited: %v; log ends:\n%s", err, vol.tail(30))
	}

	if got := c.read(t, 1, 4096); !bytes.Equal(got, block("before-the-bad!!")) {
		t.Fatal("after the malformed header the guest's session does not read its block")
	}
	c.write(t, 2, block("after-the-bad!!!"))
	c.flush(t)
	fresh := p.serve(t, vol, a.nvme)
	defer fresh.close()
	if got := fresh.read(t, 2, 4096); !bytes.Equal(got, block("after-the-bad!!!")) {
		t.Fatal("a new session after the malformed header does not read the guest's block")
	}
	fresh.write(t, 3, block("fresh-session-ok"))
	fresh.flush(t)
	t.Logf("NVME-HEADER: an ICReq with HeaderLength 9 ended its connection only; the process, the guest's session and a new session served")
}
