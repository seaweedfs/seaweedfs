package nvme_test

import (
	"bytes"
	"net"
	"os"
	"testing"
	"time"

	"github.com/seaweedfs/seaweed-block/core/frontend/nvme"
)

// The host of the login tests against the NVMe/TCP target of the Linux kernel,
// which has this login too: the client is right only if that target takes its
// proof. The target is set up outside, with the subsystem oneHostSubsys and one
// namespace of 512-byte blocks:
//
//	SW_TEST_LINUX_NVMET         its address
//	SW_TEST_LINUX_NVMET_NAME    the name of the one host that may come in
//	SW_TEST_LINUX_NVMET_SECRET  the secret of that host

func TestLoginClientAgainstLinux(t *testing.T) {
	addr, name, secret := os.Getenv("SW_TEST_LINUX_NVMET"), os.Getenv("SW_TEST_LINUX_NVMET_NAME"), os.Getenv("SW_TEST_LINUX_NVMET_SECRET")
	if addr == "" {
		t.Skip("SW_TEST_LINUX_NVMET is not set")
	}
	pair := hostPair{name: name, id: [16]byte{15: 1}}
	open := func(t *testing.T, queue, controller uint16) (*host, uint16) {
		t.Helper()
		conn, err := net.DialTimeout("tcp", addr, 5*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = conn.Close() })
		h := hostOn(t, conn, pair)
		g := h.connect(queue, controller)
		if !g.ok() || g.dw0&askLogin == 0 {
			t.Fatalf("Connect of queue %d: %v, it asks for a login: %t", queue, g, g.dw0&askLogin != 0)
		}
		if queue == 0 {
			// Linux takes this before the login. Without it Identify is refused
			// for another reason.
			if g := h.ask(h.command(0x7f, 0x00, 0, 0x14, 0x00460001, 0), nil, 0); !g.ok() {
				t.Fatalf("the controller is not enabled: %v", g)
			}
		}
		return h, uint16(g.dw0)
	}
	identify := func(h *host) got1 { return h.ask(h.command(0x06, 0, 0), nil, 4096) }
	closedTo := func(t *testing.T, h *host) {
		t.Helper()
		g := identify(h)
		if h.queue != 0 {
			g = h.write(9, '!')
		}
		if g.err != nil || g.status != authRequired|doNotRetry {
			t.Errorf("a command before the login: %v; want 0x%04x", g, authRequired|doNotRetry)
		}
	}
	login := func(t *testing.T, h *host, secret string) verdict {
		t.Helper()
		c, err := h.challenged()
		if err != nil {
			t.Fatal(err)
		}
		return h.judge(h.reply(h.proof(secret, c)))
	}

	t.Run("right", func(t *testing.T) {
		admin, n := open(t, 0, 0xffff)
		closedTo(t, admin)
		if v := login(t, admin, secret); !v.in {
			t.Fatalf("the right secret on the admin queue: %v", v)
		}
		if g := identify(admin); !g.ok() || len(g.data) != 4096 {
			t.Fatalf("Identify after the login: %v", g)
		}
		data, _ := open(t, 1, n)
		closedTo(t, data)
		if v := login(t, data, secret); !v.in {
			t.Fatalf("the right secret on the data queue: %v", v)
		}
		if g := data.write(9, 'w'); !g.ok() {
			t.Fatalf("a write after the login: %v", g)
		}
		g := data.ask(data.command(0x02, 0, 9, 0, 0), nil, nvme.DefaultBlockSize)
		if !g.ok() || !bytes.Equal(g.data, bytes.Repeat([]byte{'w'}, int(nvme.DefaultBlockSize))) {
			t.Fatalf("the read of that block: %v", g)
		}
		wrong, _ := open(t, 2, n)
		if v := login(t, wrong, someSecret()); v.in || !v.sent {
			t.Errorf("a wrong secret on a data queue: %v", v)
		}
	})
	t.Run("wrong", func(t *testing.T) {
		right, _ := open(t, 0, 0xffff)
		if v := login(t, right, secret); !v.in {
			t.Fatalf("NOT VALID: the target does not take the right secret: %v", v)
		}
		h, n := open(t, 0, 0xffff)
		ended, bad := refusesAWrongSecret(h, someSecret())
		if bad != "" {
			t.Fatal(bad)
		}
		// By the end alone the client cannot tell why: the target's own log has to
		// name this controller and queue.
		t.Logf("refused: controller %d, queue 0, by the end of the connection alone: %t", n, ended)
	})
	t.Run("none", func(t *testing.T) {
		h, _ := open(t, 0, 0xffff)
		closedTo(t, h)
	})
}
